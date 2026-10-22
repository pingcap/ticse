// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Deterministic admission state machine. Callers supply monotonic time and
//! fresh pressure samples; this module never runs callbacks or waits.

use std::{
    collections::{BTreeMap, BTreeSet},
    convert::TryFrom,
    time::{Duration, Instant},
};

use super::{
    budget::{Budget, Charge, Config as IoConfig},
    queue_diagnostics::{QueueSnapshot, QueueState, RequestTrace, ResourceWindow},
};

pub const SAMPLE_INTERVAL: Duration = Duration::from_millis(100);
const BURST: Duration = Duration::from_millis(100);
const MAX_LARGE_REQUEST_DEBT: Duration = Duration::from_millis(250);
const PROBE_INTERVAL: Duration = Duration::from_millis(250);
const ADJUST_INTERVAL: Duration = Duration::from_millis(500);
const HEALTHY_WINDOW: Duration = Duration::from_secs(2);
const IDLE_TIMEOUT: Duration = Duration::from_secs(30);
pub const LSM_MAX_AGE: Duration = Duration::from_secs(30);
const DECREASE: f64 = 0.8;
const INCREASE: f64 = 0.05;
const ENTRY_OVERHEAD: usize = 1024;
const MAX_ACTIVE_TENANTS: usize = 8192;
const IO_CAUSE: u8 = 1;
const APPLY_CAUSE: u8 = 2;
const LSM_CAUSE: u8 = 4;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Mode {
    #[default]
    Off,
    DryRun,
    Auto,
}

impl TryFrom<&str> for Mode {
    type Error = &'static str;

    fn try_from(value: &str) -> Result<Self, Self::Error> {
        match value {
            "off" => Ok(Self::Off),
            "dryrun" => Ok(Self::DryRun),
            "auto" => Ok(Self::Auto),
            _ => Err("storage.write-admission.mode must be off, dryrun or auto"),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum State {
    Bootstrap,
    Open,
    Regulated,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Health {
    Healthy,
    /// Latency is elevated, but sustained backlog is not established. Neither
    /// decrease the rate nor accumulate healthy recovery time in this band.
    Hold,
    Pressured,
    Unknown,
}

/// Classifies WAL age after excluding at most one intentional batching pause.
/// A peak alone cannot establish that further admission cuts will help. Require
/// sustained outstanding work; use a lower recovery threshold to avoid
/// toggling. These are experimental occupancy guardrails, not measured disk
/// utilization.
pub fn wal_health(pressure_peak: Duration, busy_ratio: Option<f64>) -> Health {
    let Some(busy) = busy_ratio.filter(|ratio| ratio.is_finite() && (0.0..=1.0).contains(ratio))
    else {
        return Health::Unknown;
    };
    if pressure_peak < Duration::from_millis(20) || busy <= 0.5 {
        Health::Healthy
    } else if busy >= 0.8 {
        Health::Pressured
    } else {
        Health::Hold
    }
}

/// One source epoch. Re-reading a snapshot must keep its epoch and timestamp.
#[derive(Clone, Copy, Debug)]
pub struct Sample {
    pub generation: u64,
    pub at: Instant,
    pub health: Health,
}

/// WAL/apply are live fast observations; LSM comes from the engine collector.
#[derive(Clone, Copy, Debug)]
pub struct Pressure {
    /// Store memtable usage divided by its soft limit, from the LSM epoch.
    pub store_lsm_ratio: Option<f64>,
    pub wal: Sample,
    pub apply: Sample,
    pub lsm: Sample,
}

#[derive(Clone, Copy, Debug)]
pub struct Limits {
    pub pending_bytes: usize,
    pub tenant_pending_bytes: usize,
    pub inflight_bytes: usize,
    pub inflight_count: usize,
}

#[derive(Clone, Copy, Debug)]
pub struct Request {
    pub tenant: u32,
    pub cost: u64,
    pub memory: usize,
    pub deadline: Instant,
}

/// Byte-equivalent relative weights, not physical IO bytes or CPU time.
/// Online overrides are only for calibration tests.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CostModel {
    pub key_cost: u64,
    pub request_cost: u64,
}

impl Default for CostModel {
    fn default() -> Self {
        // Measured calibration candidates; full Auto validation is still pending.
        Self {
            key_cost: 588,
            request_cost: 26_773,
        }
    }
}

impl CostModel {
    pub fn validate(self) -> Result<(), &'static str> {
        if self.key_cost == 0 || self.request_cost == 0 || self.cost(0, 1).is_none() {
            return Err(
                "storage.write-admission key-cost and request-cost must be positive \
                 with a sum no greater than 2^53",
            );
        }
        Ok(())
    }

    /// Estimate one scheduler command, rejecting overflow or inexact budgets.
    pub fn cost(self, bytes: usize, keys: usize) -> Option<u64> {
        let cost = u64::try_from(bytes)
            .ok()?
            .checked_add(u64::try_from(keys).ok()?.checked_mul(self.key_cost)?)?
            .checked_add(self.request_cost)?;
        // The budget uses f64; reject values outside its exact integer range.
        (cost <= (1 << 53)).then_some(cost)
    }
}

/// A startup-only cost-rate ceiling for one keyspace's foreground grants.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TenantCeilingPolicy {
    /// Keyspace whose foreground writes are paced.
    pub tenant: u32,
    /// Maximum rate in relative admission cost units per second.
    pub cost_per_sec: u64,
    /// Maximum accumulated positive credit while idle.
    pub burst: Duration,
}

struct TenantCeiling {
    policy: TenantCeilingPolicy,
    tokens: f64,
    last_refill: Instant,
}

impl TenantCeiling {
    fn new(policy: TenantCeilingPolicy, now: Instant) -> Self {
        Self {
            policy,
            tokens: 0.0,
            last_refill: now,
        }
    }

    fn capacity(&self) -> f64 {
        self.policy.cost_per_sec as f64 * self.policy.burst.as_secs_f64()
    }

    fn refill(&mut self, now: Instant) {
        self.tokens = (self.tokens
            + now
                .saturating_duration_since(self.last_refill)
                .as_secs_f64()
                * self.policy.cost_per_sec as f64)
            .min(self.capacity());
        self.last_refill = now;
    }

    fn required_tokens(&self, cost: u64) -> Option<f64> {
        let cost = cost as f64;
        if cost <= self.capacity() {
            Some(cost)
        } else {
            // Wait for a full bucket before an oversized command; its full
            // charge may overdraw that bucket by at most 250 ms of cost.
            let debt = (cost - self.capacity()) / self.policy.cost_per_sec as f64;
            (debt <= MAX_LARGE_REQUEST_DEBT.as_secs_f64()).then_some(self.capacity())
        }
    }

    fn can_grant(&self, cost: u64) -> bool {
        self.required_tokens(cost)
            .is_some_and(|needed| self.tokens >= needed)
    }

    fn time_until_grant(&self, cost: u64) -> Option<Duration> {
        let needed = self.required_tokens(cost)?;
        Some(Duration::from_secs_f64(
            ((needed - self.tokens) / self.policy.cost_per_sec as f64).max(0.0),
        ))
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Rejection {
    Deadline,
    Memory,
    ModeChange,
    Closed,
    Cost,
}

/// Accounting follows the reservation until actual scheduler completion.
#[derive(Debug)]
pub struct Reservation {
    pub store_admitted: bool,
    tenant: u32,
    pub cost: u64,
    memory: usize,
    charged: bool,
    ceiling_charged: bool,
    epoch: u64,
    io_charge: Option<Charge>,
    service_cost: u128,
    grant_id: u64,
    protected: bool,
    /// Observations follow the submission cohort; never used for charging.
    pub trace: Option<Box<RequestTrace>>,
}

impl Reservation {
    pub fn tenant(&self) -> u32 {
        self.tenant
    }
    pub fn io_charge(&self) -> Option<Charge> {
        self.io_charge
    }
}

pub enum Action<T> {
    Run(T, Reservation),
    Reject(T, Rejection, Option<Box<RequestTrace>>),
}

struct Pending<T> {
    request: Request,
    payload: T,
    protected: bool,
    trace: Option<Box<RequestTrace>>,
}

#[derive(Default)]
struct Tenant {
    pending: BTreeSet<u64>,
    memory: usize,
    inflight: usize,
    inflight_bytes: usize,
    inflight_cost: u128,
    protected_pending_bytes: usize,
    protected_inflight_bytes: usize,
    protected_inflight_count: usize,
    service: u128,
}

/// Diagnostic reason for a tenant head; never used for admission decisions.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TenantBlock {
    None,
    ProcessMemory,
    StoreMemory,
    MemoryElastic,
    InflightCount,
    InflightBytes,
    Ready,
    TenantCredit,
    ElasticCredit,
}

impl TenantBlock {
    /// The bounded labels exported together as a one-hot tenant snapshot.
    pub const ALL: [Self; 9] = [
        Self::None,
        Self::ProcessMemory,
        Self::StoreMemory,
        Self::MemoryElastic,
        Self::InflightCount,
        Self::InflightBytes,
        Self::Ready,
        Self::TenantCredit,
        Self::ElasticCredit,
    ];

    /// Stable metric label for this diagnostic head state.
    pub fn label(self) -> &'static str {
        match self {
            Self::None => "none",
            Self::ProcessMemory => "process_memory",
            Self::StoreMemory => "store_memory",
            Self::MemoryElastic => "memory_elastic",
            Self::InflightCount => "inflight_count",
            Self::InflightBytes => "inflight_bytes",
            Self::Ready => "ready",
            Self::TenantCredit => "tenant_credit",
            Self::ElasticCredit => "elastic_credit",
        }
    }
}

/// Bounded policy-tenant accounting, including private-resource occupancy.
pub struct TenantResources {
    pub tenant: u32,
    pub pending_count: usize,
    pub pending_cost: u128,
    pub pending_bytes: usize,
    pub inflight_count: usize,
    pub inflight_cost: u128,
    pub inflight_bytes: usize,
    pub protected_pending_bytes: usize,
    pub protected_inflight_bytes: usize,
    pub protected_inflight_count: usize,
    pub block: TenantBlock,
}

pub struct Controller<T> {
    /// Controls new diagnostic cohorts, never existing request ownership.
    pub detailed_diagnostics: bool,
    trace_keyspaces: BTreeSet<u32>,
    traced_pending_count: usize,
    resource_window: Option<ResourceWindow>,
    pub memory: super::memory::MemoryPolicy,
    pub cost_model: CostModel,
    pub mode: Mode,
    pub state: State,
    pub rate: Option<f64>,
    pub tokens: f64,
    pub pending_bytes: usize,
    pub inflight_bytes: usize,
    pub inflight_count: usize,
    pub reason: &'static str,
    pub memory_pressure: bool,
    pub io_budget: Option<Budget>,
    limits: Limits,
    requests: BTreeMap<u64, Pending<T>>,
    deadlines: BTreeSet<(Instant, u64)>,
    tenants: BTreeMap<u32, Tenant>,
    ceilings: BTreeMap<u32, TenantCeiling>,
    ready: BTreeSet<(u128, u32)>,
    reserved_head: Option<u64>,
    reserved_since: Option<Instant>,
    floor: u128,
    next_id: u64,
    next_grant_id: u64,
    inflight_grants: BTreeSet<u64>,
    action_grant_watermark: u64,
    // Gate recovery must retire grants admitted before the stall, including
    // those that had not reached the physical IO channel when it closed.
    stall_grant_watermark: Option<u64>,
    last_refill: Instant,
    last_adjust: Instant,
    exploration_not_before: Instant,
    last_admitted: Instant,
    next_probe: Instant,
    healthy_since: Option<Instant>,
    pressured_since: [Option<Instant>; 3],
    epochs: [u64; 3],
    decrease_pending: [bool; 3],
    budget_epoch: u64,
    observed_cost: f64,
    observation_start: Instant,
    recent_rate: Option<f64>,
    token_bound: bool,
    dynamic_causes: u8,
    dynamic_health: [Health; 3],
    pub recovery: super::recovery::Recovery,
    validated_rate: Option<f64>,
    validated_active_set_epoch: u64,
    bootstrap_completed: bool,
    closed: bool,
}

impl<T> Controller<T> {
    pub fn new(limits: Limits, now: Instant) -> Self {
        Self {
            detailed_diagnostics: false,
            trace_keyspaces: BTreeSet::new(),
            traced_pending_count: 0,
            resource_window: None,
            memory: super::memory::MemoryPolicy::new(now),
            cost_model: CostModel::default(),
            mode: Mode::Off,
            state: State::Bootstrap,
            rate: None,
            tokens: 0.0,
            pending_bytes: 0,
            inflight_bytes: 0,
            inflight_count: 0,
            reason: "disabled",
            memory_pressure: false,
            io_budget: None,
            limits,
            requests: BTreeMap::new(),
            deadlines: BTreeSet::new(),
            tenants: BTreeMap::new(),
            ceilings: BTreeMap::new(),
            ready: BTreeSet::new(),
            reserved_head: None,
            reserved_since: None,
            floor: 0,
            next_id: 0,
            next_grant_id: 0,
            inflight_grants: BTreeSet::new(),
            action_grant_watermark: 0,
            stall_grant_watermark: None,
            last_refill: now,
            last_adjust: now,
            exploration_not_before: now,
            last_admitted: now,
            next_probe: now,
            healthy_since: None,
            pressured_since: [None; 3],
            epochs: [0; 3],
            decrease_pending: [false; 3],
            budget_epoch: 0,
            observed_cost: 0.0,
            observation_start: now,
            recent_rate: None,
            token_bound: false,
            dynamic_causes: 0,
            dynamic_health: [Health::Unknown; 3],
            recovery: super::recovery::Recovery::new(now),
            validated_rate: None,
            validated_active_set_epoch: 0,
            bootstrap_completed: false,
            closed: false,
        }
    }

    /// Use the existing startup write-path allowlist to bound request traces.
    pub fn set_trace_keyspaces(&mut self, keyspaces: &[u32]) {
        assert!(keyspaces.len() <= tracker::write_path::MAX_KEYSPACES);
        debug_assert!(self.requests.is_empty() && self.inflight_count == 0);
        self.trace_keyspaces = keyspaces.iter().copied().collect();
    }

    /// Change diagnostic collection without resetting live admission state.
    pub fn set_detailed_diagnostics(&mut self, enabled: bool, now: Instant) {
        self.detailed_diagnostics = enabled;
        self.resource_window = enabled.then(|| ResourceWindow::new(now));
        self.observe_resources();
    }

    /// Configured resource limits, independent of the diagnostic switch.
    pub fn resource_limits(&self) -> Limits {
        self.limits
    }

    fn observe_resources(&mut self) {
        if let Some(window) = &mut self.resource_window {
            window.observe(
                self.inflight_count,
                self.inflight_bytes,
                self.requests.len(),
                self.pending_bytes,
            );
        }
    }

    /// Complete the producer window and seed the next one with live work.
    pub fn take_resource_window(&mut self, now: Instant) -> Option<ResourceWindow> {
        let previous = self.resource_window.as_mut()?;
        let result = *previous;
        *previous = ResourceWindow::new(now);
        self.observe_resources();
        Some(result)
    }

    fn queue_snapshot(&self, id: u64, now: Instant) -> QueueSnapshot {
        let pending = &self.requests[&id];
        let r = pending.request;
        let tenant = &self.tenants[&r.tenant];
        let mut snapshot = QueueSnapshot {
            state: QueueState::Ready,
            inflight_count: self.inflight_count,
            inflight_bytes: self.inflight_bytes,
            tenant_inflight: tenant.inflight,
            guarantee_tokens: f64::NAN,
            tenant_elastic_tokens: f64::NAN,
            store_tokens: self.tokens,
            store_elastic_tokens: f64::NAN,
            credit_wait: None,
        };
        if let Some(budget) = &self.io_budget {
            budget.observe_queue_credit(r.tenant, r.cost, tenant.pending.len() == 1, &mut snapshot);
        }
        let (bytes, slots) = self.inflight_reserve(r);
        snapshot.state = if tenant.pending.first() != Some(&id) {
            QueueState::TenantFifo
        } else if self.memory_pressure {
            QueueState::ProcessMemory
        } else if self.io_budget.is_some() && self.memory.guard.blocked(now) {
            QueueState::StoreMemory
        } else if self.inflight_count >= self.limits.inflight_count.saturating_sub(slots) {
            QueueState::InflightCount
        } else if r.memory
            > self
                .limits
                .inflight_bytes
                .saturating_sub(self.inflight_bytes)
                .saturating_sub(bytes)
        {
            QueueState::InflightBytes
        } else if self.io_budget.is_none()
            && self.state == State::Bootstrap
            && (now < self.next_probe || self.inflight_count != 0 || self.tokens < 0.0)
        {
            QueueState::Bootstrap
        } else if self
            .ceilings
            .get(&r.tenant)
            .is_some_and(|c| !c.can_grant(r.cost))
        {
            QueueState::TenantCeiling
        } else {
            snapshot.state
        };
        snapshot
    }

    fn observe_pending_heads(&mut self, now: Instant) {
        if self.traced_pending_count == 0 {
            return;
        }
        // The immutable diagnostic allowlist has at most 16 keyspaces. Visit
        // only their heads, never scan the potentially much larger backlog.
        let observations: smallvec::SmallVec<[(u64, QueueSnapshot); 4]> = self
            .trace_keyspaces
            .iter()
            .filter_map(|tenant| self.tenants.get(tenant)?.pending.first().copied())
            .filter(|id| self.requests[id].trace.is_some())
            .map(|id| (id, self.queue_snapshot(id, now)))
            .collect();
        for (id, snapshot) in observations {
            self.requests
                .get_mut(&id)
                .unwrap()
                .trace
                .as_mut()
                .unwrap()
                .observe(snapshot, now);
        }
    }

    /// Only for calibration tests. Switch out of Auto in a separate update and
    /// drain its reservations before changing the cost unit. A no-op is allowed
    /// in any mode. Failed updates retain the old model and accounting.
    pub fn set_cost_model(&mut self, model: CostModel, now: Instant) -> Result<(), &'static str> {
        model.validate()?;
        if model == self.cost_model {
            return Ok(());
        }
        if self.mode == Mode::Auto || !self.requests.is_empty() || self.inflight_count != 0 {
            return Err(
                "calibration cost updates require off/dryrun mode and no pending or in-flight \
                 Auto requests; change mode and drain first",
            );
        }
        // Even a completed large request can leave token debt. Do not forgive
        // it, or reinterpret it in a different cost unit, when switching models.
        self.refill(now);
        if self.tokens < 0.0
            || self.ceilings.values().any(|ceiling| ceiling.tokens < 0.0)
            || self.io_budget.as_ref().is_some_and(Budget::has_debt)
        {
            return Err("wait for write-admission token debt to settle before changing costs");
        }
        let policies: Vec<_> = self
            .ceilings
            .values()
            .map(|ceiling| ceiling.policy)
            .collect();
        let mut reset = Self::new(self.limits, now);
        reset.trace_keyspaces.clone_from(&self.trace_keyspaces);
        reset.set_detailed_diagnostics(self.detailed_diagnostics, now);
        reset.cost_model = model;
        reset.set_tenant_ceilings(&policies, now);
        if let Some(budget) = &self.io_budget {
            reset.set_io_budget(budget.config.clone(), now);
        }
        reset.set_mode(self.mode, now);
        reset.reason = "cost_model_change";
        reset.memory_pressure = self.memory_pressure;
        reset.memory.guard = std::mem::take(&mut self.memory.guard);
        reset.closed = self.closed;
        // No live reservations remain. Forget old cost history, fairness state
        // and budget together; the new unit starts without positive tokens.
        *self = reset;
        Ok(())
    }

    /// Install startup-only policies before accepting requests. Replacing a
    /// live policy would reinterpret its token debt, so callers must not do it.
    pub fn set_tenant_ceilings(&mut self, policies: &[TenantCeilingPolicy], now: Instant) {
        debug_assert!(self.requests.is_empty() && self.inflight_count == 0);
        self.ceilings = policies
            .iter()
            .map(|policy| (policy.tenant, TenantCeiling::new(*policy, now)))
            .collect();
    }

    /// Current configured rate, burst capacity and token balance by keyspace.
    pub fn tenant_ceiling_status(&self) -> impl Iterator<Item = (u32, f64, f64, f64)> + '_ {
        self.ceilings.iter().map(|(&id, ceiling)| {
            (
                id,
                ceiling.policy.cost_per_sec as f64,
                ceiling.capacity(),
                ceiling.tokens,
            )
        })
    }

    /// Install the startup-only Store admission policy before accepting
    /// requests.
    pub fn set_io_budget(&mut self, config: IoConfig, now: Instant) {
        debug_assert!(self.requests.is_empty() && self.inflight_count == 0);
        self.rate = Some(config.initial_rate);
        self.memory.guard.process_emergency_ratio = config.process_memory_emergency_ratio;
        self.io_budget = Some(Budget::new(config, now));
        self.recovery = super::recovery::Recovery::new(now);
        self.validated_rate = None;
        self.validated_active_set_epoch = 0;
        self.state = State::Open;
        self.reason = "initial_rate";
        self.allocate_io(now);
    }

    fn safe_rate(&self) -> f64 {
        if self.io_budget.is_some() {
            return self
                .rate
                .expect("dynamic admission always has a finite rate");
        }
        match self.state {
            State::Open => f64::INFINITY,
            State::Regulated => self.rate.unwrap(),
            State::Bootstrap => 0.0,
        }
    }

    fn allocate_io(&mut self, now: Instant) {
        let safe = self.safe_rate();
        if let Some(budget) = &mut self.io_budget {
            budget.protect_memory(self.memory.guard.protecting, now);
            budget.allocate(safe, now);
        }
    }

    /// Apply the Store's pressure observations in one decision cycle.
    pub fn update_feedback(
        &mut self,
        pressure: Pressure,
        io: Option<kvengine::write_pressure::RaftIoSample>,
        now: Instant,
    ) {
        if self.io_budget.is_some() {
            self.update_dynamic_feedback(pressure, io, now);
        } else {
            self.update_pressure(pressure, now);
        }
    }

    /// Bounded active-tenant queue and permit diagnostics.
    pub fn tenant_resources(&self) -> Vec<TenantResources> {
        let Some(budget) = &self.io_budget else {
            return vec![];
        };
        self.tenants
            .iter()
            .map(|(&tenant_id, tenant)| {
                let pending = tenant.pending.len();
                let cost = tenant
                    .pending
                    .iter()
                    .map(|id| self.requests[id].request.cost as u128)
                    .sum();
                let head = tenant.pending.first().map(|id| self.requests[id].request);
                let reason = head.map_or(TenantBlock::None, |r| {
                    let (reserved_bytes, reserved_slots) = self.inflight_reserve(r);
                    if self.memory_pressure {
                        TenantBlock::ProcessMemory
                    } else if self.memory.guard.paused {
                        TenantBlock::StoreMemory
                    } else if self.inflight_count
                        >= self.limits.inflight_count.saturating_sub(reserved_slots)
                    {
                        TenantBlock::InflightCount
                    } else if r.memory
                        > self
                            .limits
                            .inflight_bytes
                            .saturating_sub(self.inflight_bytes)
                            .saturating_sub(reserved_bytes)
                    {
                        TenantBlock::InflightBytes
                    } else if budget
                        .guarantee_candidate(r.tenant, r.cost, tenant.pending.len() == 1)
                        .is_some()
                    {
                        TenantBlock::Ready
                    } else if self.memory.guard.protecting {
                        TenantBlock::MemoryElastic
                    } else if !budget.elastic_eligible(r.tenant, r.cost) {
                        TenantBlock::TenantCredit
                    } else {
                        TenantBlock::ElasticCredit
                    }
                });
                TenantResources {
                    tenant: tenant_id,
                    pending_count: pending,
                    pending_cost: cost,
                    pending_bytes: tenant.memory,
                    inflight_count: tenant.inflight,
                    inflight_cost: tenant.inflight_cost,
                    inflight_bytes: tenant.inflight_bytes,
                    protected_pending_bytes: tenant.protected_pending_bytes,
                    protected_inflight_bytes: tenant.protected_inflight_bytes,
                    protected_inflight_count: tenant.protected_inflight_count,
                    block: reason,
                }
            })
            .collect()
    }

    fn budget_backlog(&self) -> (bool, bool, bool) {
        let Some(budget) = &self.io_budget else {
            return (false, false, false);
        };
        let mut elastic = false;
        let mut private = false;
        let mut safety_command_blocked = false;
        for (_, tenant_id) in &self.ready {
            let id = *self.tenants[tenant_id].pending.first().unwrap();
            let request = self.requests[&id].request;
            if !self.fits(request) {
                continue;
            }
            if (request.cost as f64) <= budget.config.guard_cost {
                private |= budget
                    .guarantee_candidate(
                        request.tenant,
                        request.cost,
                        self.tenants[tenant_id].pending.len() == 1,
                    )
                    .is_none();
            } else {
                let envelope_fits = budget.normal_envelope_fits(request.tenant, request.cost);
                elastic |= !envelope_fits || !budget.elastic_eligible(request.tenant, request.cost);
                safety_command_blocked |= !envelope_fits;
            }
        }
        (elastic, private, safety_command_blocked)
    }

    pub fn track_budget_backlog(&mut self, now: Instant) {
        let (elastic, private, safety_command_blocked) = self.budget_backlog();
        if let Some(budget) = &mut self.io_budget {
            budget.safety_command_blocked = safety_command_blocked;
            budget.pending_backlog(elastic, private, now);
        }
    }

    pub fn set_mode(&mut self, mode: Mode, now: Instant) {
        if mode == self.mode {
            return;
        }
        self.refill(now);
        self.mode = mode;
        self.memory.mode_changed(now);
        self.recovery.mode_changed(now);
        self.budget_epoch += 1;
        if self.io_budget.is_some() {
            // A mode switch cannot replace a previously reduced finite Store
            // rate with the startup rate or forgive outstanding debt.
            self.healthy_since = None;
            self.reason = "mode_change";
            self.dynamic_health = [Health::Unknown; 3];
        } else {
            self.bootstrap(now, "mode_change");
        }
        // Keep negative balances and live reservations across every switch.
        self.tokens = self.tokens.min(0.0);
        for ceiling in self.ceilings.values_mut() {
            ceiling.tokens = ceiling.tokens.min(0.0);
        }
        if let Some(budget) = &mut self.io_budget {
            budget.reset_positive(now);
        }
        self.allocate_io(now);
        self.observed_cost = 0.0;
        self.observation_start = now;
        self.recent_rate = None;
        if self.io_budget.is_none() {
            self.epochs = [0; 3];
        }
        self.decrease_pending = [false; 3];
    }

    pub fn close(&mut self) {
        self.closed = true;
    }

    pub fn pending_count(&self) -> usize {
        self.requests.len()
    }

    pub fn active_tenants(&self) -> usize {
        self.io_budget
            .as_ref()
            .map_or(self.tenants.len(), Budget::active_count)
    }

    pub fn dynamic_feedback_status(&self) -> (u8, [Health; 3]) {
        (self.dynamic_causes, self.dynamic_health)
    }

    /// Historical strict-recovery point and its request-activation epoch.
    /// LSM-guarded probes do not require this frequently invalidated point.
    pub fn recovery_history_status(&self) -> (Option<f64>, u64, bool) {
        let valid = self.validated_rate.is_some()
            && self
                .io_budget
                .as_ref()
                .is_some_and(|budget| budget.active_set_epoch() == self.validated_active_set_epoch);
        (self.validated_rate, self.validated_active_set_epoch, valid)
    }

    /// The currently token-blocked head, if any. Its age measures the
    /// Store-wide reservation, not the tenant's total admission wait.
    pub fn reserved_head_status(&self, now: Instant) -> Option<(u32, u64, Duration)> {
        let id = self.reserved_head?;
        let pending = self.requests.get(&id)?;
        let since = self.reserved_since?;
        Some((
            pending.request.tenant,
            pending.request.cost,
            now.saturating_duration_since(since),
        ))
    }

    /// Latest nonempty cost observation window used when entering regulation.
    /// DryRun measures passed-through traffic; Auto measures actual grants.
    pub fn recent_rate(&self) -> Option<f64> {
        self.recent_rate
    }

    /// Dry-run records actual traffic only. It owns no shadow pending queue,
    /// virtual tenant state, or permits that could affect real requests.
    pub fn observe(&mut self, cost: u64, now: Instant) {
        self.observed_cost += cost as f64;
        self.last_admitted = now;
        if self.mode == Mode::DryRun {
            self.bootstrap_completed = true;
        }
    }

    pub fn enqueue(
        &mut self,
        mut request: Request,
        payload: T,
        now: Instant,
    ) -> Result<(), (T, Rejection)> {
        if self.closed {
            return Err((payload, Rejection::Closed));
        }
        if now >= request.deadline {
            return Err((payload, Rejection::Deadline));
        }
        let traced = self.detailed_diagnostics && self.trace_keyspaces.contains(&request.tenant);
        let overhead = ENTRY_OVERHEAD
            + if traced {
                std::mem::size_of::<RequestTrace>()
            } else {
                0
            };
        request.memory = match request.memory.checked_add(overhead) {
            Some(memory) => memory,
            None => return Err((payload, Rejection::Memory)),
        };
        if self
            .io_budget
            .as_ref()
            .is_some_and(|b| request.cost > b.config.max_command_cost)
        {
            return Err((payload, Rejection::Cost));
        }
        if self
            .io_budget
            .as_ref()
            .is_some_and(|b| !b.accepts_tenant(request.tenant))
        {
            return Err((payload, Rejection::Memory));
        }
        let tenant_memory = self.tenants.get(&request.tenant).map_or(0, |t| t.memory);
        if !self.tenants.contains_key(&request.tenant) && self.tenants.len() >= MAX_ACTIVE_TENANTS {
            return Err((payload, Rejection::Memory));
        }
        if request.memory > self.limits.inflight_bytes
            || request.memory
                > self
                    .limits
                    .pending_bytes
                    .saturating_sub(self.pending_bytes)
                    .saturating_sub(self.pending_reserve(request))
            || request.memory
                > self
                    .limits
                    .tenant_pending_bytes
                    .saturating_sub(tenant_memory)
        {
            return Err((payload, Rejection::Memory));
        }
        // A long idle interval is not the same as a backlog that cannot get
        // tokens. Only an actually empty controller forgets its old baseline.
        if self.io_budget.is_none()
            && self.requests.is_empty()
            && self.inflight_count == 0
            && now.saturating_duration_since(self.last_admitted) >= IDLE_TIMEOUT
        {
            self.bootstrap(now, "idle");
            self.recent_rate = None;
            self.tokens = self.tokens.min(0.0);
        }
        self.next_id = match self.next_id.checked_add(1) {
            Some(id) => id,
            None => return Err((payload, Rejection::Closed)),
        };
        let id = self.next_id;
        if !self.tenants.contains_key(&request.tenant) {
            if let Some(budget) = &mut self.io_budget {
                budget.set_active(request.tenant, true, now);
            }
        }
        let floor = self.floor;
        let protected = self.can_protect_pending(request);
        let tenant = self
            .tenants
            .entry(request.tenant)
            .or_insert_with(|| Tenant {
                service: floor,
                ..Tenant::default()
            });
        if tenant.pending.is_empty() {
            // Do not accrue idle credit while a previous permit is settling.
            tenant.service = tenant.service.max(self.floor);
            self.ready.insert((tenant.service, request.tenant));
        }
        tenant.pending.insert(id);
        tenant.memory += request.memory;
        if protected {
            tenant.protected_pending_bytes += request.memory;
        }
        self.pending_bytes += request.memory;
        self.deadlines.insert((request.deadline, id));
        self.requests.insert(
            id,
            Pending {
                request,
                payload,
                protected,
                trace: None,
            },
        );
        if traced {
            let snapshot = self.queue_snapshot(id, now);
            let mut trace = Box::new(RequestTrace::new(snapshot, now));
            if snapshot.state == QueueState::TenantFifo {
                trace.observe(snapshot, now);
            }
            self.requests.get_mut(&id).unwrap().trace = Some(trace);
            self.traced_pending_count += 1;
        }
        self.observe_resources();
        Ok(())
    }

    /// Cancels a queued request. Already admitted work belongs to its permit.
    #[cfg(test)]
    fn cancel(&mut self, id: u64) -> Option<T> {
        if !self.requests.contains_key(&id) {
            return None;
        }
        let pending = self.remove(id);
        self.forget_idle(pending.request.tenant, self.last_refill);
        Some(pending.payload)
    }

    fn remove(&mut self, id: u64) -> Pending<T> {
        let pending = self.requests.remove(&id).unwrap();
        if pending.trace.is_some() {
            self.traced_pending_count -= 1;
        }
        let r = pending.request;
        self.deadlines.remove(&(r.deadline, id));
        let protected = pending.protected;
        let tenant = self.tenants.get_mut(&r.tenant).unwrap();
        let was_head = tenant.pending.first().copied() == Some(id);
        self.ready.remove(&(tenant.service, r.tenant));
        tenant.pending.remove(&id);
        tenant.memory -= r.memory;
        if protected {
            tenant.protected_pending_bytes -= r.memory;
        }
        self.pending_bytes -= r.memory;
        if !tenant.pending.is_empty() {
            self.ready.insert((tenant.service, r.tenant));
        }
        let next_head = if was_head {
            tenant.pending.first().copied()
        } else {
            None
        };
        if let Some(next_id) = next_head {
            let next_request = self.requests[&next_id].request;
            if self.protected_pending(next_request) {
                self.requests.get_mut(&next_id).unwrap().protected = true;
                self.tenants
                    .get_mut(&r.tenant)
                    .unwrap()
                    .protected_pending_bytes += next_request.memory;
            }
        }
        if self.reserved_head == Some(id) {
            self.reserved_head = None;
            self.reserved_since = None;
        }
        pending
    }

    fn forget_idle(&mut self, tenant_id: u32, now: Instant) {
        let tenant = self.tenants.get(&tenant_id).unwrap();
        if tenant.pending.is_empty() && tenant.inflight == 0 {
            self.tenants.remove(&tenant_id);
            if let Some(budget) = &mut self.io_budget {
                budget.set_active(tenant_id, false, now);
            }
        }
    }

    fn protected_pending(&self, request: Request) -> bool {
        self.io_budget.as_ref().is_some_and(|budget| {
            (request.cost as f64) <= budget.config.guard_cost
                && request.memory <= self.protected_command_memory()
        })
    }

    fn can_protect_pending(&self, request: Request) -> bool {
        self.protected_pending(request)
            && self
                .tenants
                .get(&request.tenant)
                .is_none_or(|tenant| tenant.pending.is_empty())
    }

    fn protected_inflight(&self, request: Request) -> bool {
        self.protected_pending(request)
            && self
                .tenants
                .get(&request.tenant)
                .is_none_or(|tenant| tenant.protected_inflight_count == 0)
    }

    fn protected_command_memory(&self) -> usize {
        self.io_budget.as_ref().map_or(0, |budget| {
            (budget.config.guard_cost as usize)
                .saturating_add(ENTRY_OVERHEAD)
                .min(self.limits.tenant_pending_bytes)
                .min(self.limits.inflight_bytes)
        })
    }

    fn protected_positions(&self, capacity: usize, other_tenants: usize) -> usize {
        if capacity == 0 || other_tenants == 0 {
            return 0;
        }
        if other_tenants <= capacity {
            other_tenants
        } else {
            // When there are more tenants than positions, reserve a bounded
            // shared group and rotate eligibility by service.
            (capacity / 4).max(1)
        }
    }

    fn pending_reserve(&self, request: Request) -> usize {
        if self.can_protect_pending(request) || self.io_budget.is_none() {
            return 0;
        }
        let command_memory = self.protected_command_memory();
        if command_memory == 0 {
            return 0;
        }
        let other_tenants = self
            .active_tenants()
            .saturating_sub(usize::from(self.tenants.contains_key(&request.tenant)));
        let positions =
            self.protected_positions(self.limits.pending_bytes / command_memory, other_tenants);
        let target = positions.saturating_mul(command_memory);
        let occupied: usize = self
            .tenants
            .iter()
            .filter(|(tenant, _)| **tenant != request.tenant)
            .map(|(_, tenant)| tenant)
            .map(|t| t.protected_pending_bytes)
            .sum();
        target.saturating_sub(occupied)
    }

    fn inflight_reserve(&self, request: Request) -> (usize, usize) {
        if self.protected_inflight(request) || self.io_budget.is_none() {
            return (0, 0);
        }
        let command_memory = self.protected_command_memory();
        if command_memory == 0 {
            return (0, 0);
        }
        let capacity = self
            .limits
            .inflight_count
            .min(self.limits.inflight_bytes / command_memory);
        let other_tenants = self.active_tenants().saturating_sub(1);
        let slots = self.protected_positions(capacity, other_tenants);
        let bytes = slots.saturating_mul(command_memory);
        let occupied_bytes: usize = self
            .tenants
            .iter()
            .filter(|(tenant, _)| **tenant != request.tenant)
            .map(|(_, tenant)| tenant)
            .map(|t| t.protected_inflight_bytes)
            .sum();
        let occupied_slots: usize = self
            .tenants
            .iter()
            .filter(|(tenant, _)| **tenant != request.tenant)
            .map(|(_, tenant)| tenant)
            .map(|t| t.protected_inflight_count)
            .sum();
        (
            bytes.saturating_sub(occupied_bytes),
            slots.saturating_sub(occupied_slots),
        )
    }

    fn fits(&self, request: Request) -> bool {
        let (bytes, slots) = self.inflight_reserve(request);
        !self.memory_pressure
            && self.inflight_count < self.limits.inflight_count.saturating_sub(slots)
            && request.memory
                <= self
                    .limits
                    .inflight_bytes
                    .saturating_sub(self.inflight_bytes)
                    .saturating_sub(bytes)
    }

    fn eligible(&self, request: Request) -> bool {
        if !self.fits(request) {
            return false;
        }
        if self
            .ceilings
            .get(&request.tenant)
            .is_some_and(|ceiling| !ceiling.can_grant(request.cost))
        {
            return false;
        }
        if self.state == State::Regulated {
            let rate = self.rate.unwrap();
            let capacity = rate * BURST.as_secs_f64();
            if request.cost as f64 > capacity {
                return self.tokens >= 0.0
                    && (request.cost as f64 - capacity) / rate
                        <= MAX_LARGE_REQUEST_DEBT.as_secs_f64();
            }
        }
        true
    }

    pub fn poll(&mut self, now: Instant) -> Option<Action<T>> {
        self.refill(now);
        self.observe_pending_heads(now);
        if let Some(&(deadline, id)) = self.deadlines.first() {
            if self.closed || self.mode != Mode::Auto || deadline <= now {
                let pending = self.remove(id);
                self.forget_idle(pending.request.tenant, now);
                let reason = if self.closed {
                    Rejection::Closed
                } else if deadline <= now {
                    Rejection::Deadline
                } else {
                    Rejection::ModeChange
                };
                return Some(Action::Reject(pending.payload, reason, pending.trace));
            }
        }
        if self.mode != Mode::Auto
            || self.closed
            || self.memory_pressure
            || (self.io_budget.is_some() && self.memory.guard.blocked(now))
            || self.inflight_count >= self.limits.inflight_count
        {
            return None;
        }
        if self.io_budget.is_none()
            && now.saturating_duration_since(self.last_admitted) >= IDLE_TIMEOUT
            && self.state != State::Bootstrap
            && self.requests.is_empty()
            && self.inflight_count == 0
        {
            self.bootstrap(now, "idle");
            self.recent_rate = None;
            self.tokens = self.tokens.min(0.0);
        }
        if self.state == State::Bootstrap
            && (now < self.next_probe || self.inflight_count != 0 || self.tokens < 0.0)
        {
            return None;
        }
        if self.io_budget.is_some()
            && self.reserved_head.is_some_and(|id| {
                !self.requests.get(&id).is_some_and(|pending| {
                    self.io_budget
                        .as_ref()
                        .unwrap()
                        .normal_envelope_fits(pending.request.tenant, pending.request.cost)
                })
            })
        {
            self.reserved_head = None;
            self.reserved_since = None;
        }
        let mut io_charge = None;
        let id = if self.io_budget.is_some() {
            let budget = self.io_budget.as_ref().unwrap();
            let private = self
                .ready
                .iter()
                .filter_map(|(_, tenant_id)| {
                    let id = *self.tenants[tenant_id].pending.first()?;
                    let request = self.requests[&id].request;
                    self.fits(request)
                        .then(|| {
                            budget.guarantee_candidate(
                                *tenant_id,
                                request.cost,
                                self.tenants[tenant_id].pending.len() == 1,
                            )
                        })
                        .flatten()
                        .map(|service| (service, id))
                })
                .min()
                .map(|(_, id)| id);
            let normal = private.or_else(|| {
                // Private service remains available during restart. Other
                // work must first complete the single metered restart probe.
                if budget.reopening() {
                    return None;
                }
                self.reserved_head
                    .filter(|id| {
                        self.requests.get(id).is_some_and(|pending| {
                            let request = pending.request;
                            self.fits(request)
                                && budget.normal_envelope_fits(request.tenant, request.cost)
                        })
                    })
                    .or_else(|| {
                        self.ready.iter().find_map(|(_, tenant_id)| {
                            let id = *self.tenants[tenant_id].pending.first().unwrap();
                            let request = self.requests[&id].request;
                            (self.fits(request)
                                && budget.normal_envelope_fits(request.tenant, request.cost))
                            .then_some(id)
                        })
                    })
            });
            if let Some(id) = normal {
                let request = self.requests[&id].request;
                io_charge = self.io_budget.as_mut().unwrap().charge(
                    request.tenant,
                    request.cost,
                    private == Some(id),
                );
                if io_charge.is_none() {
                    if private.is_none() {
                        if self.reserved_head != Some(id) {
                            self.reserved_since = Some(now);
                        }
                        self.reserved_head = Some(id);
                    }
                    self.token_bound = true;
                    return None;
                }
                id
            } else {
                // A legal command outside the current credit/debt envelope
                // must wait for a bounded probe or recovery, never receive a
                // permanent size-policy rejection.
                let private_pending = self.ready.iter().any(|(_, tenant_id)| {
                    let id = *self.tenants[tenant_id].pending.first().unwrap();
                    let request = self.requests[&id].request;
                    (request.cost as f64) <= budget.config.guard_cost
                        && (!budget.reopening()
                            || (self.fits(request)
                                && budget
                                    .guarantee_candidate(
                                        *tenant_id,
                                        request.cost,
                                        self.tenants[tenant_id].pending.len() == 1,
                                    )
                                    .is_some()))
                });
                let safe_to_probe = !private_pending
                    && now >= self.next_probe
                    && self.dynamic_health[1] == Health::Healthy
                    && self.dynamic_health[2] == Health::Healthy
                    && self.dynamic_health[0] != Health::Pressured
                    && budget.old_grants_drained
                    && !budget.last_decision(now).stalled;
                let candidate = safe_to_probe
                    .then(|| {
                        self.ready.iter().find_map(|(_, tenant_id)| {
                            let id = *self.tenants[tenant_id].pending.first().unwrap();
                            let request = self.requests[&id].request;
                            (self.fits(request)
                                && budget.probe_eligible(request.tenant, request.cost, now))
                            .then_some(id)
                        })
                    })
                    .flatten();
                let Some(id) = candidate else {
                    self.token_bound = self.ready.iter().any(|(_, tenant_id)| {
                        let id = *self.tenants[tenant_id].pending.first().unwrap();
                        self.fits(self.requests[&id].request)
                    });
                    return None;
                };
                let request = self.requests[&id].request;
                io_charge = self.io_budget.as_mut().unwrap().charge_probe(
                    request.tenant,
                    request.cost,
                    now,
                );
                if io_charge.is_none() {
                    self.token_bound = true;
                    return None;
                }
                self.next_probe = now + PROBE_INTERVAL;
                id
            }
        } else {
            let id = self
                .reserved_head
                .filter(|id| {
                    self.requests
                        .get(id)
                        .is_some_and(|p| self.eligible(p.request))
                })
                .or_else(|| {
                    self.ready.iter().find_map(|(_, tenant_id)| {
                        let id = *self.tenants[tenant_id].pending.first().unwrap();
                        self.eligible(self.requests[&id].request).then_some(id)
                    })
                });
            let Some(id) = id else {
                // A budget too small for every oversized head is still a lack of
                // budget, not lack of demand. Healthy recovery must be able to grow
                // out of this situation without admitting unbounded debt.
                if self.state == State::Regulated
                    && self.ready.iter().any(|(_, tenant)| {
                        let id = self.tenants[tenant].pending.first().unwrap();
                        self.fits(self.requests[id].request)
                    })
                {
                    self.token_bound = true;
                }
                return None;
            };
            let request = self.requests[&id].request;
            if self.state == State::Regulated {
                let capacity = self.rate.unwrap() * BURST.as_secs_f64();
                let needed = (request.cost as f64).min(capacity);
                if self.tokens < needed {
                    if self.reserved_head != Some(id) {
                        self.reserved_since = Some(now);
                    }
                    self.reserved_head = Some(id);
                    self.token_bound = true;
                    return None;
                }
            }
            id
        };
        let request = self.requests[&id].request;
        let protected = self.protected_inflight(request);
        let pending = self.remove(id);
        let tenant = self.tenants.get_mut(&request.tenant).unwrap();
        self.ready.remove(&(tenant.service, request.tenant));
        self.floor = self.floor.max(tenant.service);
        let service_cost = self
            .io_budget
            .as_ref()
            .map_or(request.cost as u128, |budget| {
                let elastic = io_charge.map_or(request.cost as f64, |c| c.elastic + c.probe);
                (elastic / budget.weight(request.tenant)).ceil() as u128
            });
        tenant.service = tenant.service.saturating_add(service_cost);
        tenant.inflight += 1;
        tenant.inflight_bytes += request.memory;
        tenant.inflight_cost += request.cost as u128;
        if protected {
            tenant.protected_inflight_bytes += request.memory;
            tenant.protected_inflight_count += 1;
        }
        if !tenant.pending.is_empty() {
            self.ready.insert((tenant.service, request.tenant));
        }
        let grant_id = if self.io_budget.is_some() {
            self.next_grant_id = self
                .next_grant_id
                .checked_add(1)
                .expect("admission grant sequence exhausted");
            self.inflight_grants.insert(self.next_grant_id);
            self.next_grant_id
        } else {
            0
        };
        self.inflight_count += 1;
        self.inflight_bytes += request.memory;
        self.observe_resources();
        let charged = self.state == State::Regulated && self.io_budget.is_none();
        let ceiling_charged = if self.io_budget.is_some() {
            false
        } else if let Some(ceiling) = self.ceilings.get_mut(&request.tenant) {
            ceiling.tokens -= request.cost as f64;
            true
        } else {
            false
        };
        if charged {
            self.tokens -= request.cost as f64;
        }
        if self.state == State::Bootstrap {
            self.next_probe = now + PROBE_INTERVAL;
        }
        self.observe(request.cost, now);
        self.memory.admitted(request.cost);
        Some(Action::Run(
            pending.payload,
            Reservation {
                store_admitted: self.io_budget.is_some() && self.memory.guard.enabled(),
                tenant: request.tenant,
                cost: request.cost,
                memory: request.memory,
                charged,
                ceiling_charged,
                epoch: self.budget_epoch,
                io_charge,
                service_cost,
                grant_id,
                protected,
                trace: pending.trace,
            },
        ))
    }

    /// Only work proven not to have started may refund cost. Completion always
    /// releases in-flight resources, even after a mode switch or early
    /// response.
    pub fn complete(&mut self, reservation: Reservation, started: bool, now: Instant) {
        self.refill(now);
        if reservation.grant_id != 0 {
            self.inflight_grants.remove(&reservation.grant_id);
        }
        self.inflight_count -= 1;
        self.inflight_bytes -= reservation.memory;
        let tenant = self.tenants.get_mut(&reservation.tenant).unwrap();
        self.ready.remove(&(tenant.service, reservation.tenant));
        tenant.inflight -= 1;
        tenant.inflight_bytes -= reservation.memory;
        tenant.inflight_cost -= reservation.cost as u128;
        if reservation.protected {
            tenant.protected_inflight_bytes -= reservation.memory;
            tenant.protected_inflight_count -= 1;
        }
        if !started {
            tenant.service = tenant
                .service
                .saturating_sub(reservation.service_cost)
                .max(self.floor);
            if let Some(charge) = reservation.io_charge {
                if charge.probe > 0.0 {
                    self.io_budget
                        .as_mut()
                        .unwrap()
                        .complete_probe(charge, false, now);
                } else {
                    self.io_budget.as_mut().unwrap().refund(
                        reservation.tenant,
                        charge,
                        reservation.epoch == self.budget_epoch,
                    );
                }
            }
            if reservation.charged {
                self.tokens += reservation.cost as f64;
                if reservation.epoch != self.budget_epoch {
                    self.tokens = self.tokens.min(0.0);
                }
                self.clip_tokens();
            }
            if reservation.ceiling_charged {
                let ceiling = self.ceilings.get_mut(&reservation.tenant).unwrap();
                ceiling.tokens = (ceiling.tokens + reservation.cost as f64).min(ceiling.capacity());
            }
        } else {
            self.bootstrap_completed = true;
            if let Some(charge) = reservation.io_charge.filter(|charge| charge.probe > 0.0) {
                self.io_budget
                    .as_mut()
                    .unwrap()
                    .complete_probe(charge, true, now);
            }
        }
        // Reborrow after updating the shared bucket.
        let tenant = &self.tenants[&reservation.tenant];
        if !tenant.pending.is_empty() {
            self.ready.insert((tenant.service, reservation.tenant));
        }
        self.forget_idle(reservation.tenant, now);
    }

    fn clip_tokens(&mut self) {
        let capacity = self.rate.map_or(0.0, |rate| rate * BURST.as_secs_f64());
        self.tokens = self.tokens.min(capacity);
    }

    fn refill(&mut self, now: Instant) {
        let elapsed = now
            .saturating_duration_since(self.last_refill)
            .as_secs_f64();
        if let Some(rate) = self.rate.filter(|_| self.io_budget.is_none()) {
            self.tokens += elapsed * rate;
            self.clip_tokens();
        }
        self.last_refill = now;
        if let Some(budget) = &mut self.io_budget {
            if self.mode == Mode::Auto {
                budget.refill(now);
            } else {
                budget.pause(now);
            }
        }
        for ceiling in self.ceilings.values_mut() {
            ceiling.refill(now);
        }
    }

    fn bootstrap(&mut self, now: Instant, reason: &'static str) {
        self.state = State::Bootstrap;
        self.reason = reason;
        self.healthy_since = None;
        self.pressured_since = [None; 3];
        self.bootstrap_completed = false;
        self.next_probe = now;
        self.last_adjust = now;
        self.token_bound = false;
    }

    /// Combine Raft IO, apply, and Store LSM evidence before changing the one
    /// finite Store rate. A source can submit a candidate, but no source owns
    /// an independently refillable rate.
    fn update_dynamic_feedback(
        &mut self,
        pressure: Pressure,
        io: Option<kvengine::write_pressure::RaftIoSample>,
        now: Instant,
    ) {
        self.refill(now);
        if self.mode != Mode::Auto {
            return;
        }

        let combined = self.memory.active();
        if !combined {
            self.recovery
                .observe(pressure.lsm, pressure.store_lsm_ratio, now);
        }
        let drained = self
            .inflight_grants
            .first()
            .is_none_or(|id| *id > self.action_grant_watermark);
        let stall_grants_drained = self.stall_grant_watermark.is_none_or(|watermark| {
            self.inflight_grants
                .first()
                .is_none_or(|id| *id > watermark)
        });
        let budget = self.io_budget.as_mut().unwrap();
        budget.old_grants_drained = drained;
        budget.stall_grants_drained = stall_grants_drained;
        let io_decision = match io {
            Some(sample) => budget.update(sample, now),
            None => budget.last_decision(now),
        };
        self.recovery.retired(io_decision.old_work_retired, now);
        if io_decision.stalled {
            self.stall_grant_watermark.get_or_insert(self.next_grant_id);
        } else {
            self.stall_grant_watermark = None;
        }

        let samples = [pressure.wal, pressure.apply, pressure.lsm];
        let mut health = [Health::Unknown; 3];
        for (domain, sample) in samples.iter().enumerate() {
            let max_age = if domain == 2 {
                LSM_MAX_AGE
            } else {
                SAMPLE_INTERVAL * 5
            };
            health[domain] = if now.saturating_duration_since(sample.at) > max_age {
                Health::Unknown
            } else {
                sample.health
            };
            if sample.generation <= self.epochs[domain] {
                continue;
            }
            self.epochs[domain] = sample.generation;
            if health[domain] == Health::Pressured {
                let since = *self.pressured_since[domain].get_or_insert(now);
                if domain == 2 || now.saturating_duration_since(since) >= Duration::from_millis(300)
                {
                    self.decrease_pending[domain] = true;
                }
            } else {
                self.pressured_since[domain] = None;
                self.decrease_pending[domain] = false;
            }
        }
        // Detailed Raft feedback and coarse WAL lifetime describe the same
        // physical work. Use the coarse source only while detailed feedback is
        // unavailable; never give the same batch two cut votes.
        let detailed_io = io_decision.health != Health::Unknown;
        if detailed_io {
            health[0] = io_decision.health;
        }
        self.dynamic_health = health;
        if combined {
            // Store memory has one candidate producer. Do not also spend the
            // old heartbeat epoch on a second multiplicative LSM cut.
            self.decrease_pending[2] = false;
        }
        // Live IO stall is a lane gate on the same rate partition, so apply
        // its latest state even when this tick does not change R.
        self.allocate_io(now);
        // Coarse WAL is a fallback for the same IO domain, not an extra vote.
        // Its recovery path below needs a longer healthy interval, so a
        // fallback cut cannot permanently ratchet the rate downward.
        let coarse_io = !detailed_io && health[0] != Health::Unknown;
        let io_cut = if detailed_io {
            io_decision.cut
        } else {
            coarse_io && self.decrease_pending[0]
        };
        let safety_causes = (if self.decrease_pending[1] {
            APPLY_CAUSE
        } else {
            0
        }) | (if self.decrease_pending[2] {
            LSM_CAUSE
        } else {
            0
        });
        let rate = self.rate.expect("dynamic admission has a finite rate");
        let nominal = self.io_budget.as_ref().unwrap().active_count() as f64
            * self.io_budget.as_ref().unwrap().config.guarantee_rate;
        let demand = self.pending_count() > 0 || self.inflight_count > 0;
        let memory_candidate = if now.saturating_duration_since(self.last_adjust) >= ADJUST_INTERVAL
        {
            self.memory
                .candidate(rate, nominal, demand, drained, now)
                .filter(|next| next.is_normal() && *next < rate)
        } else {
            None
        };
        let causes = safety_causes
            | if io_cut { IO_CAUSE } else { 0 }
            | if memory_candidate.is_some() {
                LSM_CAUSE
            } else {
                0
            };

        if causes != 0 && now.saturating_duration_since(self.last_adjust) >= ADJUST_INTERVAL {
            let ordinary_floor = rate.min(nominal);
            let can_cross_guarantee = safety_causes != 0 || io_decision.guarantee_overload;
            let next = if safety_causes != 0 || (io_cut && can_cross_guarantee) {
                rate * DECREASE
            } else if io_cut {
                (rate * DECREASE).max(ordinary_floor)
            } else {
                rate
            };
            let next = memory_candidate.map_or(next, |candidate| next.min(candidate));
            if next.is_normal() && next < rate {
                self.rate = Some(next);
                // Failed exploration must not immediately resume the faster
                // path after an ordinary recovery clears its cause. This does
                // not alter the existing cut or 5% recovery decisions.
                self.exploration_not_before = now + Duration::from_secs(20);
                self.state = State::Regulated;
                self.dynamic_causes |= causes;
                self.reason = if causes & LSM_CAUSE != 0 {
                    "lsm"
                } else if safety_causes & APPLY_CAUSE != 0 {
                    "apply"
                } else {
                    "raft_io"
                };
                if causes & IO_CAUSE != 0 {
                    self.validated_rate = None;
                }
                self.recovery.cut(safety_causes & LSM_CAUSE != 0, now);
                if memory_candidate.is_some() {
                    self.memory.cut(now);
                    let budget = self.io_budget.as_mut().unwrap();
                    if self.memory.guard.blocked(now) {
                        budget.reset_positive(now);
                    } else {
                        budget.reset_elastic_credit(now);
                    }
                }
                self.last_adjust = now;
                self.healthy_since = None;
                self.action_grant_watermark = self.next_grant_id;
                self.decrease_pending = [false; 3];
                self.allocate_io(now);
                self.io_budget.as_mut().unwrap().record_action(io, now);
            } else if io_cut && !can_cross_guarantee {
                // At the guarantee boundary, begin a fresh guarantee-only
                // observation after older elastic grants and batches retire.
                self.action_grant_watermark = self.next_grant_id;
                self.reason = "guarantee_only";
                self.last_adjust = now;
                self.io_budget.as_mut().unwrap().record_action(io, now);
            }
            return;
        }

        let safety_healthy =
            health[1] == Health::Healthy && health[2] == Health::Healthy && !self.memory_pressure;
        let (elastic_pending, private_pending, _) = self.budget_backlog();
        let memory_recovery_demand =
            combined && self.memory.regulated && (elastic_pending || private_pending);
        // Rebuild a reduced private partition before reopening elastic. This
        // still requires independent, fresh downstream safety and retirement.
        if rate < nominal
            && self.dynamic_causes & (IO_CAUSE | APPLY_CAUSE) == 0
            && private_pending
            && drained
            && safety_healthy
            && detailed_io
            && io_decision.health == Health::Healthy
            && !io_decision.stalled
            && !self.io_budget.as_ref().unwrap().reopening()
            && io_decision.old_work_retired
            && self.memory.private_recovery_ready(now)
            && now.saturating_duration_since(self.last_adjust) >= Duration::from_secs(5)
        {
            self.memory.probe(rate, now);
            self.rate = Some((rate * 1.25).min(nominal));
            self.reason = "guarantee_recovery";
            self.last_adjust = now;
            self.action_grant_watermark = self.next_grant_id;
            self.allocate_io(now);
            self.io_budget.as_mut().unwrap().record_action(io, now);
            return;
        }

        let exploration_safe = safety_healthy
            && self.dynamic_causes == 0
            && self.memory.exploration_safe(now)
            && now >= self.exploration_not_before
            && rate >= nominal;
        if !exploration_safe {
            self.io_budget.as_mut().unwrap().reset_exploration();
        }
        let fast_probe = exploration_safe
            && (io_decision.exploration_ready
                || (memory_recovery_demand && io_decision.partition_exploration_ready))
            && now.saturating_duration_since(self.last_adjust) >= Duration::from_secs(5);
        let lane_paused = io_decision.stalled || self.io_budget.as_ref().unwrap().reopening();
        let io_healthy = health[0] == Health::Healthy && !lane_paused;
        let has_io_cause = self.dynamic_causes & IO_CAUSE != 0;
        let exploring = self.dynamic_causes == 0;
        // Once LSM has regulated this Store, bounded IO probes also require
        // slow-source validation after every increase, even after causes clear.
        let guarded_recovery = self.recovery.enabled && !combined;
        let probing_io = exploring
            || self.dynamic_causes == IO_CAUSE
            || ((guarded_recovery || (combined && self.memory.regulated))
                && self.dynamic_causes & APPLY_CAUSE == 0);
        self.recovery.blocked = if self.memory_pressure {
            super::recovery::Block::Memory
        } else if health[1] != Health::Healthy {
            super::recovery::Block::Apply
        } else if health[2] == Health::Unknown {
            super::recovery::Block::Stale
        } else if health[2] != Health::Healthy {
            super::recovery::Block::LsmPressure
        } else {
            super::recovery::Block::Io
        };
        let eligible_health = !lane_paused
            && safety_healthy
            && (!guarded_recovery || detailed_io)
            && if probing_io && detailed_io {
                // Tiny physical queue oscillations can hold strict recovery
                // forever under periodic batches. The independent probe gate
                // still requires low IO latency and no material backlog.
                io_decision.probe_safe
            } else if self.dynamic_causes != 0 && !has_io_cause && detailed_io {
                io_decision.safety_recoverable
            } else {
                io_healthy
            };
        if !eligible_health {
            self.healthy_since = None;
            return;
        }
        let since = *self.healthy_since.get_or_insert(now);
        let healthy_for = now.saturating_duration_since(since);
        let budget = self.io_budget.as_ref().unwrap();
        let binding = (if probing_io && detailed_io {
            io_decision.probe_binding
        } else {
            io_decision.binding
        }) || budget.shortfall > 0.0
            || elastic_pending
            || (memory_recovery_demand && io_decision.partition_binding);
        if self.dynamic_causes == 0 && io_healthy && io_decision.recover && binding && drained {
            self.validated_rate = Some(rate);
            self.validated_active_set_epoch = budget.active_set_epoch();
        }
        if now.saturating_duration_since(self.last_adjust) < ADJUST_INTERVAL || !binding || !drained
        {
            self.recovery.blocked = if !drained {
                super::recovery::Block::OldGrants
            } else if !binding {
                super::recovery::Block::NoDemand
            } else {
                super::recovery::Block::Settling
            };
            return;
        }

        if guarded_recovery {
            let gate = self.recovery.gate(now);
            self.recovery.blocked = gate;
            if gate != super::recovery::Block::Ready {
                return;
            }
        }

        let historical = self.validated_rate.filter(|_| {
            self.validated_active_set_epoch == self.io_budget.as_ref().unwrap().active_set_epoch()
        });
        let safety_recovery = !guarded_recovery
            && !has_io_cause
            && self.dynamic_causes != 0
            && healthy_for >= HEALTHY_WINDOW
            && io_decision.queue_stable
            && io_decision.old_work_retired
            && historical.is_some_and(|point| rate < point);
        let io_recovery = if probing_io && detailed_io {
            io_decision.probe_ready || (memory_recovery_demand && io_decision.partition_probe_ready)
        } else {
            io_healthy && (io_decision.recover || (coarse_io && drained))
        };
        let io_recovery = healthy_for >= Duration::from_secs(5) && io_recovery;
        if !safety_recovery && !io_recovery && !fast_probe {
            self.recovery.blocked = super::recovery::Block::Confirming;
            return;
        }
        // Accumulate IO and memory health in parallel, but never let either
        // ordinary recovery or fast exploration bypass memory validation.
        // probe() retains its rollback point and restarts the 20–80s gate.
        if !self.memory.recovery_ready(now) {
            self.recovery.blocked = super::recovery::Block::MemoryRecovery;
            return;
        }
        let increase = if fast_probe { 0.10 } else { INCREASE };
        let next = (rate * (1.0 + increase)).min((1u64 << 53) as f64);
        let next = if safety_recovery {
            next.min(historical.unwrap())
        } else {
            next
        };
        if next <= rate {
            return;
        }
        if guarded_recovery {
            self.recovery.confirm(rate);
            self.recovery.probe(rate, next, now);
        }
        self.memory.probe(rate, now);
        self.rate = Some(next);
        self.reason = if safety_recovery {
            "safety_recovery"
        } else if fast_probe {
            "healthy_fast_probe"
        } else {
            "healthy_probe"
        };
        self.last_adjust = now;
        self.action_grant_watermark = self.next_grant_id;
        if !safety_recovery || next >= historical.unwrap() {
            self.dynamic_causes = 0;
            self.state = State::Open;
        }
        self.allocate_io(now);
        self.io_budget.as_mut().unwrap().record_action(io, now);
    }

    /// Each domain votes independently. A new LSM epoch may shrink the shared
    /// budget once; fast samples cannot repeatedly spend the same slow
    /// evidence.
    pub fn update_pressure(&mut self, pressure: Pressure, now: Instant) {
        if self.io_budget.is_some() {
            self.update_dynamic_feedback(pressure, None, now);
            return;
        }
        self.refill(now);
        let elapsed = now.saturating_duration_since(self.observation_start);
        if elapsed >= ADJUST_INTERVAL {
            if self.observed_cost > 0.0 {
                self.recent_rate = Some(self.observed_cost / elapsed.as_secs_f64());
            }
            self.observed_cost = 0.0;
            self.observation_start = now;
        }
        if self.mode == Mode::Off {
            return;
        }
        let samples = [pressure.wal, pressure.apply, pressure.lsm];
        let mut healthy = true;
        let mut unknown = false;

        for (domain, sample) in samples.iter().enumerate() {
            let max_age = if domain == 2 {
                LSM_MAX_AGE
            } else {
                SAMPLE_INTERVAL * 5
            };
            let health = if now.saturating_duration_since(sample.at) > max_age {
                Health::Unknown
            } else {
                sample.health
            };
            healthy &= health == Health::Healthy;
            unknown |= health == Health::Unknown;
            if sample.generation <= self.epochs[domain] {
                continue;
            }
            self.epochs[domain] = sample.generation;
            if health == Health::Pressured {
                let start = *self.pressured_since[domain].get_or_insert(now);
                if domain == 2 || now.saturating_duration_since(start) >= Duration::from_millis(300)
                {
                    self.decrease_pending[domain] = true;
                }
            } else {
                self.pressured_since[domain] = None;
                self.decrease_pending[domain] = false;
            }
        }
        healthy &= !self.memory_pressure;
        if !healthy {
            self.healthy_since = None;
        }
        if unknown {
            self.decrease_pending = [false; 3];
            self.pressured_since = [None; 3];
            if self.state != State::Bootstrap {
                self.bootstrap(now, "unknown_pressure");
                self.allocate_io(now);
            }
            return;
        }
        if let Some(domain) = self.decrease_pending.iter().position(|pending| *pending) {
            let reason = ["wal", "apply", "lsm"][domain];
            if now.saturating_duration_since(self.last_adjust) >= ADJUST_INTERVAL {
                let base = if self.state == State::Regulated {
                    self.rate
                } else {
                    self.recent_rate
                };
                if let Some(base) = base {
                    let rate = base * DECREASE;
                    if rate.is_normal() && rate > 0.0 {
                        self.rate = Some(rate);
                        self.clip_tokens();
                        self.state = State::Regulated;
                        self.reason = reason;
                        self.last_adjust = now;
                        self.allocate_io(now);
                        self.decrease_pending = [false; 3];
                    } else {
                        self.bootstrap(now, "budget_precision");
                    }
                }
            }
            self.token_bound = false;
            return;
        }
        if !healthy {
            return;
        }
        let healthy_since = *self.healthy_since.get_or_insert(now);
        if now.saturating_duration_since(healthy_since) < HEALTHY_WINDOW {
            return;
        }
        match self.state {
            State::Bootstrap if self.bootstrap_completed && self.tokens >= 0.0 => {
                self.state = State::Open;
                self.reason = "healthy";
                self.rate = None;
                self.tokens = 0.0;
            }
            State::Regulated
                if now.saturating_duration_since(self.last_adjust) >= ADJUST_INTERVAL =>
            {
                let bound = self.token_bound;
                if bound {
                    self.rate = self
                        .rate
                        .map(|rate| (rate * (1.0 + INCREASE)).min((1u64 << 53) as f64));
                    self.reason = "healthy_probe";
                    self.last_adjust = now;
                } else if self.tokens >= 0.0 && self.requests.is_empty() {
                    self.state = State::Open;
                    self.rate = None;
                    self.tokens = 0.0;
                    self.reason = "healthy";
                }
                self.token_bound = false;
            }
            _ => {}
        }
        self.allocate_io(now);
    }

    pub fn next_wakeup(&self, now: Instant) -> Instant {
        let mut next = now + SAMPLE_INTERVAL;
        if let Some(&(deadline, _)) = self.deadlines.first() {
            next = next.min(deadline);
        }
        if let (Some(id), Some(rate)) = (self.reserved_head, self.rate) {
            if let Some(pending) = self.requests.get(&id) {
                let cost = (pending.request.cost as f64).min(rate * BURST.as_secs_f64());
                let wait = ((cost - self.tokens) / rate).max(0.001);
                if wait.is_finite() && wait < SAMPLE_INTERVAL.as_secs_f64() {
                    next = next.min(now + Duration::from_secs_f64(wait));
                }
            }
        }
        if self.mode == Mode::Auto && !self.closed {
            for (&tenant_id, ceiling) in &self.ceilings {
                let Some(tenant) = self.tenants.get(&tenant_id) else {
                    continue;
                };
                let Some(&id) = tenant.pending.first() else {
                    continue;
                };
                if let Some(wait) = ceiling.time_until_grant(self.requests[&id].request.cost) {
                    if !wait.is_zero() {
                        next = next.min(now + wait);
                    }
                }
            }
        }
        if self.mode == Mode::Auto && !self.closed {
            if let Some(budget) = &self.io_budget {
                for (_, tenant) in &self.ready {
                    let id = *self.tenants[tenant].pending.first().unwrap();
                    if let Some(wait) = budget.wait(
                        *tenant,
                        self.requests[&id].request.cost,
                        self.tenants[tenant].pending.len() == 1,
                    ) {
                        if !wait.is_zero() {
                            next = next.min(now + wait);
                        }
                    }
                }
            }
        }
        next.max(now + Duration::from_millis(1))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn dynamic_controller(now: Instant) -> Controller<u64> {
        let mut c = controller(now);
        c.set_io_budget(super::super::budget::tests::config(), now);
        c.state = State::Open;
        c.allocate_io(now);
        c
    }

    fn prime_idle_probe(c: &mut Controller<u64>, now: Instant) -> Instant {
        for generation in 1..=4 {
            let at = now + Duration::from_millis(100 * generation);
            let idle = super::super::budget::tests::idle_sample(at, generation, now);
            c.update_feedback(pressure(at, generation, Health::Healthy), Some(idle), at);
        }
        now + Duration::from_millis(400)
    }

    #[test]
    fn test_stall_recovery_retires_pre_stall_grants_across_mode_changes() {
        let now = Instant::now();
        let mut c = dynamic_controller(now);
        c.enqueue(request(2, 50, now), 1, now).unwrap();
        let (_, permit) = run(&mut c, now + SAMPLE_INTERVAL);
        let rate = c.rate;

        // This grant has not reached Raft IO yet. Its retirement must be
        // checked independently of the watermark from the last rate action.
        for tick in 2..=4 {
            let at = now + SAMPLE_INTERVAL * tick;
            let mut io = super::super::budget::tests::sample(at, tick as u64, 100);
            io.oldest_age = Duration::from_millis(11);
            io.submitted_through = 101;
            c.update_feedback(pressure(at, tick as u64, Health::Healthy), Some(io), at);
        }
        assert_eq!(c.stall_grant_watermark, Some(permit.grant_id));
        for tick in 5..=30 {
            let at = now + SAMPLE_INTERVAL * tick;
            let mut io = super::super::budget::tests::sample(at, tick as u64, 100);
            io.submitted_through = 100 + tick as u64;
            io.completed_through = io.submitted_through;
            c.update_feedback(pressure(at, tick as u64, Health::Healthy), Some(io), at);
            let budget = c.io_budget.as_ref().unwrap();
            assert!(budget.old_grants_drained);
            assert!(!budget.stall_grants_drained);
            assert_eq!(budget.effective_rate, 0.0);
        }

        // Mode changes discard credit, but cannot forget ownership of an
        // outstanding grant or turn it into post-stall work.
        c.set_mode(Mode::Off, now + SAMPLE_INTERVAL * 31);
        c.set_mode(Mode::Auto, now + SAMPLE_INTERVAL * 32);
        assert_eq!(c.stall_grant_watermark, Some(permit.grant_id));
        c.complete(permit, true, now + SAMPLE_INTERVAL * 32);
        c.enqueue(
            request(2, 50, now + SAMPLE_INTERVAL * 32),
            2,
            now + SAMPLE_INTERVAL * 32,
        )
        .unwrap();
        let mut restart_probes = 0;
        for tick in 33..=50 {
            let at = now + SAMPLE_INTERVAL * tick;
            let mut io = super::super::budget::tests::sample(at, tick as u64, 100);
            io.submitted_through = 100 + tick as u64;
            io.completed_through = io.submitted_through;
            c.update_feedback(pressure(at, tick as u64, Health::Healthy), Some(io), at);
            if let Some(Action::Run(payload, probe)) = c.poll(at) {
                assert_eq!(payload, 2);
                assert_eq!(probe.io_charge.unwrap().probe, 50.0);
                restart_probes += 1;
                c.complete(probe, true, at);
            }
        }
        assert_eq!(restart_probes, 1);
        assert_eq!(c.stall_grant_watermark, None);
        assert!(c.io_budget.as_ref().unwrap().effective_rate > 0.0);
        assert_eq!(c.rate, rate);
        assert_eq!(c.inflight_count, 0);
    }

    #[test]
    fn test_small_command_can_restart_elastic_when_private_credit_is_empty() {
        let now = Instant::now();
        let mut c = dynamic_controller(now);
        for tick in 1..=20 {
            let at = now + SAMPLE_INTERVAL * tick;
            let mut io = super::super::budget::tests::sample(at, tick as u64, 100);
            io.submitted_through = 100 + tick as u64;
            io.completed_through = io.submitted_through;
            if tick <= 3 {
                io.oldest_age = Duration::from_millis(11);
            }
            c.update_feedback(pressure(at, tick as u64, Health::Healthy), Some(io), at);
        }
        assert!(c.io_budget.as_ref().unwrap().reopening());
        let at = now + SAMPLE_INTERVAL * 20;
        c.enqueue(request(2, 10, at), 1, at).unwrap();
        let (_, probe) = run(&mut c, at);
        let charge = probe.io_charge.unwrap();
        assert_eq!(charge.guarantee, 0.0);
        assert_eq!(charge.probe, 10.0);
        c.complete(probe, true, at);
        assert_eq!(c.io_budget.as_ref().unwrap().effective_rate, 0.0);

        // Permit completion alone cannot reopen the lane while the fresh
        // physical envelope following the probe is still outstanding.
        let at = now + SAMPLE_INTERVAL * 21;
        let mut io = super::super::budget::tests::sample(at, 21, 100);
        io.submitted_through = 121;
        io.completed_through = 120;
        c.update_feedback(pressure(at, 21, Health::Healthy), Some(io), at);
        assert_eq!(c.io_budget.as_ref().unwrap().effective_rate, 0.0);
        let at = now + SAMPLE_INTERVAL * 22;
        io.generation = 22;
        io.observed_at = at;
        io.completed_through = 121;
        c.update_feedback(pressure(at, 22, Health::Healthy), Some(io), at);
        assert!(!c.io_budget.as_ref().unwrap().reopening());
        assert!(c.io_budget.as_ref().unwrap().effective_rate > 0.0);
        assert_eq!(c.rate, Some(2_000.0));
    }

    #[test]
    fn test_unrunnable_private_head_does_not_block_stall_restart_probe() {
        let now = Instant::now();
        let mut c = dynamic_controller(now);
        let command_memory = request(1, 10, now).memory + ENTRY_OVERHEAD;
        c.limits.inflight_count = 2;
        c.limits.inflight_bytes = 2 * command_memory;

        for tick in 1..=20 {
            let at = now + SAMPLE_INTERVAL * tick;
            let mut io = super::super::budget::tests::sample(at, tick as u64, 100);
            io.submitted_through = 100 + tick as u64;
            io.completed_through = io.submitted_through;
            if tick <= 3 {
                io.oldest_age = Duration::from_millis(11);
            }
            c.update_feedback(pressure(at, tick as u64, Health::Healthy), Some(io), at);
        }
        assert!(c.io_budget.as_ref().unwrap().reopening());

        // One protected victim grant occupies its tenant's private slot. The
        // next victim head must leave the second slot for the offender probe.
        let at = now + SAMPLE_INTERVAL * 20;
        c.enqueue(request(1, 10, at), 1, at).unwrap();
        let at = at + SAMPLE_INTERVAL;
        let (payload, victim) = run(&mut c, at);
        assert_eq!(payload, 1);
        assert!(victim.protected);
        c.enqueue(request(1, 10, at), 2, at).unwrap();
        let victim_head = c.requests[&c.next_id].request;
        c.enqueue(request(2, 50, at), 3, at).unwrap();
        let offender_head = c.requests[&c.next_id].request;
        assert!(!c.fits(victim_head));
        assert!(c.fits(offender_head));
        let budget = c.io_budget.as_ref().unwrap();
        assert!(
            budget
                .guarantee_candidate(1, victim_head.cost, true)
                .is_some()
        );
        assert!(budget.probe_eligible(2, offender_head.cost, at));

        let (payload, probe) = run(&mut c, at);
        assert_eq!(payload, 3);
        assert_eq!(probe.io_charge.unwrap().probe, offender_head.cost as f64);
        c.complete(probe, false, at);
        c.complete(victim, true, at);
    }

    #[test]
    fn test_coarse_healthy_feedback_cannot_raise_rate_before_restart_probe() {
        let now = Instant::now();
        let mut c = dynamic_controller(now);
        c.enqueue(request(2, 50, now), 1, now).unwrap();
        for tick in 1..=20 {
            let at = now + SAMPLE_INTERVAL * tick;
            let mut io = super::super::budget::tests::sample(at, tick as u64, 100);
            io.submitted_through = 100 + tick as u64;
            io.completed_through = io.submitted_through;
            if tick <= 3 {
                io.oldest_age = Duration::from_millis(11);
            }
            c.update_feedback(pressure(at, tick as u64, Health::Healthy), Some(io), at);
        }
        assert!(c.io_budget.as_ref().unwrap().reopening());

        // Without new detailed IO, the controller falls back to coarse WAL.
        // Its healthy clock must not bypass the outstanding restart check.
        for tick in 21..=100 {
            let at = now + SAMPLE_INTERVAL * tick;
            c.update_feedback(pressure(at, tick as u64, Health::Healthy), None, at);
            assert_eq!(c.rate, Some(2_000.0));
            assert!(c.healthy_since.is_none());
        }
        assert!(c.io_budget.as_ref().unwrap().reopening());
        assert!(c.budget_backlog().0);
    }

    fn feedback_window(
        c: &mut Controller<u64>,
        now: Instant,
        second: u64,
        persist_micros: u64,
        queued_bytes: usize,
        completed_through: u64,
        utilization: f64,
    ) {
        super::super::budget::tests::seed_feedback_demand(
            c.io_budget.as_mut().unwrap(),
            utilization,
            0.4,
        );
        for tick in 1..=10 {
            let generation = (second - 1) * 10 + tick;
            let at = now + Duration::from_millis((second - 1) * 1_000 + tick * 100);
            let mut io = super::super::budget::tests::sample(at, generation, persist_micros);
            io.queued_bytes = queued_bytes;
            io.completed_through = completed_through;
            c.update_feedback(pressure(at, generation, Health::Healthy), Some(io), at);
        }
    }

    fn low_memory(c: &mut Controller<u64>, now: Instant, second: u64, bytes: u64) {
        c.memory.observe(
            Some(kvengine::limiter::store_guard::MemorySample {
                at: now + Duration::from_secs(second - 1),
                bytes,
                soft: 100_000,
                hard: 200_000,
                enabled: true,
                flush_completed: 0,
                reclaimed_bytes: 0,
                process_memory_ratio: 0.0,
            }),
            false,
            now + Duration::from_secs(second - 1),
        );
    }

    fn memory_recovery_window(
        c: &mut Controller<u64>,
        now: Instant,
        second: u64,
        bytes: u64,
        persist_micros: u64,
    ) {
        super::super::budget::tests::seed_alternating_partition_demand(
            c.io_budget.as_mut().unwrap(),
        );
        for tick in 1..=10 {
            let generation = (second - 1) * 10 + tick;
            let at = now + Duration::from_millis(generation * 100);
            c.memory.observe(
                Some(kvengine::limiter::store_guard::MemorySample {
                    at,
                    bytes,
                    soft: 100_000,
                    hard: 200_000,
                    enabled: true,
                    flush_completed: 0,
                    reclaimed_bytes: 0,
                    process_memory_ratio: 0.0,
                }),
                false,
                at,
            );
            let io = super::super::budget::tests::sample(at, generation, persist_micros);
            c.update_feedback(pressure(at, generation, Health::Healthy), Some(io), at);
        }
    }

    #[test]
    fn test_memory_recovery_overlaps_io_confirmation_and_reuses_low_water_exploration() {
        for (bytes, persist_micros, expected) in [
            (100, 100, 1_848.0),
            (80_000, 100, 1_764.0),
            (100, 700, 1_600.0),
        ] {
            let now = Instant::now();
            let mut c = dynamic_controller(now);
            c.dynamic_causes = LSM_CAUSE;
            c.state = State::Regulated;
            c.rate = Some(1_600.0);
            c.memory.cut(now);
            c.allocate_io(now);
            let mut pending = request(2, 800, now);
            pending.deadline = now + Duration::from_secs(120);
            c.enqueue(pending, 1, now).unwrap();

            // The memory and physical IO windows advance together. Neither
            // a low watermark nor demand alone may bypass their gates.
            for second in 1..=20 {
                memory_recovery_window(&mut c, now, second, bytes, persist_micros);
                assert_eq!(c.rate, Some(1_600.0));
            }
            memory_recovery_window(&mut c, now, 21, bytes, persist_micros);
            assert_eq!(
                c.rate,
                Some(if persist_micros == 100 {
                    1_680.0
                } else {
                    1_600.0
                })
            );

            // A successful memory recovery retains rollback history, but a
            // low-water Store can accelerate the next validated increase.
            for second in 22..=41 {
                memory_recovery_window(&mut c, now, second, bytes, persist_micros);
                assert_eq!(
                    c.rate,
                    Some(if persist_micros == 100 {
                        1_680.0
                    } else {
                        1_600.0
                    })
                );
            }
            memory_recovery_window(&mut c, now, 42, bytes, persist_micros);
            assert!(
                (c.rate.unwrap() - expected).abs() < 1e-9,
                "rate={:?}, expected={expected}, probes={}, blocked={:?}",
                c.rate,
                c.memory.probes,
                c.recovery.blocked
            );
            assert!(c.memory.regulated);
            assert_eq!(c.memory.probes, if persist_micros == 100 { 2 } else { 0 });
            assert_eq!(
                c.reason,
                if bytes == 100 && persist_micros == 100 {
                    "healthy_fast_probe"
                } else if persist_micros == 100 {
                    "healthy_probe"
                } else {
                    "initial_rate"
                }
            );
        }
    }

    #[test]
    fn test_post_memory_fast_probe_requires_low_water_history_and_pending_work() {
        for keep_pending in [false, true] {
            let now = Instant::now();
            let mut c = dynamic_controller(now);
            c.dynamic_causes = LSM_CAUSE;
            c.state = State::Regulated;
            c.rate = Some(1_600.0);
            c.memory.cut(now);
            c.allocate_io(now);
            let mut pending = request(2, 800, now);
            pending.deadline = now + Duration::from_secs(120);
            c.enqueue(pending, 1, now).unwrap();
            for second in 1..=41 {
                memory_recovery_window(&mut c, now, second, 80_000, 100);
            }
            assert_eq!(c.rate, Some(1_680.0));
            // Healthy IO recorded near soft cannot fund a fast probe on the
            // first low-water sample. Ordinary recovery keeps its 5% step.
            memory_recovery_window(&mut c, now, 42, 74_000, 100);
            assert!(
                (c.rate.unwrap() - 1_764.0).abs() < 1e-9,
                "rate={:?}, probes={}, blocked={:?}",
                c.rate,
                c.memory.probes,
                c.recovery.blocked
            );
            if !keep_pending {
                c.cancel(1);
            }
            for second in 43..=63 {
                memory_recovery_window(&mut c, now, second, 74_000, 100);
            }
            let expected = if keep_pending { 1_940.4 } else { 1_764.0 };
            assert!(
                (c.rate.unwrap() - expected).abs() < 1e-9,
                "rate={:?}, expected={expected}, probes={}, blocked={:?}",
                c.rate,
                c.memory.probes,
                c.recovery.blocked
            );
        }
    }

    #[test]
    fn test_accelerated_memory_recovery_retains_rollback_and_backoff() {
        let now = Instant::now();
        let mut c = dynamic_controller(now);
        c.dynamic_causes = LSM_CAUSE;
        c.state = State::Regulated;
        c.rate = Some(1_600.0);
        c.memory.cut(now);
        c.allocate_io(now);
        let mut pending = request(2, 800, now);
        pending.deadline = now + Duration::from_secs(120);
        c.enqueue(pending, 1, now).unwrap();
        for second in 1..=42 {
            memory_recovery_window(&mut c, now, second, 74_000, 100);
        }
        assert!(
            (c.rate.unwrap() - 1_848.0).abs() < 1e-9,
            "rate={:?}, probes={}, blocked={:?}",
            c.rate,
            c.memory.probes,
            c.recovery.blocked
        );

        // Pressure returns after the accelerated probe. Undo that probe and
        // retain the existing doubled recovery interval, without an emergency.
        // Short occupancy spikes do not fail a probe. Sustained pressure
        // still rolls it back before any further capacity exploration.
        for second in 43..=46 {
            memory_recovery_window(&mut c, now, second, 101_000, 100);
        }
        assert_eq!(c.rate, Some(1_680.0));
        assert_eq!(c.memory.rollbacks, 1);
        assert_eq!(c.memory.recovery_delay, Duration::from_secs(40));
        assert_eq!(c.memory.guard.entries, 0);
        for second in 47..=86 {
            memory_recovery_window(&mut c, now, second, 74_000, 100);
            assert_eq!(c.rate, Some(1_680.0));
        }
        memory_recovery_window(&mut c, now, 87, 74_000, 100);
        assert!(
            (c.rate.unwrap() - 1_764.0).abs() < 1e-9,
            "rate={:?}, probes={}, blocked={:?}",
            c.rate,
            c.memory.probes,
            c.recovery.blocked
        );
    }

    #[test]
    fn test_low_memory_exploration_tolerates_one_hold_without_reusing_windows() {
        let now = Instant::now();
        let mut c = dynamic_controller(now);
        c.io_budget.as_mut().unwrap().set_active(1, true, now);
        for second in 1..=5 {
            low_memory(&mut c, now, second, 100);
            feedback_window(
                &mut c,
                now,
                second,
                if second == 3 { 700 } else { 100 },
                0,
                100,
                0.99,
            );
        }
        assert_eq!(c.rate, Some(2_200.0));
        assert_eq!(c.reason, "healthy_fast_probe");
        for second in 6..=9 {
            low_memory(&mut c, now, second, 100);
            feedback_window(&mut c, now, second, 100, 0, 100, 0.99);
        }
        assert_eq!(c.rate, Some(2_200.0));
    }

    #[test]
    fn test_near_soft_memory_cannot_use_accelerated_exploration() {
        let now = Instant::now();
        let mut c = dynamic_controller(now);
        c.io_budget.as_mut().unwrap().set_active(1, true, now);
        for second in 1..=5 {
            low_memory(&mut c, now, second, 80_000);
            feedback_window(
                &mut c,
                now,
                second,
                if second == 3 { 700 } else { 100 },
                0,
                100,
                0.99,
            );
        }
        assert_eq!(c.rate, Some(2_000.0));
    }

    #[test]
    fn test_fast_exploration_keeps_sustained_io_cut_unchanged() {
        let now = Instant::now();
        let mut c = dynamic_controller(now);
        c.io_budget.as_mut().unwrap().set_active(1, true, now);
        for second in 1..=3 {
            low_memory(&mut c, now, second, 100);
            feedback_window(&mut c, now, second, 2_000, 0, 100, 0.99);
        }
        assert_eq!(c.rate, Some(1_600.0));
        assert_eq!(c.reason, "raft_io");
        assert!(c.exploration_not_before >= now + Duration::from_secs(23));
    }

    #[test]
    fn test_periodic_healthy_demand_probes_above_initial_store_rate() {
        let now = Instant::now();
        let mut c = dynamic_controller(now);
        c.io_budget.as_mut().unwrap().set_active(1, true, now);
        for second in 1..=6 {
            let queued = if second % 2 == 0 {
                32 * 1024
            } else {
                16 * 1024
            };
            feedback_window(&mut c, now, second, 100, queued, 100, 0.99);
        }
        assert_eq!(c.rate, Some(2_100.0));
        assert_eq!(c.reason, "healthy_probe");
    }

    #[test]
    fn test_periodic_queue_oscillation_does_not_relax_lsm_recovery() {
        let now = Instant::now();
        let mut c = dynamic_controller(now);
        c.dynamic_causes = LSM_CAUSE;
        c.state = State::Regulated;
        c.rate = Some(1_600.0);
        c.allocate_io(now);
        c.io_budget.as_mut().unwrap().set_active(1, true, now);
        for second in 1..=8 {
            let queued = if second % 2 == 0 {
                32 * 1024
            } else {
                16 * 1024
            };
            feedback_window(&mut c, now, second, 100, queued, 100, 0.99);
        }
        assert_eq!(c.rate, Some(1_600.0));
        assert_eq!(c.dynamic_causes, LSM_CAUSE);
    }

    #[test]
    fn test_loose_probe_demand_does_not_recover_mixed_io_and_lsm_cut() {
        let now = Instant::now();
        let mut c = dynamic_controller(now);
        c.dynamic_causes = IO_CAUSE | LSM_CAUSE;
        c.state = State::Regulated;
        c.rate = Some(1_600.0);
        c.allocate_io(now);
        c.io_budget.as_mut().unwrap().set_active(1, true, now);
        for second in 1..=8 {
            feedback_window(&mut c, now, second, 100, 0, 100, 0.99);
        }
        let decision = c
            .io_budget
            .as_ref()
            .unwrap()
            .last_decision(now + Duration::from_secs(8));
        assert!(decision.probe_safe);
        assert!(decision.probe_binding);
        assert!(!decision.binding);
        assert_eq!(c.rate, Some(1_600.0));
        assert_eq!(c.dynamic_causes, IO_CAUSE | LSM_CAUSE);
    }

    #[test]
    fn test_lsm_recovery_probes_with_periodic_demand_and_tenant_churn() {
        let now = Instant::now();
        let mut c = dynamic_controller(now);
        c.dynamic_causes = LSM_CAUSE;
        c.state = State::Regulated;
        c.rate = Some(1_600.0);
        c.allocate_io(now);
        c.recovery.cut(true, now);
        for second in 1..=45 {
            // Request-level idle/reactivation must not invalidate recovery.
            let at = now + Duration::from_secs(second - 1);
            c.io_budget.as_mut().unwrap().set_active(1, false, at);
            c.io_budget.as_mut().unwrap().set_active(1, true, at);
            let queued = if second % 2 == 0 {
                32 * 1024
            } else {
                16 * 1024
            };
            feedback_window(&mut c, now, second, 100, queued, 100, 0.99);
            if second < 20 {
                assert_eq!(c.rate, Some(1_600.0));
            }
        }
        assert!(c.rate.unwrap() >= 1_680.0);
        assert!(c.rate.unwrap() <= 1_764.0);
        assert_eq!(c.recovery.attempts, 2);
        assert_eq!(c.recovery.confirmed, 1);
        assert_eq!(c.recovery.interrupted, 0);
    }

    #[test]
    fn test_fast_memory_recovery_recognizes_alternating_partition_waits() {
        for memory_bytes in [None, Some(400), Some(650)] {
            let now = Instant::now();
            let mut c = dynamic_controller(now);
            c.dynamic_causes = LSM_CAUSE;
            c.state = State::Regulated;
            c.rate = Some(1_600.0);
            c.allocate_io(now);
            if memory_bytes.is_some() {
                c.memory.cut(now);
            }
            let mut pending = request(2, 800, now);
            pending.deadline = now + Duration::from_secs(60);
            c.enqueue(pending, 1, now).unwrap();

            for second in 1..=26 {
                super::super::budget::tests::seed_alternating_partition_demand(
                    c.io_budget.as_mut().unwrap(),
                );
                for tick in 1..=10 {
                    let generation = (second - 1) * 10 + tick;
                    let at = now + Duration::from_millis(generation * 100);
                    if let Some(bytes) = memory_bytes {
                        c.memory.observe(
                            Some(kvengine::limiter::store_guard::MemorySample {
                                at,
                                bytes,
                                soft: 600,
                                hard: 2000,
                                enabled: true,
                                flush_completed: 0,
                                reclaimed_bytes: 0,
                                process_memory_ratio: 0.0,
                            }),
                            false,
                            at,
                        );
                    }
                    let io = super::super::budget::tests::sample(at, generation, 100);
                    c.update_feedback(pressure(at, generation, Health::Healthy), Some(io), at);
                    if second < 20 && memory_bytes != Some(650) {
                        assert_eq!(c.rate, Some(1_600.0));
                    }
                }
            }

            if memory_bytes == Some(400) {
                assert_eq!(c.rate, Some(1_680.0));
                assert_eq!(c.memory.probes, 1);
                assert_eq!(c.reason, "healthy_probe");
            } else {
                // Slow-only feedback keeps its existing demand rule. Fast
                // feedback above soft must still veto every recovery probe.
                assert!(c.rate.unwrap() <= 1_600.0);
                assert_eq!(c.memory.probes, 0);
            }
        }
    }

    #[test]
    fn test_raft_io_cuts_twice_then_probes_after_low_latency_and_retirement() {
        let now = Instant::now();
        let mut c = dynamic_controller(now);
        c.io_budget.as_mut().unwrap().set_active(1, true, now);
        c.io_budget.as_mut().unwrap().set_active(3, true, now);

        for second in 1..=3 {
            feedback_window(&mut c, now, second, 20_000, 0, 100, 0.99);
            if second < 3 {
                assert_eq!(c.rate, Some(2_000.0));
            }
        }
        assert_eq!(c.rate, Some(1_600.0));
        assert_eq!(c.dynamic_causes, IO_CAUSE);
        for second in 4..=6 {
            feedback_window(&mut c, now, second, 3_000, 0, 100, 0.99);
        }
        assert_eq!(c.rate, Some(1_280.0));
        assert!(
            c.io_budget
                .as_ref()
                .unwrap()
                .tenant_status()
                .all(|tenant| tenant.guaranteed == 200.0)
        );

        for second in 7..=8 {
            let queued = if second % 2 == 0 {
                32 * 1024
            } else {
                16 * 1024
            };
            feedback_window(&mut c, now, second, 100, queued, 99, 0.99);
            let decision = c
                .io_budget
                .as_ref()
                .unwrap()
                .last_decision(now + Duration::from_secs(second));
            assert!(!decision.old_work_retired);
            assert!(!decision.probe_safe);
            assert_eq!(c.rate, Some(1_280.0));
        }
        for second in 9..=14 {
            let queued = if second % 2 == 0 {
                32 * 1024
            } else {
                16 * 1024
            };
            feedback_window(&mut c, now, second, 100, queued, 100, 0.99);
            let decision = c
                .io_budget
                .as_ref()
                .unwrap()
                .last_decision(now + Duration::from_secs(second));
            assert!(decision.old_work_retired);
            assert!(decision.probe_safe);
            if second < 14 {
                assert_eq!(c.rate, Some(1_280.0));
            }
        }
        assert_eq!(c.rate, Some(1_344.0));
        assert_eq!(c.reason, "healthy_probe");
    }

    #[test]
    fn test_private_guarantee_bypasses_elastic_debt_and_reserved_head() {
        let now = Instant::now();
        let mut c = dynamic_controller(now);
        c.enqueue(request(1, 10, now), 1, now).unwrap();
        c.enqueue(request(3, 170, now), 3, now).unwrap();
        let at = now + Duration::from_millis(200);
        let (_, first_victim) = run(&mut c, at);
        let (_, offender) = run(&mut c, at);
        assert!(c.io_budget.as_ref().unwrap().store_tokens() < 0.0);
        c.enqueue(request(3, 100, now), 4, at).unwrap();
        assert!(c.poll(at).is_none());
        assert!(c.reserved_head.is_some());
        c.enqueue(request(1, 10, now), 1, at).unwrap();
        let (id, victim) = run(&mut c, at);
        assert_eq!(id, 1);
        assert_eq!(victim.io_charge().unwrap().elastic, 0.0);
        c.complete(victim, false, at);
        c.complete(first_victim, true, at);
        c.complete(offender, true, at);
    }

    #[test]
    fn test_only_non_backlogged_tenant_can_borrow_future_guarantee() {
        let now = Instant::now();
        let mut c = dynamic_controller(now);
        c.enqueue(request(1, 10, now), 1, now).unwrap();
        c.enqueue(request(1, 10, now), 2, now).unwrap();

        // Initial credit is empty. A backlogged tenant waits for refill rather
        // than splitting a sustained queue into one-command debt cohorts.
        assert!(c.poll(now).is_none());
        assert_eq!(c.io_budget.as_ref().unwrap().protected_debt_grants(), 0);

        // Once the second request is gone, the latency-sensitive single head
        // may bridge one bounded future-guarantee window.
        assert_eq!(c.cancel(2), Some(2));
        let (payload, permit) = run(&mut c, now);
        assert_eq!(payload, 1);
        assert_eq!(permit.io_charge.unwrap().guarantee, 10.0);
        assert_eq!(c.io_budget.as_ref().unwrap().protected_debt_grants(), 1);
        c.complete(permit, true, now);
    }

    #[test]
    fn test_idle_victim_keeps_private_credit_in_regulated_budget() {
        let now = Instant::now();
        let mut c = dynamic_controller(now);
        c.state = State::Regulated;
        c.rate = Some(1_600.0);
        c.allocate_io(now);
        c.enqueue(request(1, 10, now), 1, now).unwrap();
        c.enqueue(request(3, 130, now), 3, now).unwrap();
        let at = now + Duration::from_millis(200);
        let (_, victim) = run(&mut c, at);
        let (_, offender) = run(&mut c, at);
        assert!(c.io_budget.as_ref().unwrap().store_tokens() < 0.0);
        c.complete(victim, true, at);
        assert!(!c.tenants.contains_key(&1));

        // The offender's elastic debt and reserved head cannot spend the
        // victim's private credit while its request queue is briefly empty.
        c.enqueue(request(3, 100, now), 4, at).unwrap();
        assert!(c.poll(at).is_none());
        assert!(c.reserved_head.is_some());
        let total = c.io_budget.as_ref().unwrap().total_tokens();
        c.enqueue(request(1, 10, now), 2, at).unwrap();
        let (id, next_victim) = run(&mut c, at);
        assert_eq!(id, 2);
        assert_eq!(next_victim.io_charge().unwrap().guarantee, 10.0);
        assert_eq!(c.io_budget.as_ref().unwrap().total_tokens(), total - 10.0);
        assert!(!next_victim.charged);
        c.complete(next_victim, true, at);
        assert_eq!(c.io_budget.as_ref().unwrap().total_tokens(), total - 10.0);
        c.complete(offender, true, at);
    }

    #[test]
    fn test_idle_credit_mode_switch_keeps_debt_and_refunds_old_permit_once() {
        let now = Instant::now();
        let mut c = dynamic_controller(now);
        c.state = State::Regulated;
        c.rate = Some(1_600.0);
        c.allocate_io(now);
        c.enqueue(request(1, 10, now), 1, now).unwrap();
        c.enqueue(request(3, 130, now), 3, now).unwrap();
        let at = now + Duration::from_millis(200);
        let (_, victim) = run(&mut c, at);
        let (_, offender) = run(&mut c, at);
        c.complete(victim, true, at);
        c.enqueue(request(1, 10, now), 2, at).unwrap();
        let (_, canceled) = run(&mut c, at);
        c.enqueue(request(3, 100, now), 4, at).unwrap();
        assert!(c.poll(at).is_none());
        let debt = c.io_budget.as_ref().unwrap().store_tokens();
        assert!(debt < 0.0);

        c.set_mode(Mode::Off, at);
        assert!(matches!(
            c.poll(at),
            Some(Action::Reject(4, Rejection::ModeChange, _))
        ));
        c.set_mode(Mode::Auto, at);
        assert_eq!(c.rate, Some(1_600.0));
        assert_eq!(c.io_budget.as_ref().unwrap().store_tokens(), debt);
        assert_eq!(c.io_budget.as_ref().unwrap().total_tokens(), 0.0);

        // A permit from the previous epoch can cancel its own charge, but
        // cannot seed positive credit in the newly enforcing epoch.
        c.complete(canceled, false, at);
        c.complete(offender, true, at);
        assert_eq!(c.inflight_count, 0);
        assert_eq!(c.pending_count(), 0);
        assert_eq!(c.io_budget.as_ref().unwrap().total_tokens(), 0.0);
        assert_eq!(c.io_budget.as_ref().unwrap().store_tokens(), debt);
        assert!(c.io_budget.as_ref().unwrap().has_debt());
        let canceled_tenant = c
            .io_budget
            .as_ref()
            .unwrap()
            .tenant_status()
            .find(|tenant| tenant.tenant == 1);
        assert!(canceled_tenant.is_none());
    }

    #[test]
    fn test_legal_five_mib_command_uses_bounded_probe_and_preserves_debt() {
        let now = Instant::now();
        let mut c = dynamic_controller(now);
        let mut config = super::super::budget::tests::config();
        config.initial_rate = 100.0 * 1_048_576.0;
        config.guarantee_rate = 20.0 * 1_048_576.0;
        config.guard_cost = 64.0 * 1_024.0;
        config.guarantee_burst = Duration::from_millis(20);
        config.elastic_burst = Duration::from_millis(20);
        config.debt = Duration::from_millis(20);
        config.max_command_cost = 8 * 1_048_576;
        c.set_io_budget(config, now);
        let at = prime_idle_probe(&mut c, now);
        let cost = 5 * 1_048_576;
        c.enqueue(request(3, cost, at), 3, at).unwrap();
        let (_, probe) = run(&mut c, at);
        assert_eq!(probe.io_charge().unwrap().probe, cost as f64);
        assert_eq!(c.io_budget.as_ref().unwrap().probe_debt(), cost as f64);
        c.set_mode(Mode::Off, at);
        c.set_mode(Mode::Auto, at);
        c.complete(probe, true, at);
        assert_eq!(c.io_budget.as_ref().unwrap().probe_debt(), cost as f64);
    }

    #[test]
    fn test_first_large_command_can_probe_after_idle_raft_generations() {
        let now = Instant::now();
        let mut c = dynamic_controller(now);
        let mut config = super::super::budget::tests::config();
        config.initial_rate = 100.0 * 1_048_576.0;
        config.guarantee_rate = 20.0 * 1_048_576.0;
        config.guard_cost = 64.0 * 1_024.0;
        config.guarantee_burst = Duration::from_millis(20);
        config.elastic_burst = Duration::from_millis(20);
        config.debt = Duration::from_millis(20);
        config.max_command_cost = 8 * 1_048_576;
        c.set_io_budget(config, now);

        let at = prime_idle_probe(&mut c, now + Duration::from_millis(1600));
        let cost = 5 * 1_048_576;
        c.enqueue(request(3, cost, at), 3, at).unwrap();
        let (_, permit) = run(&mut c, at);
        assert_eq!(permit.io_charge().unwrap().probe, cost as f64);
        c.complete(permit, true, at);
    }

    #[test]
    fn test_large_only_tenant_can_probe_again_after_sparse_io() {
        let now = Instant::now();
        let mut c = dynamic_controller(now);
        let mut config = super::super::budget::tests::config();
        config.initial_rate = 100.0 * 1_048_576.0;
        config.guarantee_rate = 20.0 * 1_048_576.0;
        config.guard_cost = 64.0 * 1_024.0;
        config.guarantee_burst = Duration::from_millis(20);
        config.elastic_burst = Duration::from_millis(20);
        config.debt = Duration::from_millis(20);
        config.max_command_cost = 8 * 1_048_576;
        c.set_io_budget(config, now);
        let first_at = prime_idle_probe(&mut c, now);
        let cost = 5 * 1_048_576;
        c.enqueue(request(3, cost, first_at), 3, first_at).unwrap();
        let (_, first) = run(&mut c, first_at);
        c.complete(first, true, first_at + Duration::from_millis(100));

        let at = now + Duration::from_secs(2);
        let mut sparse = super::super::budget::tests::sample(at, 5, 100);
        sparse.persist.count = 1;
        c.update_feedback(pressure(at, 5, Health::Healthy), Some(sparse), at);
        c.enqueue(request(3, cost, at), 3, at).unwrap();
        c.track_budget_backlog(at);
        assert!(c.io_budget.as_ref().unwrap().safety_command_blocked);
        assert!(c.poll(at).is_none());

        let retry = at + PROBE_INTERVAL;
        let mut idle = super::super::budget::tests::idle_sample(retry, 6, at);
        idle.submitted_through = 100;
        idle.completed_through = 100;
        c.update_feedback(pressure(retry, 6, Health::Healthy), Some(idle), retry);
        let (_, second) = run(&mut c, retry);
        assert_eq!(second.io_charge().unwrap().probe, cost as f64);
        c.complete(second, true, retry);
    }

    #[test]
    fn test_multiple_pressure_domains_make_one_store_rate_cut() {
        let now = Instant::now();
        let mut c = dynamic_controller(now);
        let mut first = pressure(now, 1, Health::Healthy);
        first.apply.health = Health::Pressured;
        c.update_feedback(first, None, now);
        let at = now + ADJUST_INTERVAL;
        let mut second = pressure(at, 2, Health::Pressured);
        second.apply.health = Health::Pressured;
        c.update_feedback(second, None, at);
        assert_eq!(c.rate, Some(1_600.0));
        assert_eq!(
            c.dynamic_causes & (APPLY_CAUSE | LSM_CAUSE),
            APPLY_CAUSE | LSM_CAUSE
        );
    }

    #[test]
    fn test_store_ownership_and_held_permit_survive_mode_switches() {
        let at = Instant::now();
        let mut c = dynamic_controller(at);
        c.memory.observe(
            Some(kvengine::limiter::store_guard::MemorySample {
                at,
                bytes: 100,
                soft: 600,
                hard: 1000,
                enabled: true,
                flush_completed: 0,
                reclaimed_bytes: 0,
                process_memory_ratio: 0.0,
            }),
            false,
            at,
        );
        c.enqueue(request(1, 10, at), 1, at).unwrap();
        let now = at + Duration::from_millis(200);
        let (_, permit) = run(&mut c, now);
        assert!(permit.store_admitted);
        assert_eq!(c.inflight_count, 1);
        c.set_mode(Mode::Off, now);
        c.set_mode(Mode::DryRun, now);
        c.set_mode(Mode::Auto, now);
        assert!(permit.store_admitted);
        c.complete(permit, false, now);
        assert_eq!(c.inflight_count, 0);
        assert_eq!(c.inflight_bytes, 0);
    }

    #[test]
    fn test_private_partition_recovers_before_elastic_without_bypassing_io_cuts() {
        for io_cause in [0, IO_CAUSE] {
            let at = Instant::now();
            let mut c = dynamic_controller(at);
            c.dynamic_causes = LSM_CAUSE | io_cause;
            c.state = State::Regulated;
            c.rate = Some(100.0);
            c.memory.cut(at);
            for second in 0..=2 {
                let now = at + Duration::from_secs(second);
                c.memory.observe(
                    Some(kvengine::limiter::store_guard::MemorySample {
                        at: now,
                        bytes: 550 + second * 50,
                        soft: 600,
                        hard: 1000,
                        enabled: true,
                        flush_completed: 0,
                        reclaimed_bytes: 0,
                        process_memory_ratio: 0.0,
                    }),
                    false,
                    now,
                );
            }
            assert!(c.memory.guard.protecting);
            let queued_at = at + Duration::from_secs(2);
            c.enqueue(request(1, 10, queued_at), 1, queued_at).unwrap();
            c.enqueue(request(2, 10, queued_at), 2, queued_at).unwrap();
            c.allocate_io(queued_at);
            for tick in 21..=85 {
                let now = at + Duration::from_millis(tick * 100);
                // Offered private work continuously consumes earned credit;
                // the pending head still needs its next refill at feedback.
                let budget = c.io_budget.as_mut().unwrap();
                while budget.charge(1, 10, true).is_some() {}
                while budget.charge(2, 10, true).is_some() {}
                c.memory.observe(
                    Some(kvengine::limiter::store_guard::MemorySample {
                        at: now,
                        bytes: 400,
                        soft: 600,
                        hard: 1000,
                        enabled: true,
                        flush_completed: 1,
                        reclaimed_bytes: 1000,
                        process_memory_ratio: 0.0,
                    }),
                    false,
                    now,
                );
                let io = super::super::budget::tests::sample(now, tick, 100);
                c.update_feedback(pressure(now, tick, Health::Healthy), Some(io), now);
            }
            assert!(c.memory.guard.protecting);
            assert_eq!(c.io_budget.as_ref().unwrap().effective_rate, 0.0);
            if io_cause == 0 {
                assert!(c.rate.unwrap() > 100.0);
                assert_eq!(c.reason, "guarantee_recovery");
            } else {
                assert_eq!(c.rate, Some(100.0));
            }
        }
    }

    #[test]
    fn test_memory_emergency_blocks_guarantee_and_probe_before_latches() {
        let at = Instant::now();
        let mut c = dynamic_controller(at);
        for second in 0..=5 {
            let now = at + Duration::from_secs(second);
            c.memory.observe(
                Some(kvengine::limiter::store_guard::MemorySample {
                    at: now,
                    bytes: 1000,
                    soft: 600,
                    hard: 1000,
                    enabled: true,
                    flush_completed: 0,
                    reclaimed_bytes: 0,
                    process_memory_ratio: 0.96,
                }),
                true,
                now,
            );
        }
        let at = at + Duration::from_secs(5);
        c.enqueue(request(1, 10, at), 1, at).unwrap();
        c.enqueue(request(3, 100, at), 3, at).unwrap();
        assert!(c.poll(at + Duration::from_millis(200)).is_none());
        assert_eq!(c.inflight_count, 0);
        assert_eq!(c.pending_count(), 2);
        c.set_mode(Mode::Off, at + Duration::from_millis(200));
        assert!(matches!(
            c.poll(at + Duration::from_millis(200)),
            Some(Action::Reject(_, Rejection::ModeChange, _))
        ));
        assert!(c.memory.guard.paused);
    }

    #[test]
    fn test_guarantee_grants_charge_once_and_report_shortfall() {
        let now = Instant::now();
        let mut c = dynamic_controller(now);
        c.state = State::Regulated;
        c.rate = Some(150.0);
        c.allocate_io(now);
        c.enqueue(request(3, 10, now), 3, now).unwrap();
        c.enqueue(request(1, 10, now), 1, now).unwrap();
        let at = now + Duration::from_millis(200);
        let (_, offender) = run(&mut c, at);
        let (_, victim) = run(&mut c, at);
        assert_eq!(victim.io_charge().unwrap().guarantee, 10.0);
        assert_eq!(offender.io_charge().unwrap().guarantee, 10.0);
        assert!(!victim.charged && !offender.charged);
        c.complete(victim, true, at);
        c.complete(offender, true, at);
        assert_eq!(c.io_budget.as_ref().unwrap().shortfall, 250.0);
        assert_eq!(c.io_budget.as_ref().unwrap().effective_rate, 0.0);
        assert_eq!(
            c.enqueue(request(3, 801, now), 4, at),
            Err((4, Rejection::Cost))
        );
    }

    #[test]
    fn test_wal_latency_requires_activity_and_has_a_hold_band() {
        let peak = Duration::from_millis(50);
        for ratio in [
            None,
            Some(f64::NAN),
            Some(f64::INFINITY),
            Some(-0.1),
            Some(1.1),
        ] {
            assert_eq!(wal_health(peak, ratio), Health::Unknown);
        }
        assert_eq!(wal_health(peak, Some(0.0)), Health::Healthy);
        assert_eq!(wal_health(peak, Some(0.5)), Health::Healthy);
        assert_eq!(wal_health(peak, Some(0.6)), Health::Hold);
        assert_eq!(wal_health(peak, Some(0.8)), Health::Pressured);
        assert_eq!(wal_health(peak, Some(1.0)), Health::Pressured);
        assert_eq!(
            wal_health(Duration::from_millis(19), Some(1.0)),
            Health::Healthy
        );
        assert_eq!(
            wal_health(Duration::from_millis(20), Some(0.8)),
            Health::Pressured
        );
    }

    #[test]
    fn test_wal_hold_neither_cuts_nor_recovers_and_lsm_still_votes() {
        let now = Instant::now();
        let mut c = controller(now);
        c.state = State::Regulated;
        c.rate = Some(1000.0);
        c.enqueue(request(1, 100, now), 1, now).unwrap();
        for i in 1..=50 {
            let at = now + SAMPLE_INTERVAL * i;
            let mut p = pressure(at, i as u64, Health::Healthy);
            p.wal.health = Health::Hold;
            c.token_bound = true;
            c.update_pressure(p, at);
        }
        assert_eq!(c.rate, Some(1000.0));
        assert_eq!(c.healthy_since, None);
        let at = now + Duration::from_secs(6);
        let mut p = pressure(at, 51, Health::Pressured);
        p.wal.health = Health::Hold;
        c.update_pressure(p, at);
        assert_eq!(c.rate, Some(800.0));
        assert_eq!(c.reason, "lsm");
    }

    #[test]
    fn test_wal_hold_cancels_unspent_fast_pressure_evidence() {
        let now = Instant::now();
        let mut c = controller(now);
        c.state = State::Regulated;
        c.rate = Some(1000.0);
        for i in 0..=3 {
            let at = now + SAMPLE_INTERVAL * i;
            let mut p = pressure(at, i as u64 + 1, Health::Healthy);
            p.wal.health = Health::Pressured;
            c.update_pressure(p, at);
        }
        assert!(c.decrease_pending[0]);
        // The backlog drops before the 500 ms adjustment opportunity. Do not
        // spend the preceding pressure samples once fresh evidence says Hold.
        let at = now + ADJUST_INTERVAL;
        let mut p = pressure(at, 5, Health::Healthy);
        p.wal.health = Health::Hold;
        c.update_pressure(p, at);
        assert_eq!(c.rate, Some(1000.0));
        assert!(!c.decrease_pending[0]);
    }

    #[test]
    fn test_wal_fixed_service_floor_does_not_collapse_rate() {
        let now = Instant::now();
        let mut c = controller(now);
        c.state = State::Regulated;
        c.rate = Some(100_000.0);
        // Simplified feedback plant: 1,000 cost per request, 50 ms occupied per
        // request. Offered demand stays token-bound. This is a control-law
        // regression, not a disk model or a substitute for cluster validation.
        for i in 1..=600 {
            let at = now + SAMPLE_INTERVAL * i;
            let busy = (c.rate.unwrap() / 1000.0 * 0.05).min(1.0);
            let mut p = pressure(at, i as u64, Health::Healthy);
            p.wal.health = wal_health(Duration::from_millis(50), Some(busy));
            c.token_bound = true;
            c.update_pressure(p, at);
        }
        assert_eq!(c.state, State::Regulated);
        assert!((10_000.0..16_000.0).contains(&c.rate.unwrap()));
    }

    #[test]
    fn test_wal_drain_allows_gradual_recovery_without_token_windfall() {
        let now = Instant::now();
        let mut c = controller(now);
        c.state = State::Regulated;
        c.rate = Some(1000.0);
        c.tokens = -10_000.0;
        c.enqueue(request(1, 100, now), 1, now).unwrap();
        for i in 0..=20 {
            let at = now + SAMPLE_INTERVAL * i;
            let mut p = pressure(at, i as u64 + 1, Health::Healthy);
            // Fresh completed peaks persist, but half the window has no WAL.
            p.wal.health = wal_health(Duration::from_millis(50), Some(0.5));
            c.token_bound = true;
            c.update_pressure(p, at);
        }
        assert_eq!(c.rate, Some(1050.0));
        assert_eq!(c.tokens, -8000.0); // Only old-rate time refill, no refund.
    }

    #[test]
    fn test_wal_continuous_stall_keeps_reducing_without_positive_floor() {
        let now = Instant::now();
        let mut c = controller(now);
        c.state = State::Regulated;
        c.rate = Some(1000.0);
        for i in 1..=100 {
            let at = now + SAMPLE_INTERVAL * i;
            let mut p = pressure(at, i as u64, Health::Healthy);
            p.wal.health = wal_health(SAMPLE_INTERVAL * i, Some(1.0));
            c.update_pressure(p, at);
        }
        assert!(c.rate.unwrap() < 20.0);
        assert_eq!(c.reason, "wal");
    }

    fn controller(now: Instant) -> Controller<u64> {
        let mut c = Controller::new(
            Limits {
                pending_bytes: 100_000,
                tenant_pending_bytes: 50_000,
                inflight_bytes: 50_000,
                inflight_count: 8,
            },
            now,
        );
        c.set_mode(Mode::Auto, now);
        c
    }

    #[test]
    fn test_tenant_ceiling_paces_grants_without_blocking_other_tenants() {
        let now = Instant::now();
        let mut c = controller(now);
        c.state = State::Open;
        c.set_tenant_ceilings(
            &[TenantCeilingPolicy {
                tenant: 3,
                cost_per_sec: 1000,
                burst: Duration::from_millis(100),
            }],
            now,
        );
        c.enqueue(request(3, 50, now), 1, now).unwrap();
        assert!(c.poll(now + Duration::from_millis(49)).is_none());
        let (_, first) = run(&mut c, now + Duration::from_millis(50));
        c.enqueue(request(3, 50, now), 2, now).unwrap();
        c.enqueue(request(1, 50, now), 3, now).unwrap();
        let (victim, permit) = run(&mut c, now + Duration::from_millis(60));
        assert_eq!(victim, 3);
        c.complete(permit, true, now + Duration::from_millis(60));
        assert!(c.poll(now + Duration::from_millis(99)).is_none());
        assert_eq!(
            c.next_wakeup(now + Duration::from_millis(99)),
            now + Duration::from_millis(100)
        );
        let (offender, second) = run(&mut c, now + Duration::from_millis(100));
        assert_eq!(offender, 2);
        c.complete(first, true, now + Duration::from_millis(100));
        c.complete(second, true, now + Duration::from_millis(100));
    }

    #[test]
    fn test_tenant_ceiling_debt_survives_mode_switch_and_unstarted_refund() {
        let now = Instant::now();
        let mut c = controller(now);
        c.state = State::Open;
        c.set_tenant_ceilings(
            &[TenantCeilingPolicy {
                tenant: 3,
                cost_per_sec: 1000,
                burst: Duration::from_millis(10),
            }],
            now,
        );
        c.enqueue(request(3, 100, now), 1, now).unwrap();
        assert!(c.poll(now + Duration::from_millis(9)).is_none());
        let (_, first) = run(&mut c, now + Duration::from_millis(10));
        assert_eq!(c.ceilings[&3].tokens, -90.0);
        c.set_mode(Mode::Off, now + Duration::from_millis(20));
        c.set_mode(Mode::Auto, now + Duration::from_millis(30));
        c.complete(first, true, now + Duration::from_millis(30));
        c.enqueue(request(3, 100, now), 2, now).unwrap();
        assert!(c.poll(now + Duration::from_millis(109)).is_none());
        let (_, second) = run(&mut c, now + Duration::from_millis(110));
        c.complete(second, false, now + Duration::from_millis(110));
        assert_eq!(c.ceilings[&3].tokens, 10.0);
        c.enqueue(request(3, 100, now), 3, now).unwrap();
        let (third, permit) = run(&mut c, now + Duration::from_millis(360));
        assert_eq!(third, 3);
        c.complete(permit, true, now + Duration::from_millis(360));
    }

    #[test]
    fn test_tenant_ceiling_bounds_actual_oversized_debt() {
        let now = Instant::now();
        let policy = TenantCeilingPolicy {
            tenant: 3,
            cost_per_sec: 1000,
            burst: Duration::from_millis(100),
        };
        let mut ceiling = TenantCeiling::new(policy, now);
        assert!(!ceiling.can_grant(300));
        ceiling.refill(now + Duration::from_millis(50));
        assert!(!ceiling.can_grant(300));
        ceiling.refill(now + Duration::from_millis(100));
        assert!(ceiling.can_grant(300));
        ceiling.tokens -= 300.0;
        assert_eq!(ceiling.tokens, -200.0);
        assert!(!ceiling.can_grant(300));
        assert_eq!(
            ceiling.time_until_grant(300),
            Some(Duration::from_millis(300))
        );
        assert_eq!(ceiling.time_until_grant(351), None);
    }

    fn request(tenant: u32, cost: u64, now: Instant) -> Request {
        Request {
            tenant,
            cost,
            memory: 10,
            deadline: now + Duration::from_secs(10),
        }
    }

    fn run(c: &mut Controller<u64>, now: Instant) -> (u64, Reservation) {
        match c.poll(now).expect("expected admission") {
            Action::Run(payload, permit) => (payload, permit),
            Action::Reject(_, reason, _) => panic!("unexpected rejection {:?}", reason),
        }
    }

    fn pressure(now: Instant, generation: u64, lsm: Health) -> Pressure {
        let sample = Sample {
            generation,
            at: now,
            health: Health::Healthy,
        };
        Pressure {
            store_lsm_ratio: Some(if lsm == Health::Pressured { 1.1 } else { 0.5 }),
            wal: sample,
            apply: sample,
            lsm: Sample {
                health: lsm,
                ..sample
            },
        }
    }

    #[test]
    fn test_bootstrap_probes_bound_concurrency_and_require_fresh_health() {
        let now = Instant::now();
        let mut c = controller(now);
        for i in 0..3 {
            c.enqueue(request(i, 100, now), i as u64, now).unwrap();
        }
        let (_, p) = run(&mut c, now);
        assert!(c.poll(now + PROBE_INTERVAL).is_none());
        c.complete(p, true, now + PROBE_INTERVAL);
        let (_, p) = run(&mut c, now + PROBE_INTERVAL);
        c.complete(p, true, now + PROBE_INTERVAL);
        assert!(c.poll(now + PROBE_INTERVAL).is_none());
        c.update_pressure(pressure(now, 1, Health::Unknown), now);
        assert_eq!(c.state, State::Bootstrap);
        for i in 1..=22 {
            let at = now + SAMPLE_INTERVAL * i;
            c.update_pressure(pressure(at, i as u64 + 1, Health::Healthy), at);
        }
        assert_eq!(c.state, State::Open);
        c.update_pressure(pressure(now, 100, Health::Healthy), now + LSM_MAX_AGE * 2);
        assert_eq!(c.state, State::Bootstrap);
    }

    #[test]
    fn test_equal_cost_service_and_idle_rejoin_without_credit() {
        let now = Instant::now();
        let mut c = controller(now);
        c.state = State::Open;
        for i in 0..20 {
            c.enqueue(request(1, 100, now), 1, now).unwrap();
            if i < 10 {
                c.enqueue(request(2, 200, now), 2, now).unwrap();
            }
        }
        let mut service = [0u64; 2];
        for _ in 0..24 {
            let (id, permit) = run(&mut c, now);
            service[id as usize - 1] += permit.cost;
            c.complete(permit, true, now);
            assert!(service[0].abs_diff(service[1]) <= 200);
        }
        let floor = c.floor;
        c.enqueue(request(3, 100, now), 3, now).unwrap();
        assert_eq!(c.tenants[&3].service, floor);
        let id = c.next_id;
        assert_eq!(c.cancel(id), Some(3));
        assert!(!c.tenants.contains_key(&3));
    }

    #[test]
    fn test_reserved_head_cannot_be_bypassed_and_large_debt_is_single() {
        let now = Instant::now();
        let mut c = controller(now);
        c.state = State::Regulated;
        c.rate = Some(1000.0);
        c.enqueue(request(1, 80, now), 1, now).unwrap();
        assert!(c.poll(now).is_none());
        assert_eq!(c.reserved_head_status(now), Some((1, 80, Duration::ZERO)));
        c.enqueue(request(2, 10, now), 2, now).unwrap();
        assert!(c.poll(now + Duration::from_millis(20)).is_none());
        assert_eq!(
            c.reserved_head_status(now + Duration::from_millis(20)),
            Some((1, 80, Duration::from_millis(20)))
        );
        let at = now + BURST;
        let (id, p) = run(&mut c, at);
        assert_eq!(id, 1);
        assert_eq!(c.reserved_head_status(at), None);
        c.complete(p, true, at);
        let (_, p) = run(&mut c, at);
        c.complete(p, true, at);
        c.enqueue(request(1, 250, now), 3, now).unwrap();
        c.enqueue(request(2, 250, now), 4, now).unwrap();
        let at = at + BURST;
        let (_, p) = run(&mut c, at);
        assert_eq!(c.tokens, -150.0);
        c.complete(p, true, at);
        assert_eq!(c.tokens, -150.0); // completion never refunds executed work
        assert!(c.poll(at).is_none());
        assert!(c.poll(at + BURST).is_none());
        let (_, p) = run(&mut c, at + MAX_LARGE_REQUEST_DEBT);
        c.complete(p, true, at + MAX_LARGE_REQUEST_DEBT);
    }

    #[test]
    fn test_ineligible_large_head_does_not_block_other_tenants() {
        let now = Instant::now();
        let mut c = controller(now);
        c.state = State::Regulated;
        c.rate = Some(1000.0);
        c.tokens = 100.0;
        c.enqueue(request(1, 10000, now), 1, now).unwrap();
        c.enqueue(request(2, 10, now), 2, now).unwrap();
        let (id, p) = run(&mut c, now);
        assert_eq!(id, 2);
        c.complete(p, true, now);
        assert!(c.poll(now).is_none());
        assert!(matches!(
            c.poll(now + Duration::from_secs(10)),
            Some(Action::Reject(1, Rejection::Deadline, _))
        ));
        assert_eq!(c.pending_bytes, 0);
        assert_eq!(c.active_tenants(), 0);
    }

    #[test]
    fn test_pending_and_inflight_memory_are_distinct_and_bounded() {
        let now = Instant::now();
        let mut c = controller(now);
        c.limits.tenant_pending_bytes = 2000;
        c.limits.pending_bytes = 2500;
        c.limits.inflight_count = 1;
        c.state = State::Open;
        c.enqueue(request(1, 100, now), 1, now).unwrap();
        assert_eq!(
            c.enqueue(request(1, 100, now), 2, now),
            Err((2, Rejection::Memory))
        );
        c.enqueue(request(2, 100, now), 2, now).unwrap();
        assert_eq!(
            c.enqueue(request(3, 100, now), 3, now),
            Err((3, Rejection::Memory))
        );
        let (_, permit) = run(&mut c, now);
        assert_eq!(c.pending_bytes, 1034);
        assert_eq!(c.inflight_bytes, 1034);
        assert!(c.poll(now).is_none());
        c.complete(permit, false, now);
        let (_, permit) = run(&mut c, now);
        c.complete(permit, true, now);
        assert_eq!(
            (c.pending_bytes, c.inflight_bytes, c.active_tenants()),
            (0, 0, 0)
        );
    }

    #[test]
    fn test_budget_uses_admitted_cost_and_each_lsm_epoch_once() {
        let now = Instant::now();
        let mut c = controller(now);
        c.observe(100, now);
        c.enqueue(request(1, 1_000_000, now), 1, now).unwrap();
        c.update_pressure(pressure(now, 1, Health::Pressured), now);
        let at = now + ADJUST_INTERVAL;
        // A new sample arriving before the adjustment interval is not lost.
        c.update_pressure(pressure(now, 1, Health::Pressured), at);
        assert_eq!(c.rate, Some(160.0));
        let old_lsm = pressure(now, 1, Health::Pressured).lsm;
        for i in 1..=10 {
            let at = at + SAMPLE_INTERVAL * i;
            let mut p = pressure(at, i as u64 + 1, Health::Healthy);
            p.lsm = old_lsm;
            c.update_pressure(p, at);
        }
        assert_eq!(c.rate, Some(160.0));
        let at = at + Duration::from_secs(2);
        c.update_pressure(pressure(at, 20, Health::Pressured), at);
        assert_eq!(c.rate, Some(128.0));
    }

    #[test]
    fn test_rate_has_no_positive_floor_and_recovery_needs_demand_and_all_domains() {
        let now = Instant::now();
        let mut c = controller(now);
        c.state = State::Regulated;
        c.rate = Some(1.0);
        for i in 1..=10 {
            let at = now + ADJUST_INTERVAL * i;
            c.update_pressure(pressure(at, i as u64, Health::Pressured), at);
        }
        let rate = c.rate.unwrap();
        assert!(rate > 0.0 && rate < 0.2);
        // Keep pending demand so a demand-free transition to Open cannot occur.
        let at = now + Duration::from_secs(5);
        c.enqueue(request(1, 100, at), 1, at).unwrap();
        for i in 1..=21 {
            let at = at + SAMPLE_INTERVAL * i;
            c.update_pressure(pressure(at, 20 + i as u64, Health::Healthy), at);
        }
        assert_eq!(c.rate, Some(rate));
        c.token_bound = true;
        let at = at + Duration::from_secs(3);
        c.update_pressure(pressure(at, 50, Health::Healthy), at);
        assert_eq!(c.rate, Some(rate * (1.0 + INCREASE)));
    }

    #[test]
    fn test_mode_change_drains_queue_and_late_refund_cannot_seed_new_budget() {
        let now = Instant::now();
        let mut c = controller(now);
        c.state = State::Regulated;
        c.rate = Some(1000.0);
        c.tokens = 100.0;
        c.enqueue(request(1, 200, now), 1, now).unwrap();
        let (_, p) = run(&mut c, now);
        c.enqueue(request(2, 100, now), 2, now).unwrap();
        c.set_mode(Mode::Off, now);
        assert_eq!(c.tokens, -100.0);
        assert!(matches!(
            c.poll(now),
            Some(Action::Reject(2, Rejection::ModeChange, _))
        ));
        c.set_mode(Mode::Auto, now);
        c.complete(p, false, now);
        assert_eq!(c.tokens, 0.0);
        assert_eq!(c.active_tenants(), 0);
        c.enqueue(request(1, 100, now), 3, now).unwrap();
        c.close();
        assert!(matches!(
            c.poll(now),
            Some(Action::Reject(3, Rejection::Closed, _))
        ));
        assert_eq!(c.pending_count(), 0);
    }

    #[test]
    fn test_zero_size_still_costs_and_overflow_is_rejected() {
        let model = CostModel::default();
        assert_eq!(model.cost(0, 0), Some(26_773));
        assert_eq!(model.cost(10, 2), Some(10 + 2 * 588 + 26_773));
        assert_eq!(model.cost(usize::MAX, usize::MAX), None);
        assert_eq!(model.cost((1 << 53) - 26_773, 0), Some(1 << 53));
        assert_eq!(model.cost((1 << 53) - 26_772, 0), None);
    }

    #[test]
    fn test_cost_update_requires_drained_unenforced_controller() {
        let now = Instant::now();
        let mut c = controller(now);
        let old = c.cost_model;
        let model = CostModel {
            key_cost: 64,
            request_cost: 256,
        };
        // Even an empty Auto controller must first be switched out of Auto.
        assert!(c.set_cost_model(model, now).is_err());
        c.set_cost_model(old, now).unwrap();
        c.enqueue(request(1, 100, now), 1, now).unwrap();
        let Some(Action::Run(_, reservation)) = c.poll(now) else {
            panic!("probe")
        };
        c.enqueue(request(1, 100, now), 2, now).unwrap();
        c.set_mode(Mode::DryRun, now);
        assert!(c.set_cost_model(model, now).is_err());
        assert!(matches!(
            c.poll(now),
            Some(Action::Reject(2, Rejection::ModeChange, _))
        ));
        assert!(c.set_cost_model(model, now).is_err());
        assert_eq!(c.cost_model, old);
        c.complete(reservation, false, now);
        c.set_cost_model(model, now).unwrap();
        assert_eq!(c.cost_model, model);
        assert_eq!(c.pending_count(), 0);
        assert_eq!(c.inflight_count, 0);
        assert_eq!(c.active_tenants(), 0);
    }

    #[test]
    fn test_cost_update_settles_debt_then_discards_old_budget_and_history() {
        let now = Instant::now();
        let mut c = controller(now);
        c.set_mode(Mode::DryRun, now);
        c.rate = Some(1000.0);
        c.tokens = -100.0;
        c.recent_rate = Some(900.0);
        c.observe(200, now);
        c.floor = 500;
        c.memory_pressure = true;
        let model = CostModel {
            key_cost: 64,
            request_cost: 256,
        };
        assert!(c.set_cost_model(model, now).is_err());
        assert_eq!(c.tokens, -100.0);
        assert_eq!(c.observed_cost, 200.0);
        let later = now + Duration::from_secs(1);
        c.set_cost_model(model, later).unwrap();
        assert_eq!(c.mode, Mode::DryRun);
        assert_eq!(c.state, State::Bootstrap);
        assert_eq!(c.rate, None);
        assert_eq!(c.recent_rate(), None);
        assert_eq!(c.tokens, 0.0);
        assert_eq!(c.observed_cost, 0.0);
        assert_eq!(c.observation_start, later);
        assert_eq!(c.floor, 0);
        assert!(c.memory_pressure);
        c.observe(model.cost(100, 2).unwrap(), later);
        let observed = c.observed_cost;
        c.set_cost_model(model, later).unwrap();
        assert_eq!(c.observed_cost, observed); // No-op does not reset a window.
        c.close();
        c.set_cost_model(CostModel::default(), later).unwrap();
        assert!(c.closed);
    }

    #[test]
    fn test_invalid_cost_model_does_not_change_controller() {
        let now = Instant::now();
        let mut c = controller(now);
        c.set_mode(Mode::Off, now);
        for (key_cost, request_cost) in [(0, 1), (1, 0), (u64::MAX, 1), (1, 1 << 53)] {
            assert!(
                c.set_cost_model(
                    CostModel {
                        key_cost,
                        request_cost
                    },
                    now
                )
                .is_err()
            );
            assert_eq!(c.cost_model, CostModel::default());
        }
    }

    #[test]
    fn test_budget_starvation_is_not_idle_and_large_demand_can_recover() {
        let now = Instant::now();
        let mut c = controller(now);
        c.state = State::Regulated;
        c.rate = Some(1000.0);
        let mut r = request(1, 10000, now);
        r.deadline = now + Duration::from_secs(60);
        c.enqueue(r, 1, now).unwrap();
        let at = now + IDLE_TIMEOUT;
        assert!(c.poll(at).is_none());
        assert_eq!(c.state, State::Regulated);
        assert!(c.token_bound);
        for i in 0..=20 {
            let at = at + SAMPLE_INTERVAL * i;
            assert!(c.poll(at).is_none());
            c.update_pressure(pressure(at, i as u64 + 1, Health::Healthy), at);
        }
        assert_eq!(c.rate, Some(1050.0));
        assert_eq!(c.inflight_count, 0);
    }

    #[test]
    fn test_only_pending_head_holds_tenant_private_memory_reserve() {
        let now = Instant::now();
        let mut c = dynamic_controller(now);
        let memory = request(3, 10, now).memory + ENTRY_OVERHEAD;

        c.enqueue(request(3, 10, now), 1, now).unwrap();
        let first = c.next_id;
        c.enqueue(request(3, 10, now), 2, now).unwrap();
        let second = c.next_id;
        c.enqueue(request(3, 50, now), 3, now).unwrap();
        assert_eq!(c.tenants[&3].protected_pending_bytes, memory);
        assert!(c.requests[&first].protected);
        assert!(!c.requests[&second].protected);

        assert_eq!(c.cancel(first), Some(1));
        assert_eq!(c.tenants[&3].protected_pending_bytes, memory);
        assert!(c.requests[&second].protected);

        assert_eq!(c.cancel(second), Some(2));
        assert_eq!(c.tenants[&3].protected_pending_bytes, 0);
    }

    #[test]
    fn test_tenant_diagnostics_distinguish_resource_gates_from_available_credit() {
        let now = Instant::now();
        let mut c = dynamic_controller(now);
        c.limits.inflight_count = 1;
        c.enqueue(request(3, 10, now), 1, now).unwrap();
        let at = now + Duration::from_millis(100);
        let (_, permit) = run(&mut c, at);
        c.enqueue(request(3, 10, now), 2, at).unwrap();
        let block = |c: &Controller<u64>| c.tenant_resources()[0].block;

        // Private credit is available, but the previous command still owns
        // the only inflight permit. It must not be reported as token waiting.
        assert_eq!(block(&c), TenantBlock::InflightCount);
        c.limits.inflight_count = 2;
        c.limits.inflight_bytes = 0;
        assert_eq!(block(&c), TenantBlock::InflightBytes);
        c.memory.guard.paused = true;
        assert_eq!(block(&c), TenantBlock::StoreMemory);
        c.memory_pressure = true;
        assert_eq!(block(&c), TenantBlock::ProcessMemory);

        c.memory_pressure = false;
        c.memory.guard.paused = false;
        c.limits.inflight_bytes = 50_000;
        c.complete(permit, true, at);
        assert_eq!(block(&c), TenantBlock::Ready);
    }

    #[test]
    fn test_resource_window_keeps_peaks_after_work_finishes_between_ticks() {
        let now = Instant::now();
        let mut c = controller(now);
        c.state = State::Open;
        c.limits.inflight_count = 2048;
        c.set_detailed_diagnostics(true, now);
        for id in 0..4 {
            c.enqueue(request(3, 10, now), id, now).unwrap();
        }
        let permits: Vec<_> = (0..4).map(|_| run(&mut c, now).1).collect();
        for permit in permits {
            c.complete(permit, true, now);
        }
        assert_eq!((c.pending_count(), c.inflight_count), (0, 0));
        let at = now + SAMPLE_INTERVAL;
        let peak = c.take_resource_window(at).unwrap();
        assert_eq!(peak.inflight_count, 4);
        assert_eq!(peak.pending_count, 4);
        assert!(peak.inflight_bytes > 0 && peak.pending_bytes > 0);
        let next = c.take_resource_window(at + SAMPLE_INTERVAL).unwrap();
        assert_eq!((next.inflight_count, next.pending_count), (0, 0));
        c.set_detailed_diagnostics(false, at + SAMPLE_INTERVAL);
        assert!(c.take_resource_window(at + SAMPLE_INTERVAL * 2).is_none());
    }

    #[test]
    fn test_request_trace_keeps_full_credit_count_gate_across_diagnostic_toggle() {
        let now = Instant::now();
        let mut c = dynamic_controller(now);
        c.limits.inflight_count = 1;
        c.set_trace_keyspaces(&[3]);
        c.set_detailed_diagnostics(true, now);
        c.enqueue(request(3, 10, now), 1, now).unwrap();
        let at = now + SAMPLE_INTERVAL;
        let (_, first) = run(&mut c, at);
        c.enqueue(request(3, 10, now), 2, at).unwrap();
        assert!(c.poll(at + SAMPLE_INTERVAL).is_none());
        c.set_detailed_diagnostics(false, at + SAMPLE_INTERVAL);
        c.complete(first, true, at + SAMPLE_INTERVAL);
        let (_, second) = run(&mut c, at + SAMPLE_INTERVAL);
        let trace = second.trace.as_ref().unwrap();
        assert_eq!(trace.first_block, Some(QueueState::InflightCount));
        assert!(trace.saw(QueueState::InflightCount));
        assert!(trace.saw(QueueState::ReadyGuarantee));
        assert_eq!(trace.inflight_peak, 1);
        assert!(trace.latest.guarantee_tokens >= 10.0);
        assert_eq!(c.traced_pending_count, 0);
        c.complete(second, true, at + SAMPLE_INTERVAL);
        c.enqueue(request(3, 10, now), 3, at + SAMPLE_INTERVAL)
            .unwrap();
        let (_, unmeasured) = run(&mut c, at + SAMPLE_INTERVAL);
        assert!(unmeasured.trace.is_none());
    }

    #[test]
    fn test_larger_count_limit_does_not_bypass_inflight_byte_guard() {
        let now = Instant::now();
        let mut c = controller(now);
        c.state = State::Open;
        c.limits.inflight_count = 2048;
        c.limits.inflight_bytes = 2 * (10 + ENTRY_OVERHEAD);
        for id in 0..3 {
            c.enqueue(request(3, 10, now), id, now).unwrap();
        }
        let (_, first) = run(&mut c, now);
        let (_, second) = run(&mut c, now);
        assert!(c.poll(now).is_none());
        assert_eq!(c.inflight_count, 2);
        assert_eq!(c.inflight_bytes, c.limits.inflight_bytes);
        c.complete(first, true, now);
        let (_, third) = run(&mut c, now);
        c.complete(second, true, now);
        c.complete(third, true, now);
        assert_eq!(c.inflight_bytes, 0);
    }

    #[test]
    fn test_tracing_respects_allowlist_and_keeps_fifo_separate_from_credit() {
        let now = Instant::now();
        let mut c = controller(now);
        c.state = State::Open;
        c.set_trace_keyspaces(&[3]);
        c.set_detailed_diagnostics(true, now);
        c.enqueue(request(2, 10, now), 1, now).unwrap();
        c.enqueue(request(3, 10, now), 2, now).unwrap();
        c.enqueue(request(3, 10, now), 3, now).unwrap();
        assert_eq!(c.traced_pending_count, 2);
        let mut traces = Vec::new();
        for _ in 0..3 {
            let (id, permit) = run(&mut c, now);
            if id == 1 {
                assert!(permit.trace.is_none());
            }
            if let Some(trace) = &permit.trace {
                traces.push((id, trace.first_block));
            }
            c.complete(permit, true, now);
        }
        assert_eq!(traces, vec![(2, None), (3, Some(QueueState::TenantFifo))]);
        assert_eq!(c.traced_pending_count, 0);
    }

    #[test]
    fn test_small_offender_commands_leave_a_private_inflight_slot() {
        let now = Instant::now();
        let mut c = dynamic_controller(now);
        let command_memory = request(3, 10, now).memory + ENTRY_OVERHEAD;
        c.limits.inflight_count = 8;
        c.limits.inflight_bytes = 8 * command_memory;

        c.enqueue(request(1, 50, now), 1, now).unwrap();
        let first = now + Duration::from_millis(100);
        let (_, victim_large) = run(&mut c, first);
        let second = now + Duration::from_millis(200);
        c.enqueue(request(3, 10, now), 10, second).unwrap();
        let at = now + Duration::from_millis(300);
        let mut offender_permits = Vec::new();
        for payload in 10..16 {
            if payload != 10 {
                c.enqueue(request(3, 10, now), payload, at).unwrap();
            }
            let (admitted, permit) = run(&mut c, at);
            assert_eq!(admitted, payload);
            offender_permits.push(permit);
        }
        assert_eq!(c.tenants[&3].protected_inflight_count, 1);
        assert_eq!(c.inflight_count, 7);

        c.enqueue(request(3, 10, now), 16, at).unwrap();
        let offender_head = c.requests[&c.next_id].request;
        assert!(!c.fits(offender_head));
        c.enqueue(request(1, 10, now), 2, at).unwrap();
        let victim_head = c.requests[&c.next_id].request;
        assert!(c.fits(victim_head));
        let (admitted, victim_small) = run(&mut c, at);
        assert_eq!(admitted, 2);
        assert_eq!(c.inflight_count, 8);

        c.complete(victim_small, true, at);
        for permit in offender_permits {
            c.complete(permit, true, at);
        }
        c.complete(victim_large, true, at);
    }

    #[test]
    fn test_two_slot_pool_keeps_one_position_for_the_other_active_tenant() {
        let now = Instant::now();
        let mut c = dynamic_controller(now);
        let command_memory = request(3, 10, now).memory + ENTRY_OVERHEAD;
        c.limits.inflight_count = 2;
        c.limits.inflight_bytes = 2 * command_memory;

        c.enqueue(request(1, 50, now), 1, now).unwrap();
        let victim_large = c.next_id;
        c.enqueue(request(3, 10, now), 3, now).unwrap();
        let at = now + Duration::from_millis(100);
        let (_, offender) = run(&mut c, at);
        c.enqueue(request(1, 10, now), 2, at).unwrap();
        let victim_small = c.next_id;
        assert_eq!(c.cancel(victim_large), Some(1));

        c.enqueue(request(3, 10, now), 4, at).unwrap();
        let offender_head = c.requests[&c.next_id].request;
        assert!(!c.fits(offender_head));
        assert!(c.fits(c.requests[&victim_small].request));
        let (admitted, victim) = run(&mut c, at);
        assert_eq!(admitted, 2);
        assert_eq!(c.inflight_count, 2);
        c.complete(victim, true, at);
        c.complete(offender, true, at);
    }
}
