// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Store-local cost ledgers and Raft IO feedback. A single Store rate is
//! partitioned into equal private guarantees and an elastic remainder.

use std::{
    collections::BTreeMap,
    time::{Duration, Instant},
};

use kvengine::write_pressure::RaftIoSample;

use super::{
    controller::Health,
    queue_diagnostics::{QueueSnapshot, QueueState},
};

const WINDOW: Duration = Duration::from_secs(1);
// A short background-IO burst can straddle two decision windows. Require a
// third confirmed window for a rate cut; live stalls retain their fast gate.
const PRESSURE_WINDOWS: usize = 3;
const FRESHNESS: Duration = Duration::from_millis(500);
const COOLDOWN: Duration = Duration::from_secs(2);
const HEALTHY: Duration = Duration::from_secs(5);
const MIN_QUEUE_GROWTH_BYTES: f64 = 1024.0;
const QUEUE_GROWTH_MARGIN: f64 = 0.1;
const IDLE_GRACE: Duration = Duration::from_secs(1);
const PROBE_INTERVAL: Duration = Duration::from_millis(250);
const PROBE_BACKLOG_RATIO: f64 = 0.25;
// A queue smaller than one ordinary physical batch can fluctuate between
// snapshots without representing a growing IO backlog. Latency and live age
// must still satisfy the stricter recovery thresholds before an upward probe.
const PROBE_QUEUE_MEAN_BYTES: f64 = 64.0 * 1024.0;
const PROBE_QUEUE_LIVE_BYTES: usize = 256 * 1024;

fn queue_growing(current: f64, previous: f64) -> bool {
    current > previous + previous.mul_add(QUEUE_GROWTH_MARGIN, MIN_QUEUE_GROWTH_BYTES)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ReopenBlock {
    Stale,
    OldWork,
    LiveAge,
    Queue,
    Latency,
    NoProgress,
    Confirming,
}

const REOPEN_BLOCKS: [(ReopenBlock, &str, &str); 7] = [
    (
        ReopenBlock::Stale,
        "stall_recovery_blocked_stale",
        "stall_recovery_reset_stale",
    ),
    (
        ReopenBlock::OldWork,
        "stall_recovery_blocked_old_work",
        "stall_recovery_reset_old_work",
    ),
    (
        ReopenBlock::LiveAge,
        "stall_recovery_blocked_live_age",
        "stall_recovery_reset_live_age",
    ),
    (
        ReopenBlock::Queue,
        "stall_recovery_blocked_queue",
        "stall_recovery_reset_queue",
    ),
    (
        ReopenBlock::Latency,
        "stall_recovery_blocked_latency",
        "stall_recovery_reset_latency",
    ),
    (
        ReopenBlock::NoProgress,
        "stall_recovery_blocked_no_progress",
        "stall_recovery_reset_no_progress",
    ),
    (
        ReopenBlock::Confirming,
        "stall_recovery_blocked_confirming",
        "stall_recovery_reset_confirming",
    ),
];

/// Reopening the existing rate partition is independent of earning a higher R.
/// All evidence here comes from work completing while elastic is closed.
#[derive(Debug, Default)]
struct StallRecovery {
    entered_at: Option<Instant>,
    watermark: u64,
    healthy_since: Option<Instant>,
    completed_at_start: u64,
    queued_bytes_sum: usize,
    samples: usize,
    blocked: Option<ReopenBlock>,
    confirmed: bool,
    resets: [u64; 7],
    entries: u64,
    exits: u64,
    closed_seconds: f64,
}

impl StallRecovery {
    fn reset(&mut self, reason: ReopenBlock) {
        if self.healthy_since.take().is_some() {
            self.resets[reason as usize] += 1;
        }
        self.queued_bytes_sum = 0;
        self.samples = 0;
        self.confirmed = false;
        self.blocked = Some(reason);
    }
}

/// Only a probe owned by this recovery attempt may reopen elastic. An older
/// probe retains its ordinary debt/outstanding accounting after ownership is
/// revoked by a new stall or mode change.
#[derive(Clone, Copy, Debug, Default)]
enum RestartProbe {
    #[default]
    None,
    Outstanding {
        submitted_before: u64,
    },
    Completed {
        generation: u64,
        at: Instant,
        submitted_before: u64,
        watermark: Option<u64>,
    },
}

#[derive(Clone, Debug)]
pub struct Config {
    pub initial_rate: f64,
    pub guarantee_rate: f64,
    /// Maximum command cost eligible for a tenant's private guarantee.
    pub guard_cost: f64,
    /// Maximum idle credit retained in each tenant's private guarantee.
    pub guarantee_burst: Duration,
    /// Maximum idle credit retained in the shared elastic partition.
    pub elastic_burst: Duration,
    pub debt: Duration,
    pub max_command_cost: u64,
    pub persist_pressure: Duration,
    pub persist_recovery: Duration,
    pub queue_pressure: Duration,
    pub queue_recovery: Duration,
    pub stall: Duration,
    /// Process RSS/quota watermark; the guard also requires stalled reclaim.
    pub process_memory_emergency_ratio: f64,
}

#[derive(Clone, Copy, Debug, Default)]
pub struct Charge {
    pub guarantee: f64,
    pub elastic: f64,
    pub probe: f64,
}

/// An IO-domain proposal. The caller arbitrates this with LSM and apply
/// feedback before changing the single Store admission rate.
#[derive(Clone, Copy, Debug)]
pub struct IoDecision {
    pub cut: bool,
    pub recover: bool,
    pub stalled: bool,
    pub old_work_retired: bool,
    pub health: Health,
    pub binding: bool,
    /// Fresh IO is safe for a bounded probe despite only tiny queue
    /// oscillation. Cuts and safety-domain recovery keep stricter queue-growth
    /// checks; IO-only cuts may recover through this probe.
    pub probe_safe: bool,
    /// Store credit is limiting offered demand under the probe threshold.
    pub probe_binding: bool,
    /// A one-shot upward exploration proposal after sustained safe demand.
    pub probe_ready: bool,
    /// One-shot fast exploration proposal; the controller also requires low
    /// memory.
    pub exploration_ready: bool,
    /// Sustained runnable demand blocked by either private or elastic credit.
    /// Callers with independent memory protection may use this alternative
    /// demand gate; it does not relax IO health or old-work retirement.
    pub partition_binding: bool,
    /// A one-shot probe using partition demand and the unchanged IO health
    /// gate.
    pub partition_probe_ready: bool,
    /// A one-shot fast proposal whose partition demand shares the bounded
    /// low-water exploration history, rather than ordinary recovery history.
    pub partition_exploration_ready: bool,
    pub guarantee_overload: bool,
    pub safety_recoverable: bool,
    /// A fresh completed Raft queued-bytes window did not grow. A newer
    /// within-window sample can revoke this immediately on queue growth.
    pub queue_stable: bool,
}

impl Default for IoDecision {
    fn default() -> Self {
        Self {
            cut: false,
            recover: false,
            stalled: false,
            old_work_retired: false,
            health: Health::Unknown,
            binding: false,
            probe_safe: false,
            probe_binding: false,
            probe_ready: false,
            exploration_ready: false,
            partition_binding: false,
            partition_probe_ready: false,
            partition_exploration_ready: false,
            guarantee_overload: false,
            safety_recoverable: false,
            queue_stable: false,
        }
    }
}

#[derive(Clone, Copy, Debug, Default)]
struct Bucket {
    rate: f64,
    capacity: f64,
    tokens: f64,
}

impl Bucket {
    fn refill(&mut self, elapsed: f64) {
        self.tokens = (self.tokens + elapsed * self.rate).min(self.capacity);
    }

    fn set_rate(&mut self, rate: f64, burst: Duration, guard: f64) {
        self.rate = rate;
        self.capacity = (rate * burst.as_secs_f64()).max(guard);
        self.tokens = self.tokens.min(self.capacity);
    }

    fn required(&self, cost: f64, debt: Duration) -> Option<f64> {
        if cost <= self.capacity {
            return Some(cost);
        }
        if self.rate > 0.0 && cost - self.capacity <= self.rate * debt.as_secs_f64() {
            Some(self.capacity)
        } else {
            None
        }
    }

    fn wait(&self, cost: f64, debt: Duration) -> Option<Duration> {
        let needed = self.required(cost, debt)?;
        if self.tokens >= needed {
            return Some(Duration::ZERO);
        }
        (self.rate > 0.0).then(|| Duration::from_secs_f64((needed - self.tokens) / self.rate))
    }

    fn refund(&mut self, cost: f64, current_epoch: bool) {
        self.tokens = (self.tokens + cost).min(if current_epoch { self.capacity } else { 0.0 });
    }
}

#[derive(Debug)]
struct Tenant {
    active: bool,
    idle_since: Option<Instant>,
    guarantee: Bucket,
    elastic: Bucket,
    guarantee_service: u128,
    granted: [f64; 2],
    refunded: [f64; 2],
    protected_debt_grants: u64,
    protected_debt_cost: f64,
    last_refill: Instant,
}

impl Tenant {
    fn in_guarantee_partition(&self, now: Instant) -> bool {
        self.active
            || self
                .idle_since
                .is_some_and(|at| now.saturating_duration_since(at) < IDLE_GRACE)
    }

    fn refill(&mut self, now: Instant) {
        let elapsed = now
            .saturating_duration_since(self.last_refill)
            .as_secs_f64();
        self.guarantee.refill(elapsed);
        self.elastic.refill(elapsed);
        self.last_refill = now;
    }

    fn balance(&self, bucket: &Bucket, now: Instant) -> f64 {
        (bucket.tokens
            + now
                .saturating_duration_since(self.last_refill)
                .as_secs_f64()
                * bucket.rate)
            .min(bucket.capacity)
    }
}

/// Debug/metric snapshot for one active keyspace. Metric exporters must bound
/// label cardinality independently of this in-memory accounting.
pub struct TenantStatus {
    pub tenant: u32,
    pub nominal: f64,
    pub guaranteed: f64,
    /// Eligibility/debt cap for borrowing from the shared elastic pool, not
    /// a separately reserved tenant share of that pool.
    pub elastic: f64,
    pub guarantee_tokens: f64,
    pub guarantee_debt: f64,
    pub guarantee_debt_limit: f64,
    pub elastic_tokens: f64,
    pub burst: f64,
    pub grants: [f64; 2],
    pub refunds: [f64; 2],
    pub protected_debt_grants: u64,
    pub protected_debt_cost: f64,
}

pub struct Budget {
    pub config: Config,
    pub total_rate: f64,
    pub effective_rate: f64,
    pub reason: &'static str,
    pub changes: u64,
    pub shortfall: f64,
    pub relief_ineffective: u64,
    pub old_grants_drained: bool,
    /// The controller captures the admission grant watermark when the lane
    /// closes, separately from the last Store-rate action watermark.
    pub stall_grants_drained: bool,
    /// A runnable elastic head fits its policy but not the current Store
    /// partition.
    pub safety_command_blocked: bool,
    tenants: BTreeMap<u32, Tenant>,
    elastic: Bucket,
    normal_total: Bucket,
    probe_debt: f64,
    probe_outstanding: bool,
    last_probe: Option<Instant>,
    last_refill: Instant,
    last_window: Instant,
    last_generation: u64,
    last_submitted_through: u64,
    action_at: Instant,
    action_watermark: u64,
    high_windows: usize,
    healthy_since: Option<Instant>,
    probe_healthy_since: Option<Instant>,
    demand_windows: usize,
    probe_demand_windows: usize,
    partition_demand_windows: usize,
    backlog_since: Option<Instant>,
    backlog_time: Duration,
    private_backlog_since: Option<Instant>,
    private_backlog_time: Duration,
    window_private_backlog_ratio: f64,
    partition_backlog_since: Option<Instant>,
    partition_backlog_time: Duration,
    window_partition_backlog_ratio: f64,
    granted_elastic: f64,
    granted_guarantee: f64,
    granted_probe: f64,
    refunded_elastic: f64,
    refunded_guarantee: f64,
    refunded_probe: f64,
    protected_debt_grants: u64,
    protected_debt_cost: f64,
    guaranteed_rate: f64,
    active_count: usize,
    active_set_epoch: u64,
    idle_guarantee_expired_cost: f64,
    idle_guarantee_clipped_cost: f64,
    rate_time: f64,
    capacity_time: f64,
    window_rate: f64,
    window_utilization: f64,
    window_total_rate: f64,
    window_capacity_utilization: f64,
    window_backlog_ratio: f64,
    queued_bytes_sum: f64,
    queue_samples: usize,
    previous_queue_mean: f64,
    decision_persist: f64,
    decision_channel: f64,
    decision_pending: f64,
    decision_persist_pressure_signal: f64,
    decision_queue_pressure_signal: f64,
    decision_queue_mean: f64,
    decision_oldest_age: f64,
    decision_active_persist_age: f64,
    decision_health: Health,
    decision_persist_samples: u64,
    decision_generation: u64,
    previous_batch: Option<f64>,
    cut_persist: Option<f64>,
    cut_batch: Option<f64>,
    cut_grant_rate: Option<f64>,
    awaiting_relief: bool,
    stall_samples: usize,
    stalled: bool,
    memory_protected: bool,
    reopening: bool,
    restart_probe: RestartProbe,
    stall_recovery: StallRecovery,
    window_oldest_age_max: Duration,
    window_active_persist_age_max: Duration,
    window_queued_bytes_max: usize,
    decision_oldest_age_max: Duration,
    decision_active_persist_age_max: Duration,
    decision_queued_bytes_max: usize,
    idle_safe_since: Option<Instant>,
    idle_submitted_through: u64,
    last_live_sample_at: Option<Instant>,
    last_pressure_at: Option<Instant>,
    ineffective: bool,
    floor_action: bool,
    floor_evidence_generation: u64,
    exploration: super::probe::Exploration,
    last_decision: IoDecision,
    last_decision_at: Option<Instant>,
}

impl Budget {
    pub fn new(config: Config, now: Instant) -> Self {
        Self {
            total_rate: config.initial_rate,
            effective_rate: 0.0,
            config,
            reason: "seed",
            changes: 0,
            shortfall: 0.0,
            relief_ineffective: 0,
            old_grants_drained: true,
            stall_grants_drained: true,
            safety_command_blocked: false,
            tenants: BTreeMap::new(),
            elastic: Bucket::default(),
            normal_total: Bucket::default(),
            probe_debt: 0.0,
            probe_outstanding: false,
            last_probe: None,
            last_refill: now,
            last_window: now,
            last_generation: 0,
            last_submitted_through: 0,
            action_at: now,
            action_watermark: 0,
            high_windows: 0,
            healthy_since: None,
            probe_healthy_since: None,
            demand_windows: 0,
            probe_demand_windows: 0,
            partition_demand_windows: 0,
            backlog_since: None,
            backlog_time: Duration::ZERO,
            private_backlog_since: None,
            private_backlog_time: Duration::ZERO,
            window_private_backlog_ratio: 0.0,
            partition_backlog_since: None,
            partition_backlog_time: Duration::ZERO,
            window_partition_backlog_ratio: 0.0,
            granted_elastic: 0.0,
            granted_guarantee: 0.0,
            granted_probe: 0.0,
            refunded_elastic: 0.0,
            refunded_guarantee: 0.0,
            refunded_probe: 0.0,
            protected_debt_grants: 0,
            protected_debt_cost: 0.0,
            guaranteed_rate: 0.0,
            active_count: 0,
            active_set_epoch: 0,
            idle_guarantee_expired_cost: 0.0,
            idle_guarantee_clipped_cost: 0.0,
            rate_time: 0.0,
            capacity_time: 0.0,
            window_rate: 0.0,
            window_utilization: 0.0,
            window_total_rate: 0.0,
            window_capacity_utilization: 0.0,
            window_backlog_ratio: 0.0,
            queued_bytes_sum: 0.0,
            queue_samples: 0,
            previous_queue_mean: 0.0,
            decision_persist: f64::NAN,
            decision_channel: f64::NAN,
            decision_pending: f64::NAN,
            decision_persist_pressure_signal: f64::NAN,
            decision_queue_pressure_signal: f64::NAN,
            decision_queue_mean: 0.0,
            decision_oldest_age: f64::NAN,
            decision_active_persist_age: f64::NAN,
            decision_health: Health::Unknown,
            decision_persist_samples: 0,
            decision_generation: 0,
            previous_batch: None,
            cut_persist: None,
            cut_batch: None,
            cut_grant_rate: None,
            awaiting_relief: false,
            stall_samples: 0,
            stalled: false,
            memory_protected: false,
            reopening: false,
            restart_probe: RestartProbe::None,
            stall_recovery: StallRecovery::default(),
            window_oldest_age_max: Duration::ZERO,
            window_active_persist_age_max: Duration::ZERO,
            window_queued_bytes_max: 0,
            decision_oldest_age_max: Duration::ZERO,
            decision_active_persist_age_max: Duration::ZERO,
            decision_queued_bytes_max: 0,
            idle_safe_since: None,
            idle_submitted_through: 0,
            last_live_sample_at: None,
            last_pressure_at: None,
            ineffective: false,
            floor_action: false,
            floor_evidence_generation: 0,
            exploration: super::probe::Exploration::default(),
            last_decision: IoDecision::default(),
            last_decision_at: None,
        }
    }

    pub fn accepts_tenant(&self, id: u32) -> bool {
        self.tenants.contains_key(&id) || self.tenants.len() < 8192
    }

    pub fn has_debt(&self) -> bool {
        self.normal_total.tokens < 0.0
            || self.elastic.tokens < 0.0
            || self.probe_debt > 0.0
            || self
                .tenants
                .values()
                .any(|tenant| tenant.guarantee.tokens < 0.0 || tenant.elastic.tokens < 0.0)
    }

    /// Rate contraction drops shared burst credit without erasing earned
    /// private guarantees or forgiving any Store/tenant debt.
    pub fn reset_elastic_credit(&mut self, now: Instant) {
        self.refill(now);
        self.elastic.tokens = self.elastic.tokens.min(0.0);
        for tenant in self.tenants.values_mut() {
            tenant.elastic.tokens = tenant.elastic.tokens.min(0.0);
        }
        self.normal_total.tokens = self.normal_total.tokens.min(self.protected_credit());
    }

    pub fn reset_positive(&mut self, now: Instant) {
        self.pause(now);
        self.exploration.clear();
        self.normal_total.tokens = self.normal_total.tokens.min(0.0);
        self.elastic.tokens = self.elastic.tokens.min(0.0);
        for tenant in self.tenants.values_mut() {
            tenant.refill(now);
            tenant.guarantee.tokens = tenant.guarantee.tokens.min(0.0);
            tenant.elastic.tokens = tenant.elastic.tokens.min(0.0);
        }
        self.high_windows = 0;
        self.healthy_since = None;
        self.probe_healthy_since = None;
        self.demand_windows = 0;
        self.probe_demand_windows = 0;
        self.partition_demand_windows = 0;
        self.safety_command_blocked = false;
        self.last_window = now;
        self.granted_elastic = 0.0;
        self.granted_guarantee = 0.0;
        self.granted_probe = 0.0;
        self.refunded_elastic = 0.0;
        self.refunded_guarantee = 0.0;
        self.refunded_probe = 0.0;
        self.rate_time = 0.0;
        self.capacity_time = 0.0;
        self.backlog_time = Duration::ZERO;
        self.backlog_since = None;
        self.private_backlog_time = Duration::ZERO;
        self.private_backlog_since = None;
        self.partition_backlog_time = Duration::ZERO;
        self.partition_backlog_since = None;
        self.window_partition_backlog_ratio = 0.0;
        self.queued_bytes_sum = 0.0;
        self.queue_samples = 0;
        self.previous_queue_mean = 0.0;
        self.stall_recovery.reset(ReopenBlock::Stale);
        self.restart_probe = RestartProbe::None;
        self.window_oldest_age_max = Duration::ZERO;
        self.window_active_persist_age_max = Duration::ZERO;
        self.window_queued_bytes_max = 0;
        self.decision_oldest_age_max = Duration::ZERO;
        self.decision_active_persist_age_max = Duration::ZERO;
        self.decision_queued_bytes_max = 0;
    }

    /// Stop the rate clock while admission is not enforcing. Existing debt and
    /// outstanding probes survive mode changes without free repayment.
    pub fn pause(&mut self, now: Instant) {
        self.last_refill = now;
        if let Some(entered_at) = self.stall_recovery.entered_at.take() {
            self.stall_recovery.closed_seconds +=
                now.saturating_duration_since(entered_at).as_secs_f64();
        }
        for tenant in self.tenants.values_mut() {
            tenant.last_refill = now;
        }
    }

    pub fn refill(&mut self, now: Instant) {
        let elapsed = now
            .saturating_duration_since(self.last_refill)
            .as_secs_f64();
        if elapsed == 0.0 {
            return;
        }
        self.rate_time += elapsed * self.effective_rate;
        self.capacity_time += elapsed * self.total_rate;
        let before_total = self.normal_total.tokens;
        self.normal_total.refill(elapsed);
        let total_minted = self.normal_total.tokens - before_total;
        let before_elastic = self.elastic.tokens;
        self.elastic.refill(elapsed);
        let mut partition_minted = self.elastic.tokens - before_elastic;
        for tenant in self.tenants.values_mut() {
            let before_private = tenant.guarantee.tokens;
            tenant.refill(now);
            partition_minted += tenant.guarantee.tokens - before_private;
        }
        // The Store and partition buckets are two views of the same normal
        // budget. Count the larger minted amount once, then use only truly
        // uncommitted refill to repay the separate probe debt.
        let mut unused = (elapsed * self.total_rate - total_minted.max(partition_minted)).max(0.0);
        for tenant in self.tenants.values_mut() {
            let debt_only = !tenant.active
                && tenant
                    .idle_since
                    .is_some_and(|at| now.saturating_duration_since(at) >= IDLE_GRACE);
            if !debt_only || unused == 0.0 {
                continue;
            }
            for balance in [&mut tenant.guarantee.tokens, &mut tenant.elastic.tokens] {
                let repayment = unused.min((-*balance).max(0.0));
                *balance += repayment;
                unused -= repayment;
            }
        }
        self.probe_debt = (self.probe_debt - unused).max(0.0);
        self.last_refill = now;
    }

    /// Memory recovery restores private service before elastic. Discard only
    /// positive shared credit on entry; private credit and real debt survive.
    pub fn protect_memory(&mut self, protected: bool, now: Instant) {
        if protected && !self.memory_protected {
            self.refill(now);
            self.elastic.tokens = self.elastic.tokens.min(0.0);
            for tenant in self.tenants.values_mut() {
                tenant.elastic.tokens = tenant.elastic.tokens.min(0.0);
            }
        }
        self.memory_protected = protected;
    }

    /// Divide one finite Store rate into equal private shares and an elastic
    /// remainder. Inactive tenants retain a brief place in the partition; an
    /// inactive tenant with debt stays until its original source is repaid.
    pub fn allocate(&mut self, rate: f64, now: Instant) {
        self.refill(now);
        debug_assert!(rate.is_finite() && rate >= 0.0);
        self.total_rate = rate;
        for tenant in self.tenants.values_mut() {
            if !tenant.in_guarantee_partition(now) {
                self.idle_guarantee_expired_cost += tenant.guarantee.tokens.max(0.0);
                tenant.guarantee.tokens = tenant.guarantee.tokens.min(0.0);
            }
        }
        self.tenants.retain(|_, tenant| {
            tenant.in_guarantee_partition(now)
                || tenant.guarantee.tokens < 0.0
                || tenant.elastic.tokens < 0.0
        });
        self.active_count = self
            .tenants
            .values()
            .filter(|tenant| tenant.in_guarantee_partition(now))
            .count();
        let nominal = self.config.guarantee_rate * self.active_count as f64;
        self.guaranteed_rate = nominal.min(rate);
        self.shortfall = (nominal - self.guaranteed_rate).max(0.0);
        let private_rate = if self.active_count == 0 {
            0.0
        } else {
            self.guaranteed_rate / self.active_count as f64
        };
        let elastic_rate = (rate - self.guaranteed_rate).max(0.0);
        self.effective_rate = if self.stalled || self.reopening || self.memory_protected {
            0.0
        } else {
            elastic_rate
        };
        self.normal_total.rate = rate;
        self.normal_total.capacity = self.guaranteed_rate
            * self.config.guarantee_burst.as_secs_f64()
            + elastic_rate * self.config.elastic_burst.as_secs_f64();
        if rate > 0.0 {
            self.normal_total.capacity += self
                .config
                .guard_cost
                .min(self.config.max_command_cost as f64);
        }
        self.normal_total.tokens = self.normal_total.tokens.min(self.normal_total.capacity);
        self.elastic
            .set_rate(self.effective_rate, self.config.elastic_burst, 0.0);
        for tenant in self.tenants.values_mut() {
            let counted = tenant.in_guarantee_partition(now);
            let previous_credit = tenant.guarantee.tokens.max(0.0);
            tenant.guarantee.set_rate(
                if counted { private_rate } else { 0.0 },
                self.config.guarantee_burst,
                if counted && private_rate > 0.0 {
                    self.config.guard_cost
                } else {
                    0.0
                },
            );
            if !tenant.active {
                self.idle_guarantee_clipped_cost +=
                    (previous_credit - tenant.guarantee.tokens.max(0.0)).max(0.0);
            }
        }
        for tenant in self.tenants.values_mut() {
            tenant.elastic.set_rate(
                // A tenant may borrow all otherwise idle elastic capacity.
                // The Store bucket enforces the aggregate E; the scheduler
                // orders competing eligible tenants fairly.
                if tenant.active {
                    self.effective_rate
                } else {
                    0.0
                },
                if tenant.active {
                    self.config.elastic_burst
                } else {
                    Duration::ZERO
                },
                0.0,
            );
            if !tenant.active {
                tenant.elastic.tokens = tenant.elastic.tokens.min(0.0);
            }
        }
    }

    pub fn set_active(&mut self, id: u32, active: bool, now: Instant) {
        self.refill(now);
        // Reactivation can precede the next feedback tick. Expired private
        // credit must not be revived merely by setting active first.
        if let Some(tenant) = self.tenants.get_mut(&id) {
            if !tenant.in_guarantee_partition(now) {
                self.idle_guarantee_expired_cost += tenant.guarantee.tokens.max(0.0);
                tenant.guarantee.tokens = tenant.guarantee.tokens.min(0.0);
            }
        }
        let tenant = self.tenants.entry(id).or_insert_with(|| Tenant {
            active: false,
            idle_since: None,
            guarantee: Bucket::default(),
            elastic: Bucket::default(),
            guarantee_service: 0,
            granted: [0.0; 2],
            refunded: [0.0; 2],
            protected_debt_grants: 0,
            protected_debt_cost: 0.0,
            last_refill: now,
        });
        if tenant.active == active {
            return;
        }
        tenant.active = active;
        self.active_set_epoch = self.active_set_epoch.wrapping_add(1);
        tenant.idle_since = (!active).then_some(now);
        self.allocate(self.total_rate, now);
    }

    /// Whether ordinary refill can admit this command at the current rates
    /// while preserving private credit. Credit balances matter only to size
    /// that protected reserve, never to claim the command is currently ready.
    pub fn normal_envelope_fits(&self, id: u32, cost: u64) -> bool {
        let Some(tenant) = self.tenants.get(&id) else {
            return false;
        };
        if !tenant.active {
            return false;
        }
        if cost as f64 <= self.config.guard_cost
            && tenant.guarantee.capacity >= cost as f64
            && cost as f64 <= self.normal_total.capacity
        {
            return true;
        }
        let protected = self.protected_credit();
        let total_fits = if protected > 0.0 {
            cost as f64 <= self.normal_total.capacity - protected
        } else {
            cost as f64 <= self.normal_total.capacity
        };
        if !total_fits {
            return false;
        }
        // A protected-sized command may use its current private capacity plus
        // elastic credit. The two elastic buckets must each fit the remainder.
        let private = if cost as f64 <= self.config.guard_cost {
            tenant.guarantee.capacity.min(cost as f64)
        } else {
            0.0
        };
        let elastic = cost as f64 - private;
        tenant.elastic.required(elastic, self.config.debt).is_some()
            && self.elastic.required(elastic, self.config.debt).is_some()
    }

    /// A legal command that cannot fit the ordinary envelope may make one
    /// bounded probe after fresh IO health and all previous probe debt clear.
    /// The caller also checks private pending work, resources and safety.
    pub fn probe_eligible(&self, id: u32, cost: u64, now: Instant) -> bool {
        let restart_ready = self.reopening
            && self.stall_recovery.confirmed
            && self.stall_grants_drained
            && matches!(self.restart_probe, RestartProbe::None)
            && self
                .last_live_sample_at
                .is_some_and(|at| now.saturating_duration_since(at) <= FRESHNESS);
        let known_healthy = {
            let decision = self.last_decision(now);
            decision.health == Health::Healthy
                && decision.old_work_retired
                && self
                    .last_probe
                    .is_none_or(|probe| self.last_decision_at.is_some_and(|at| at > probe))
        };
        // A completed, quiescent physical IO source can safely admit one
        // bounded probe even when too few commands complete to establish a
        // latency percentile. This is not evidence for increasing the rate.
        let idle_drained = self.idle_safe_since.is_some_and(|since| {
            let duration = now.saturating_duration_since(since);
            duration >= PROBE_INTERVAL
                && self
                    .last_pressure_at
                    .is_none_or(|at| now.saturating_duration_since(at) >= HEALTHY)
                && self.last_live_sample_at.is_some_and(|at| {
                    now.saturating_duration_since(at) <= FRESHNESS
                        && self.last_probe.is_none_or(|probe| at > probe)
                })
        });
        cost <= self.config.max_command_cost
            && self.tenants.get(&id).is_some_and(|tenant| tenant.active)
            && (self.reopening || !self.normal_envelope_fits(id, cost))
            && self.total_rate > 0.0
            && !self.stalled
            && !self.memory_protected
            && !self.probe_outstanding
            && self.probe_debt == 0.0
            && self
                .last_probe
                .is_none_or(|at| now.saturating_duration_since(at) >= PROBE_INTERVAL)
            && (restart_ready || (!self.reopening && (known_healthy || idle_drained)))
    }

    /// A probe is a separate single-flight debt, never a private grant.
    pub fn charge_probe(&mut self, id: u32, cost: u64, now: Instant) -> Option<Charge> {
        if !self.probe_eligible(id, cost, now) {
            return None;
        }
        self.refill(now);
        self.probe_outstanding = true;
        self.probe_debt += cost as f64;
        self.last_probe = Some(now);
        self.granted_probe += cost as f64;
        if self.reopening {
            self.restart_probe = RestartProbe::Outstanding {
                submitted_before: self.last_submitted_through,
            };
        }
        Some(Charge {
            guarantee: 0.0,
            elastic: 0.0,
            probe: cost as f64,
        })
    }

    /// Completion releases the single-flight probe. Only an unstarted
    /// cancellation may remove its remaining debt, without minting credit.
    pub fn complete_probe(&mut self, charge: Charge, started: bool, now: Instant) {
        debug_assert!(charge.probe > 0.0 && self.probe_outstanding);
        self.refill(now);
        self.probe_outstanding = false;
        if let RestartProbe::Outstanding { submitted_before } = self.restart_probe {
            self.restart_probe = if started {
                // Execution completion can include an error. Require a newer
                // physical snapshot to cover any IO submitted by the probe.
                RestartProbe::Completed {
                    generation: self.last_generation,
                    at: now,
                    submitted_before,
                    watermark: None,
                }
            } else {
                RestartProbe::None
            };
        }
        if !started {
            self.probe_debt = (self.probe_debt - charge.probe).max(0.0);
            self.refunded_probe += charge.probe;
        }
    }

    pub fn probe_debt(&self) -> f64 {
        self.probe_debt
    }

    pub fn probe_outstanding(&self) -> bool {
        self.probe_outstanding
    }

    /// Normal elastic grants stay closed until a single accounted restart
    /// probe completes and fresh physical feedback confirms its work retired.
    pub fn reopening(&self) -> bool {
        self.reopening
    }

    pub fn guaranteed_rate(&self) -> f64 {
        self.guaranteed_rate
    }

    pub fn active_count(&self) -> usize {
        self.active_count
    }

    /// Increments only when an actual pending/in-flight tenant joins or leaves.
    /// Idle grace expiry and retained debt alone do not change this epoch.
    pub fn active_set_epoch(&self) -> u64 {
        self.active_set_epoch
    }

    pub fn total_tokens(&self) -> f64 {
        self.normal_total.tokens
    }

    fn protected_credit(&self) -> f64 {
        let positive_private: f64 = self
            .tenants
            .values()
            // Idle grace already reserves this tenant's share of R. Preserve
            // its earned credit in both views of that same budget, so elastic
            // work cannot spend it before the tenant's next small command.
            .filter(|tenant| tenant.in_guarantee_partition(self.last_refill))
            .map(|tenant| tenant.guarantee.tokens.max(0.0))
            .sum();
        positive_private
            .min(
                self.guaranteed_rate * self.config.guarantee_burst.as_secs_f64()
                    + self.config.guard_cost,
            )
            .min(self.normal_total.capacity)
    }

    fn tenant_guarantee_debt_limit(&self, tenant: &Tenant) -> f64 {
        self.config
            .guard_cost
            .min(tenant.guarantee.rate * self.config.guarantee_burst.as_secs_f64())
    }

    fn store_guarantee_debt_limit(&self) -> f64 {
        if self.active_count == 0 {
            return 0.0;
        }
        // Guarantee-partition members have equal rates. Keep this hot-path
        // check O(1) even when the Store has thousands of known keyspaces.
        let per_tenant_rate = self.guaranteed_rate / self.active_count as f64;
        let per_tenant_limit = self
            .config
            .guard_cost
            .min(per_tenant_rate * self.config.guarantee_burst.as_secs_f64());
        (per_tenant_limit * self.active_count as f64)
            .min(self.total_rate * self.config.guarantee_burst.as_secs_f64())
    }

    fn guarantee_can_grant(&self, id: u32, tenant: &Tenant, cost: f64, allow_debt: bool) -> bool {
        if cost > self.config.guard_cost || tenant.guarantee.capacity < cost {
            return false;
        }
        let balance = tenant.balance(&tenant.guarantee, self.last_refill);
        if balance >= cost {
            return self.total_can_grant(cost, true);
        }
        // Borrow only to cross a private-credit boundary that shared elastic
        // cannot serve. Otherwise ordinary traffic would unnecessarily enter
        // guarantee debt and lose access to available elastic capacity.
        allow_debt
            && !self.stalled
            && !self.memory_protected
            && !self.reopening
            && !self.elastic_eligible(id, cost as u64)
            && balance - cost >= -self.tenant_guarantee_debt_limit(tenant)
            && self.normal_total.tokens - cost >= -self.store_guarantee_debt_limit()
    }

    fn total_can_grant(&self, cost: f64, private: bool) -> bool {
        // Private grants may borrow only the bounded future guarantee window.
        // Elastic debt remains confined to the elastic Store and tenant
        // ledgers and cannot consume that protected window.
        if private {
            let debt_limit = if self.stalled || self.reopening || self.memory_protected {
                0.0
            } else {
                self.store_guarantee_debt_limit()
            };
            return self.normal_total.tokens - cost >= -debt_limit;
        }
        if self.normal_total.tokens < cost {
            return false;
        }
        let protected = self.protected_credit();
        protected == 0.0 || self.normal_total.tokens - cost >= protected
    }

    /// Return this tenant's guarantee service when its head can run. Future
    /// guarantee borrowing is reserved for tenants without an existing
    /// admission backlog; ordinary positive private credit is always usable.
    pub fn guarantee_candidate(&self, id: u32, cost: u64, allow_debt: bool) -> Option<u128> {
        let tenant = self.tenants.get(&id)?;
        (tenant.active && self.guarantee_can_grant(id, tenant, cost as f64, allow_debt))
            .then_some(tenant.guarantee_service)
    }

    /// Read the separate credit ledgers without refilling, charging, or
    /// changing eligibility. Resource/FIFO checks remain controller-owned.
    /// Observe credit using the same debt eligibility as the controller.
    pub fn observe_queue_credit(
        &self,
        id: u32,
        cost: u64,
        allow_debt: bool,
        snapshot: &mut QueueSnapshot,
    ) {
        let Some(tenant) = self.tenants.get(&id) else {
            return;
        };
        snapshot.guarantee_tokens = tenant.balance(&tenant.guarantee, self.last_refill);
        snapshot.tenant_elastic_tokens = tenant.balance(&tenant.elastic, self.last_refill);
        snapshot.store_tokens = self.normal_total.tokens;
        snapshot.store_elastic_tokens = self.elastic.tokens;
        snapshot.credit_wait = self.wait(id, cost, allow_debt);
        let guarantee_balance = tenant.balance(&tenant.guarantee, self.last_refill);
        snapshot.state = if self.guarantee_candidate(id, cost, allow_debt).is_some() {
            QueueState::ReadyGuarantee
        } else if self.memory_protected {
            QueueState::MemoryElastic
        } else if self.reopening {
            QueueState::IoReopening
        } else if self.stalled {
            QueueState::ElasticClosed
        } else if !self.normal_envelope_fits(id, cost) {
            QueueState::LargeCommand
        } else if guarantee_balance < 0.0 && (cost as f64) <= self.config.guard_cost {
            QueueState::TenantGuaranteeDebt
        } else if (cost as f64) <= self.config.guard_cost
            && tenant.guarantee.capacity >= cost as f64
            && guarantee_balance - cost as f64 >= -self.tenant_guarantee_debt_limit(tenant)
            && self.normal_total.tokens - (cost as f64) < -self.store_guarantee_debt_limit()
        {
            QueueState::StoreGuaranteeDebt
        } else if self.normal_total.tokens < cost as f64 {
            QueueState::StoreTotalCredit
        } else if !self.total_can_grant(cost as f64, false) {
            QueueState::PrivateReserve
        } else {
            let private = if cost as f64 <= self.config.guard_cost {
                snapshot.guarantee_tokens.max(0.0).min(cost as f64)
            } else {
                0.0
            };
            let elastic = cost as f64 - private;
            if !tenant
                .elastic
                .required(elastic, self.config.debt)
                .is_some_and(|n| snapshot.tenant_elastic_tokens >= n)
            {
                QueueState::TenantElasticCredit
            } else if !self
                .elastic
                .required(elastic, self.config.debt)
                .is_some_and(|n| self.elastic.tokens >= n)
            {
                QueueState::StoreElasticCredit
            } else {
                QueueState::ReadyElastic
            }
        };
    }

    /// Eligibility of this tenant's head; does not reserve any partial credit.
    pub fn elastic_eligible(&self, id: u32, cost: u64) -> bool {
        let tenant = &self.tenants[&id];
        if self.memory_protected
            || !tenant.active
            || tenant.balance(&tenant.guarantee, self.last_refill) < 0.0
            || !self.total_can_grant(cost as f64, false)
        {
            return false;
        }
        let guarantee = if cost as f64 <= self.config.guard_cost {
            tenant
                .balance(&tenant.guarantee, self.last_refill)
                .max(0.0)
                .min(cost as f64)
        } else {
            0.0
        };
        let elastic = cost as f64 - guarantee;
        tenant
            .elastic
            .required(elastic, self.config.debt)
            .is_some_and(|n| tenant.balance(&tenant.elastic, self.last_refill) >= n)
            && self.elastic.required(elastic, self.config.debt).is_some()
            && self.elastic.tokens
                >= self
                    .elastic
                    .required(elastic, self.config.debt)
                    .unwrap_or(f64::INFINITY)
    }

    pub fn charge(&mut self, id: u32, cost: u64, private: bool) -> Option<Charge> {
        if (!private && self.memory_protected) || !self.total_can_grant(cost as f64, private) {
            return None;
        }
        let tenant = self.tenants.get_mut(&id)?;
        if !tenant.active {
            return None;
        }
        let guarantee = if private {
            cost as f64
        } else if cost as f64 <= self.config.guard_cost {
            tenant
                .balance(&tenant.guarantee, self.last_refill)
                .max(0.0)
                .min(cost as f64)
        } else {
            0.0
        };
        let elastic = cost as f64 - guarantee;
        let tenant_debt_limit = self
            .config
            .guard_cost
            .min(tenant.guarantee.rate * self.config.guarantee_burst.as_secs_f64());
        if private && tenant.guarantee.tokens - guarantee < -tenant_debt_limit {
            return None;
        }
        if !private && tenant.guarantee.tokens < guarantee {
            return None;
        }
        if !private && tenant.guarantee.tokens < 0.0 {
            return None;
        }
        if elastic > 0.0 {
            let store_needed = self.elastic.required(elastic, self.config.debt)?;
            let tenant_needed = tenant.elastic.required(elastic, self.config.debt)?;
            if self.elastic.tokens < store_needed || tenant.elastic.tokens < tenant_needed {
                return None;
            }
        }
        let old_store_debt = (-self.normal_total.tokens).max(0.0);
        let old_tenant_debt = (-tenant.guarantee.tokens).max(0.0);
        self.normal_total.tokens -= cost as f64;
        tenant.guarantee.tokens -= guarantee;
        tenant.elastic.tokens -= elastic;
        self.elastic.tokens -= elastic;
        tenant.granted[0] += guarantee;
        tenant.granted[1] += elastic;
        tenant.guarantee_service = tenant.guarantee_service.saturating_add(guarantee as u128);
        self.granted_elastic += elastic;
        self.granted_guarantee += guarantee;
        if private {
            let borrowed = ((-tenant.guarantee.tokens).max(0.0) - old_tenant_debt)
                .max(((-self.normal_total.tokens).max(0.0) - old_store_debt).max(0.0));
            if borrowed > 0.0 {
                tenant.protected_debt_grants += 1;
                tenant.protected_debt_cost += borrowed;
                self.protected_debt_grants += 1;
                self.protected_debt_cost += borrowed;
            }
        }
        Some(Charge {
            guarantee,
            elastic,
            probe: 0.0,
        })
    }

    pub fn refund(&mut self, id: u32, charge: Charge, current_epoch: bool) {
        if charge.probe > 0.0 {
            self.complete_probe(charge, false, self.last_refill);
            return;
        }
        self.refunded_elastic += charge.elastic;
        self.refunded_guarantee += charge.guarantee;
        self.normal_total
            .refund(charge.guarantee + charge.elastic, current_epoch);
        let tenant = self.tenants.get_mut(&id).unwrap();
        tenant.refill(self.last_refill);
        tenant.guarantee.refund(charge.guarantee, current_epoch);
        tenant.elastic.refund(charge.elastic, current_epoch);
        self.elastic.refund(charge.elastic, current_epoch);
        tenant.refunded[0] += charge.guarantee;
        tenant.refunded[1] += charge.elastic;
        tenant.guarantee_service = tenant
            .guarantee_service
            .saturating_sub(charge.guarantee as u128);
    }

    pub fn weight(&self, id: u32) -> f64 {
        let _ = id;
        1.0
    }

    /// Earliest credit wakeup using the controller's current debt eligibility.
    pub fn wait(&self, id: u32, cost: u64, allow_debt: bool) -> Option<Duration> {
        let tenant = &self.tenants[&id];
        let guarantee_bucket = Bucket {
            tokens: tenant.balance(&tenant.guarantee, self.last_refill),
            ..tenant.guarantee
        };
        let elastic_bucket = Bucket {
            tokens: tenant.balance(&tenant.elastic, self.last_refill),
            ..tenant.elastic
        };
        let private = if cost as f64 <= self.config.guard_cost {
            let debt_enabled = allow_debt && !self.stalled && !self.reopening;
            let tenant_debt = if debt_enabled {
                self.tenant_guarantee_debt_limit(tenant)
            } else {
                0.0
            };
            let store_debt = if debt_enabled {
                self.store_guarantee_debt_limit()
            } else {
                0.0
            };
            let tenant_needed = cost as f64 - tenant_debt;
            let store_needed = cost as f64 - store_debt;
            let tenant_wait = if guarantee_bucket.tokens >= tenant_needed {
                Some(Duration::ZERO)
            } else {
                (guarantee_bucket.rate > 0.0).then(|| {
                    Duration::from_secs_f64(
                        (tenant_needed - guarantee_bucket.tokens) / guarantee_bucket.rate,
                    )
                })
            };
            let store_wait = if self.normal_total.tokens >= store_needed {
                Some(Duration::ZERO)
            } else {
                (self.normal_total.rate > 0.0).then(|| {
                    Duration::from_secs_f64(
                        (store_needed - self.normal_total.tokens) / self.normal_total.rate,
                    )
                })
            };
            tenant_wait.zip(store_wait).map(|(a, b)| a.max(b))
        } else {
            None
        };
        let guarantee = if cost as f64 <= self.config.guard_cost {
            tenant
                .balance(&tenant.guarantee, self.last_refill)
                .max(0.0)
                .min(cost as f64)
        } else {
            0.0
        };
        let elastic = cost as f64 - guarantee;
        let private_debt_wait = (guarantee_bucket.tokens < 0.0).then(|| {
            Duration::from_secs_f64(
                -guarantee_bucket.tokens / guarantee_bucket.rate.max(f64::MIN_POSITIVE),
            )
        });
        let shared = elastic_bucket
            .wait(elastic, self.config.debt)
            .zip(self.elastic.wait(elastic, self.config.debt))
            .zip(self.normal_total.wait(cost as f64, Duration::ZERO))
            .map(|((a, b), c)| a.max(b).max(c))
            .map(|wait| private_debt_wait.map_or(wait, |debt| wait.max(debt)));
        match (private, shared) {
            (Some(a), Some(b)) => Some(a.min(b)),
            (a, b) => a.or(b),
        }
    }

    pub fn pending_backlog(&mut self, elastic: bool, private: bool, now: Instant) {
        if let Some(start) = self.backlog_since.take() {
            self.backlog_time += now.saturating_duration_since(start);
        }
        self.backlog_since = elastic.then_some(now);
        if let Some(start) = self.private_backlog_since.take() {
            self.private_backlog_time += now.saturating_duration_since(start);
        }
        self.private_backlog_since = private.then_some(now);
        if let Some(start) = self.partition_backlog_since.take() {
            self.partition_backlog_time += now.saturating_duration_since(start);
        }
        // Count the union, so an alternating head cannot erase demand and
        // simultaneous private/elastic waiting is never counted twice.
        self.partition_backlog_since = (elastic || private).then_some(now);
    }

    /// Record an action after the caller has changed R and repartitioned it.
    /// The IO watermark and admission grant watermark jointly gate the next
    /// decision; continuously busy stores need not become completely idle.
    pub fn record_action(&mut self, sample: Option<RaftIoSample>, now: Instant) {
        self.changes += 1;
        self.exploration.clear();
        self.action_at = now;
        self.action_watermark = sample
            .map(|sample| sample.submitted_through)
            .unwrap_or(self.last_submitted_through);
        self.floor_action = self.effective_rate == 0.0 && self.active_count > 0;
        self.floor_evidence_generation = self.last_generation;
        self.high_windows = 0;
        self.healthy_since = None;
        self.probe_healthy_since = None;
        self.demand_windows = 0;
        self.probe_demand_windows = 0;
        self.partition_demand_windows = 0;
        if self.last_decision.cut {
            self.cut_persist = self
                .decision_persist
                .is_finite()
                .then_some(self.decision_persist);
            self.cut_batch = self.previous_batch;
            self.cut_grant_rate = Some(self.window_rate);
            self.awaiting_relief = true;
        }
    }

    /// The last fresh IO state can be used on a tick with no new physical IO
    /// sample. Rate actions are never replayed from an old generation.
    pub fn last_decision(&self, now: Instant) -> IoDecision {
        if self
            .last_decision_at
            .is_none_or(|at| now.saturating_duration_since(at) > FRESHNESS)
        {
            return IoDecision {
                stalled: self.stalled,
                ..IoDecision::default()
            };
        }
        IoDecision {
            cut: false,
            recover: false,
            probe_ready: false,
            exploration_ready: false,
            partition_probe_ready: false,
            partition_exploration_ready: false,
            ..self.last_decision
        }
    }

    /// Confirm safe IO for one accounted restart probe, then require newer
    /// physical feedback to cover that probe before reopening the current R.
    /// This accepts ordinary small batch queue oscillation independently of
    /// the longer, stricter health window for an upward rate probe.
    fn update_stall_recovery(&mut self, sample: RaftIoSample, now: Instant, fresh: bool) {
        if !self.stalled && !self.reopening {
            return;
        }
        if matches!(self.restart_probe, RestartProbe::Outstanding { .. }) {
            // Fast stall detection still runs outside this helper. Do not
            // mistake the single probe's own bounded work for another grant.
            return;
        }
        let post_probe_watermark = if let RestartProbe::Completed {
            generation,
            at,
            submitted_before,
            watermark,
        } = self.restart_probe
        {
            if sample.generation <= generation {
                self.stall_recovery.reset(ReopenBlock::NoProgress);
                return;
            }
            if sample.submitted_through <= submitted_before {
                self.stall_recovery.blocked = Some(ReopenBlock::NoProgress);
                if now.saturating_duration_since(at) >= PROBE_INTERVAL
                    && self.stall_grants_drained
                    && self
                        .last_live_sample_at
                        .is_some_and(|last| now.saturating_duration_since(last) <= FRESHNESS)
                    && sample.queued_units == 0
                    && sample.queued_bytes == 0
                    && sample.oldest_age.is_zero()
                    && sample.active_persist_age.is_zero()
                    && sample.completed_through >= sample.submitted_through
                    && sample.completed_through >= self.stall_recovery.watermark
                {
                    // A started request may fail before proposing. Keep the
                    // lane closed and its debt accounted, but let a later
                    // request perform the one restart probe instead.
                    self.restart_probe = RestartProbe::None;
                    self.stall_recovery.confirmed = true;
                    self.stall_recovery.blocked = None;
                }
                return;
            }
            let watermark = watermark.unwrap_or(sample.submitted_through);
            self.restart_probe = RestartProbe::Completed {
                generation,
                at,
                submitted_before,
                watermark: Some(watermark),
            };
            Some((at, watermark))
        } else {
            None
        };
        let drained = sample.queued_units == 0
            && sample.queued_bytes == 0
            && sample.oldest_age.is_zero()
            && sample.active_persist_age.is_zero()
            && sample.completed_through >= sample.submitted_through;
        // An empty instantaneous snapshot is common between victim writes.
        // Only unchanged submissions across live snapshots can substitute for
        // completed-latency evidence on a genuinely idle source.
        let idle = drained && self.idle_safe_since.is_some_and(|at| at < now);
        let consecutive = self
            .last_live_sample_at
            .is_some_and(|at| now.saturating_duration_since(at) <= FRESHNESS);
        let block = if !consecutive
            || (!fresh && !idle)
            || post_probe_watermark.is_some_and(|(at, _)| sample.observed_at < at && !idle)
        {
            Some(ReopenBlock::Stale)
        } else if !self.stall_grants_drained
            || sample.completed_through < self.stall_recovery.watermark
            || post_probe_watermark
                .is_some_and(|(_, watermark)| sample.completed_through < watermark)
        {
            Some(ReopenBlock::OldWork)
        } else if sample.oldest_age >= self.config.queue_recovery
            || sample.active_persist_age >= self.config.persist_recovery
        {
            Some(ReopenBlock::LiveAge)
        } else if sample.queued_bytes > PROBE_QUEUE_LIVE_BYTES {
            Some(ReopenBlock::Queue)
        } else if !idle
            && (sample.elapsed < WINDOW
                || sample
                    .persist
                    .quantile(0.99)
                    .is_none_or(|us| us / 1e6 >= self.config.persist_recovery.as_secs_f64())
                || sample
                    .channel
                    .quantile(0.99)
                    .into_iter()
                    .chain(sample.pending.quantile(0.99))
                    .reduce(f64::max)
                    .is_none_or(|us| us / 1e6 >= self.config.queue_recovery.as_secs_f64()))
        {
            Some(ReopenBlock::Latency)
        } else {
            None
        };
        if let Some(reason) = block {
            self.stall_recovery.reset(reason);
            return;
        }

        if post_probe_watermark.is_some() {
            self.stall_recovery.exits += 1;
            self.stall_recovery.closed_seconds += now
                .saturating_duration_since(self.stall_recovery.entered_at.take().unwrap())
                .as_secs_f64();
            self.stall_recovery.healthy_since = None;
            self.stall_recovery.queued_bytes_sum = 0;
            self.stall_recovery.samples = 0;
            self.stall_recovery.blocked = None;
            self.stall_recovery.confirmed = false;
            self.restart_probe = RestartProbe::None;
            self.reopening = false;
            self.stall_samples = 0;
            self.reason = "stall_recovery";
            return;
        }

        let recovery = &mut self.stall_recovery;
        if recovery.confirmed {
            return;
        }
        if recovery.healthy_since.is_none() {
            recovery.completed_at_start = sample.completed_through;
            recovery.healthy_since = Some(now);
        }
        let since = recovery.healthy_since.unwrap();
        recovery.queued_bytes_sum += sample.queued_bytes;
        recovery.samples += 1;
        if recovery.queued_bytes_sum as f64 / recovery.samples as f64 > PROBE_QUEUE_MEAN_BYTES {
            recovery.reset(ReopenBlock::Queue);
            return;
        }
        recovery.blocked = Some(ReopenBlock::Confirming);
        if now.saturating_duration_since(since) < WINDOW {
            return;
        }
        if !idle && sample.completed_through <= recovery.completed_at_start {
            recovery.reset(ReopenBlock::NoProgress);
            return;
        }

        recovery.healthy_since = None;
        recovery.queued_bytes_sum = 0;
        recovery.samples = 0;
        recovery.blocked = None;
        recovery.confirmed = true;
        self.stalled = false;
        self.reopening = true;
        self.stall_samples = 0;
        self.reason = "stall_restart_probe";
    }

    /// Consume each physical IO epoch once and propose an action from disjoint
    /// one-second windows. This never changes the Store admission rate.
    pub fn update(&mut self, sample: RaftIoSample, now: Instant) -> IoDecision {
        self.refill(now);
        if sample.generation <= self.last_generation {
            return self.last_decision(now);
        }
        if (self.stalled || self.reopening) && self.stall_recovery.entered_at.is_none() {
            // Off and DryRun pause the enforcing clock without clearing the
            // gate or its old-work watermark. Fresh Auto IO starts it again.
            self.stall_recovery.entered_at = Some(now);
            self.stall_recovery.watermark = sample.submitted_through;
        }
        if self
            .last_decision_at
            .is_some_and(|at| now.saturating_duration_since(at) > FRESHNESS)
        {
            self.exploration.clear();
            self.probe_healthy_since = None;
            self.demand_windows = 0;
            self.probe_demand_windows = 0;
            self.partition_demand_windows = 0;
        }
        self.last_generation = sample.generation;
        self.last_submitted_through = sample.submitted_through;
        self.queued_bytes_sum += sample.queued_bytes as f64;
        self.queue_samples += 1;
        self.window_oldest_age_max = self.window_oldest_age_max.max(sample.oldest_age);
        self.window_active_persist_age_max = self
            .window_active_persist_age_max
            .max(sample.active_persist_age);
        self.window_queued_bytes_max = self.window_queued_bytes_max.max(sample.queued_bytes);
        let live_stall = sample.oldest_age >= self.config.stall
            || sample.active_persist_age >= self.config.stall;
        if live_stall {
            self.last_pressure_at = Some(now);
        }
        self.stall_samples = if live_stall {
            self.stall_samples + 1
        } else {
            0
        };
        if self.stall_samples >= 3 && !self.stalled {
            if !self.reopening {
                self.stall_recovery.entries += 1;
                self.stall_recovery.entered_at = Some(now);
            }
            self.stalled = true;
            self.reopening = false;
            self.restart_probe = RestartProbe::None;
            self.stall_recovery.watermark = sample.submitted_through;
            self.stall_recovery.reset(ReopenBlock::OldWork);
            self.reason = "live_stall";
        }
        // Neither a closed elastic lane nor suppressed relief is evidence that
        // raising R is safe. Capture this before either state can clear below.
        let probe_was_unblocked = !self.stalled && !self.reopening && !self.ineffective;
        let lane_was_open = !self.stalled && !self.reopening;
        let fresh = now.saturating_duration_since(sample.observed_at) <= FRESHNESS;
        let old_work_retired =
            self.old_grants_drained && sample.completed_through >= self.action_watermark;
        // The live fields are read at snapshot time even if no producer has
        // refreshed the completed-latency histogram's observed_at timestamp.
        // Require successive fresh ticks with no newly submitted work before
        // allowing a single large-command probe without completed latencies.
        let idle_drained = old_work_retired
            && sample.queued_units == 0
            && sample.queued_bytes == 0
            && sample.oldest_age.is_zero()
            && sample.active_persist_age.is_zero()
            && sample.completed_through >= sample.submitted_through;
        let consecutive = self
            .last_live_sample_at
            .is_some_and(|at| now.saturating_duration_since(at) <= FRESHNESS);
        if idle_drained {
            if !consecutive || self.idle_submitted_through != sample.submitted_through {
                self.idle_safe_since = Some(now);
            } else {
                self.idle_safe_since.get_or_insert(now);
            }
            self.idle_submitted_through = sample.submitted_through;
        } else {
            self.idle_safe_since = None;
        }
        self.update_stall_recovery(sample, now, fresh);
        self.last_live_sample_at = Some(now);
        if !lane_was_open {
            // Quiet IO while elastic is closed does not validate a higher R,
            // including the tick that reopens the existing rate partition.
            self.healthy_since = None;
            self.probe_healthy_since = None;
            self.demand_windows = 0;
            self.probe_demand_windows = 0;
            self.partition_demand_windows = 0;
        }
        if now.saturating_duration_since(self.last_window) < WINDOW {
            let mut decision = self.last_decision;
            let live_queue_growth =
                queue_growing(sample.queued_bytes as f64, self.previous_queue_mean);
            let probe_queue_safe = sample.queued_bytes <= PROBE_QUEUE_LIVE_BYTES
                && self.previous_queue_mean <= PROBE_QUEUE_MEAN_BYTES;
            let probe_live_safe = sample.oldest_age < self.config.queue_recovery
                && sample.active_persist_age < self.config.persist_recovery;
            decision.cut = false;
            decision.recover = false;
            decision.probe_ready = false;
            decision.exploration_ready = false;
            decision.partition_probe_ready = false;
            decision.partition_exploration_ready = false;
            decision.stalled = self.stalled;
            decision.old_work_retired = old_work_retired;
            decision.safety_recoverable &=
                lane_was_open && !live_stall && !live_queue_growth && old_work_retired;
            decision.queue_stable &= fresh && !live_queue_growth;
            decision.probe_safe &= probe_was_unblocked
                && !self.stalled
                && !self.memory_protected
                && !self.ineffective
                && fresh
                && old_work_retired
                && !live_stall
                && probe_queue_safe
                && probe_live_safe;
            if live_queue_growth || live_stall {
                if decision.health == Health::Healthy {
                    decision.health = Health::Hold;
                }
                self.healthy_since = None;
                self.demand_windows = 0;
            }
            if !fresh
                || live_stall
                || !old_work_retired
                || !lane_was_open
                || (live_queue_growth && !probe_queue_safe)
            {
                self.exploration.clear();
            }
            if !fresh {
                decision.health = Health::Unknown;
                decision.binding = false;
                decision.probe_safe = false;
                decision.probe_binding = false;
                decision.partition_binding = false;
                decision.safety_recoverable = false;
                decision.queue_stable = false;
            }
            if !decision.probe_safe {
                self.probe_healthy_since = None;
                self.probe_demand_windows = 0;
                self.partition_demand_windows = 0;
            }
            self.last_decision = decision;
            self.last_decision_at = Some(sample.observed_at);
            return self.last_decision;
        }

        let elapsed = now
            .saturating_duration_since(self.last_window)
            .as_secs_f64();
        if elapsed > (WINDOW + FRESHNESS).as_secs_f64() {
            // Missing decision windows cannot join two separate IO bursts.
            self.high_windows = 0;
            self.partition_demand_windows = 0;
        }
        self.pending_backlog(
            self.backlog_since.is_some(),
            self.private_backlog_since.is_some(),
            now,
        );
        let utilization = if self.rate_time > 0.0 {
            (self.granted_elastic - self.refunded_elastic).max(0.0) / self.rate_time
        } else {
            0.0
        };
        let backlog = self.backlog_time.as_secs_f64() / elapsed;
        let private_backlog = self.private_backlog_time.as_secs_f64() / elapsed;
        let partition_backlog =
            (self.partition_backlog_time.as_secs_f64() / elapsed).clamp(0.0, 1.0);
        self.window_utilization = utilization;
        self.window_backlog_ratio = backlog;
        self.window_private_backlog_ratio = private_backlog;
        self.window_partition_backlog_ratio = partition_backlog;
        self.window_rate = self.granted_elastic / elapsed;
        self.window_total_rate =
            (self.granted_elastic + self.granted_guarantee + self.granted_probe) / elapsed;
        self.window_capacity_utilization = if self.capacity_time > 0.0 {
            (self.granted_elastic + self.granted_guarantee
                - self.refunded_elastic
                - self.refunded_guarantee)
                .max(0.0)
                / self.capacity_time
        } else {
            0.0
        };
        self.granted_elastic = 0.0;
        self.granted_guarantee = 0.0;
        self.granted_probe = 0.0;
        self.refunded_elastic = 0.0;
        self.refunded_guarantee = 0.0;
        self.refunded_probe = 0.0;
        self.rate_time = 0.0;
        self.capacity_time = 0.0;
        self.backlog_time = Duration::ZERO;
        self.private_backlog_time = Duration::ZERO;
        self.partition_backlog_time = Duration::ZERO;
        self.last_window = now;
        let persist = sample.persist.quantile(0.99).map(|v| v / 1e6);
        let queue = sample
            .channel
            .quantile(0.99)
            .into_iter()
            .chain(sample.pending.quantile(0.99))
            .fold(None, |max: Option<f64>, v| {
                Some(max.unwrap_or(0.0).max(v / 1e6))
            });
        let usable =
            fresh && sample.elapsed >= WINDOW && sample.persist.count > 0 && queue.is_some();
        let queue_mean = self.queued_bytes_sum / self.queue_samples.max(1) as f64;
        self.queued_bytes_sum = 0.0;
        self.queue_samples = 0;
        let growing = queue_growing(queue_mean, self.previous_queue_mean);
        self.previous_queue_mean = queue_mean;
        self.decision_queue_mean = queue_mean;
        self.decision_oldest_age = sample.oldest_age.as_secs_f64();
        self.decision_active_persist_age = sample.active_persist_age.as_secs_f64();
        self.decision_oldest_age_max = self.window_oldest_age_max;
        self.decision_active_persist_age_max = self.window_active_persist_age_max;
        self.decision_queued_bytes_max = self.window_queued_bytes_max;
        self.window_oldest_age_max = Duration::ZERO;
        self.window_active_persist_age_max = Duration::ZERO;
        self.window_queued_bytes_max = 0;
        self.decision_generation = sample.generation;
        self.decision_persist_samples = sample.persist.count;
        self.decision_persist = persist.unwrap_or(f64::NAN);
        self.decision_channel = sample.channel.quantile(0.99).map_or(f64::NAN, |v| v / 1e6);
        self.decision_pending = sample.pending.quantile(0.99).map_or(f64::NAN, |v| v / 1e6);
        self.previous_batch = sample.bytes.quantile(0.99);
        if !usable {
            self.exploration.clear();
            self.decision_persist_pressure_signal = f64::NAN;
            self.decision_queue_pressure_signal = f64::NAN;
            self.decision_health = Health::Unknown;
            self.healthy_since = None;
            self.probe_healthy_since = None;
            self.demand_windows = 0;
            self.probe_demand_windows = 0;
            self.partition_demand_windows = 0;
            self.high_windows = 0;
            self.reason = if fresh {
                "insufficient_samples"
            } else {
                "stale"
            };
            self.last_decision = IoDecision {
                stalled: self.stalled,
                old_work_retired,
                health: Health::Unknown,
                queue_stable: fresh && sample.elapsed >= WINDOW && !growing,
                ..IoDecision::default()
            };
            self.last_decision_at = Some(sample.observed_at);
            return self.last_decision;
        }

        let persist_signal = if sample.persist.count >= 200 {
            sample.persist.quantile_lower_bound(0.99).unwrap() / 1e6
        } else {
            sample.persist.max / 1e6
        };
        let queue_signal = sample
            .channel
            .quantile_lower_bound(0.99)
            .into_iter()
            .chain(sample.pending.quantile_lower_bound(0.99))
            .fold(0.0_f64, f64::max)
            / 1e6;
        self.decision_persist_pressure_signal = persist_signal;
        self.decision_queue_pressure_signal = queue_signal;
        let small_service_floor = !growing
            && queue.unwrap() < self.config.queue_pressure.as_secs_f64()
            && self
                .previous_batch
                .is_some_and(|bytes| bytes <= 64.0 * 1024.0)
            && sample.size_classes[0].count >= 200
            && sample.size_classes[0]
                .quantile_lower_bound(0.99)
                .is_some_and(|us| us / 1e6 > self.config.persist_pressure.as_secs_f64());
        let pressure = !small_service_floor
            && (persist_signal > self.config.persist_pressure.as_secs_f64()
                || (queue_signal > self.config.queue_pressure.as_secs_f64() && growing));
        if pressure {
            self.last_pressure_at = Some(now);
        }
        // An ineffective previous cut suppresses blind repeats against the
        // same evidence. Newly growing physical backlog is new evidence and
        // must be eligible for a fresh decision after the usual windows.
        if self.ineffective && pressure && (growing || live_stall) {
            self.ineffective = false;
        }
        let safety_recoverable = lane_was_open
            && !self.stalled
            && !self.memory_protected
            && old_work_retired
            && !growing
            && !live_stall
            && !pressure;
        if small_service_floor {
            self.reason = "service_floor";
        }
        let healthy = sample.persist.count >= 200
            && !growing
            && !live_stall
            && sample.oldest_age < self.config.queue_recovery
            && sample.active_persist_age < self.config.persist_recovery
            && persist.unwrap() < self.config.persist_recovery.as_secs_f64()
            && queue.unwrap() < self.config.queue_recovery.as_secs_f64();
        self.decision_health = if pressure {
            Health::Pressured
        } else if healthy {
            Health::Healthy
        } else {
            Health::Hold
        };
        self.high_windows = if pressure { self.high_windows + 1 } else { 0 };
        if !healthy {
            self.healthy_since = None;
            self.demand_windows = 0;
        }
        let cooled = now.saturating_duration_since(self.action_at) >= COOLDOWN;
        if old_work_retired && cooled && self.awaiting_relief {
            self.awaiting_relief = false;
            if self
                .cut_persist
                .zip(persist)
                .is_some_and(|(before, after)| after >= before * 0.95)
                && (self
                    .cut_grant_rate
                    .is_some_and(|before| before > 0.0 && self.window_rate <= before * 0.85)
                    || self
                        .cut_batch
                        .zip(self.previous_batch)
                        .is_some_and(|(before, after)| after < before * 0.8))
                && !growing
            {
                self.ineffective = true;
                self.relief_ineffective += 1;
            }
        }
        let binding = (self.effective_rate > 0.0 && utilization >= 0.95 && backlog >= 0.8)
            || (self.effective_rate == 0.0 && private_backlog >= 0.8 && self.shortfall > 0.0)
            || (self.safety_command_blocked && (backlog >= 0.8 || private_backlog >= 0.8));
        let probe_binding = binding
            || (self.effective_rate > 0.0 && utilization >= 0.95 && backlog >= PROBE_BACKLOG_RATIO);
        let partition_binding = partition_backlog >= PROBE_BACKLOG_RATIO;
        let guarantee_overload = self.floor_action
            && self.effective_rate == 0.0
            && sample.generation > self.floor_evidence_generation
            && old_work_retired
            && cooled
            && self.high_windows >= PRESSURE_WINDOWS
            && private_backlog >= 0.8
            && self.window_total_rate > 0.0;
        let cut = self.high_windows >= PRESSURE_WINDOWS
            && old_work_retired
            && cooled
            && !self.stalled
            && !self.memory_protected
            && !self.reopening
            && !self.ineffective
            && if self.effective_rate > 0.0 {
                self.window_rate > 0.0 || backlog >= 0.8
            } else {
                guarantee_overload
            };
        if self.ineffective {
            self.reason = "ineffective_relief";
        }
        if healthy && old_work_retired && lane_was_open && !self.stalled {
            let since = *self.healthy_since.get_or_insert(now);
            self.demand_windows = if binding { self.demand_windows + 1 } else { 0 };
            if self.ineffective && now.saturating_duration_since(since) >= HEALTHY {
                self.ineffective = false;
                self.reason = "relief_recovered";
            }
        }
        let probe_safe = probe_was_unblocked
            && !self.stalled
            && !self.memory_protected
            && !self.ineffective
            && old_work_retired
            && sample.persist.count >= 200
            && !live_stall
            && !pressure
            && (!growing
                || (queue_mean <= PROBE_QUEUE_MEAN_BYTES
                    && sample.queued_bytes <= PROBE_QUEUE_LIVE_BYTES))
            && sample.oldest_age < self.config.queue_recovery
            && sample.active_persist_age < self.config.persist_recovery
            && persist.unwrap() < self.config.persist_recovery.as_secs_f64()
            && queue.unwrap() < self.config.queue_recovery.as_secs_f64();
        if probe_safe {
            self.probe_healthy_since.get_or_insert(now);
            self.probe_demand_windows = if probe_binding {
                self.probe_demand_windows + 1
            } else {
                0
            };
            self.partition_demand_windows = if partition_binding {
                self.partition_demand_windows + 1
            } else {
                0
            };
        } else {
            self.probe_healthy_since = None;
            self.probe_demand_windows = 0;
            self.partition_demand_windows = 0;
        }
        let recover = healthy
            && old_work_retired
            && cooled
            && !self.stalled
            && !self.memory_protected
            && !self.ineffective
            && self.demand_windows >= 3
            && self
                .healthy_since
                .is_some_and(|since| now.saturating_duration_since(since) >= HEALTHY);
        let probe_health_ready = probe_safe
            && cooled
            && !self.stalled
            && !self.memory_protected
            && !self.ineffective
            && self
                .probe_healthy_since
                .is_some_and(|since| now.saturating_duration_since(since) >= HEALTHY);
        if !lane_was_open
            || self.stalled
            || self.reopening
            || !old_work_retired
            || live_stall
            || !fresh
        {
            self.exploration.clear();
        } else {
            self.exploration
                .observe(now, probe_safe, probe_binding, partition_binding);
        }
        let exploration_ready = probe_safe && cooled && self.exploration.ready(now);
        let partition_exploration_ready =
            probe_safe && cooled && self.exploration.partition_ready(now);
        let probe_ready = probe_health_ready && self.probe_demand_windows >= 3;
        let partition_probe_ready = probe_health_ready && self.partition_demand_windows >= 3;
        self.last_decision = IoDecision {
            cut,
            recover,
            stalled: self.stalled,
            old_work_retired,
            health: self.decision_health,
            binding,
            probe_safe,
            probe_binding,
            probe_ready,
            exploration_ready,
            partition_binding,
            partition_probe_ready,
            partition_exploration_ready,
            guarantee_overload,
            safety_recoverable,
            queue_stable: !growing,
        };
        self.last_decision_at = Some(sample.observed_at);
        self.last_decision
    }

    pub fn tenant_status(&self) -> impl Iterator<Item = TenantStatus> + '_ {
        self.tenants
            .iter()
            .filter(|(_, tenant)| tenant.active)
            .map(move |(&id, tenant)| TenantStatus {
                tenant: id,
                nominal: self.config.guarantee_rate,
                guaranteed: tenant.guarantee.rate,
                elastic: tenant.elastic.rate,
                guarantee_tokens: tenant.balance(&tenant.guarantee, self.last_refill),
                guarantee_debt: (-tenant.balance(&tenant.guarantee, self.last_refill)).max(0.0),
                guarantee_debt_limit: self.tenant_guarantee_debt_limit(tenant),
                elastic_tokens: tenant.balance(&tenant.elastic, self.last_refill),
                burst: tenant.guarantee.capacity + tenant.elastic.capacity,
                grants: tenant.granted,
                refunds: tenant.refunded,
                protected_debt_grants: tenant.protected_debt_grants,
                protected_debt_cost: tenant.protected_debt_cost,
            })
    }

    pub fn protected_debt(&self) -> f64 {
        self.tenants
            .values()
            .map(|tenant| (-tenant.balance(&tenant.guarantee, self.last_refill)).max(0.0))
            .sum()
    }

    pub fn protected_debt_limit(&self) -> f64 {
        self.store_guarantee_debt_limit()
    }

    pub fn store_total_debt(&self) -> f64 {
        (-self.normal_total.tokens).max(0.0)
    }

    pub fn protected_debt_grants(&self) -> u64 {
        self.protected_debt_grants
    }

    pub fn protected_debt_cost(&self) -> f64 {
        self.protected_debt_cost
    }

    /// Safety-domain changes discard exploration evidence without touching
    /// credit.
    pub fn reset_exploration(&mut self) {
        self.exploration.clear();
        self.last_decision.exploration_ready = false;
        self.last_decision.partition_exploration_ready = false;
    }

    /// Current control evidence and settings, using the same internal window.
    pub fn feedback_status(&self, now: Instant) -> Vec<(&'static str, f64)> {
        let mut status = vec![
            ("exploration_windows", self.exploration.len() as f64),
            (
                "exploration_healthy_windows",
                self.exploration.healthy() as f64,
            ),
            (
                "exploration_demand_windows",
                self.exploration.demand() as f64,
            ),
            ("exploration_ready", f64::from(self.exploration.ready(now))),
            (
                "exploration_partition_demand_windows",
                self.exploration.partition_demand() as f64,
            ),
            (
                "exploration_partition_ready",
                f64::from(self.exploration.partition_ready(now)),
            ),
            ("store_total_rate", self.total_rate),
            ("store_total_tokens", self.normal_total.tokens),
            ("guarantee_pool_rate", self.guaranteed_rate),
            ("elastic_rate", self.effective_rate),
            ("active_keyspaces", self.active_count as f64),
            ("active_set_epoch", self.active_set_epoch as f64),
            (
                "idle_guarantee_tokens",
                self.tenants
                    .values()
                    .filter(|tenant| !tenant.active && tenant.in_guarantee_partition(now))
                    .map(|tenant| tenant.balance(&tenant.guarantee, now).max(0.0))
                    .sum(),
            ),
            (
                "idle_guarantee_expired_cost",
                self.idle_guarantee_expired_cost,
            ),
            (
                "idle_guarantee_clipped_cost",
                self.idle_guarantee_clipped_cost,
            ),
            ("capacity_shortfall", self.shortfall),
            ("elastic_grant_rate_1s", self.window_rate),
            ("elastic_utilization_1s", self.window_utilization),
            ("total_grant_rate_1s", self.window_total_rate),
            (
                "allocated_capacity_utilization_1s",
                self.window_capacity_utilization,
            ),
            ("elastic_backlog_ratio_1s", self.window_backlog_ratio),
            (
                "partition_backlog_ratio_1s",
                self.window_partition_backlog_ratio,
            ),
            (
                "private_backlog_ratio_1s",
                self.window_private_backlog_ratio,
            ),
            (
                "budget_command_blocked",
                f64::from(self.safety_command_blocked),
            ),
            ("demand_windows", self.demand_windows as f64),
            ("probe_demand_windows", self.probe_demand_windows as f64),
            (
                "partition_demand_windows",
                self.partition_demand_windows as f64,
            ),
            (
                "partition_binding",
                f64::from(self.last_decision(now).partition_binding),
            ),
            ("probe_safe", f64::from(self.last_decision(now).probe_safe)),
            (
                "probe_binding",
                f64::from(self.last_decision(now).probe_binding),
            ),
            (
                "probe_healthy_seconds",
                self.probe_healthy_since
                    .filter(|_| self.last_decision(now).probe_safe)
                    .map_or(0.0, |at| now.saturating_duration_since(at).as_secs_f64()),
            ),
            (
                "cooldown_remaining_seconds",
                COOLDOWN
                    .saturating_sub(now.saturating_duration_since(self.action_at))
                    .as_secs_f64(),
            ),
            ("old_grants_drained", f64::from(self.old_grants_drained)),
            ("action_io_watermark", self.action_watermark as f64),
            (
                "tenant_guarantee_burst_seconds",
                self.config.guarantee_burst.as_secs_f64(),
            ),
            (
                "elastic_burst_seconds",
                self.config.elastic_burst.as_secs_f64(),
            ),
            ("large_command_debt_seconds", self.config.debt.as_secs_f64()),
            ("max_command_cost", self.config.max_command_cost as f64),
            ("probe_debt_cost", self.probe_debt),
            ("probe_outstanding", f64::from(self.probe_outstanding)),
            (
                "persist_pressure_seconds",
                self.config.persist_pressure.as_secs_f64(),
            ),
            (
                "persist_recovery_seconds",
                self.config.persist_recovery.as_secs_f64(),
            ),
            (
                "queue_pressure_seconds",
                self.config.queue_pressure.as_secs_f64(),
            ),
            (
                "queue_recovery_seconds",
                self.config.queue_recovery.as_secs_f64(),
            ),
            ("live_stall_seconds", self.config.stall.as_secs_f64()),
            ("stalled", f64::from(self.stalled)),
            ("stall_reopening", f64::from(self.reopening)),
            (
                "stall_restart_probe_ready",
                f64::from(
                    self.reopening
                        && self.stall_recovery.confirmed
                        && matches!(self.restart_probe, RestartProbe::None)
                        && !self.probe_outstanding
                        && self.probe_debt == 0.0
                        && self
                            .last_live_sample_at
                            .is_some_and(|at| now.saturating_duration_since(at) <= FRESHNESS),
                ),
            ),
            (
                "stall_restart_probe_outstanding",
                f64::from(matches!(
                    self.restart_probe,
                    RestartProbe::Outstanding { .. }
                )),
            ),
            (
                "stall_restart_probe_completed",
                f64::from(matches!(self.restart_probe, RestartProbe::Completed { .. })),
            ),
            (
                "stall_restart_probe_watermark",
                match self.restart_probe {
                    RestartProbe::Completed { watermark, .. } => watermark.unwrap_or(0) as f64,
                    _ => 0.0,
                },
            ),
            (
                "stall_restart_probe_submitted_before",
                match self.restart_probe {
                    RestartProbe::Outstanding { submitted_before }
                    | RestartProbe::Completed {
                        submitted_before, ..
                    } => submitted_before as f64,
                    RestartProbe::None => 0.0,
                },
            ),
            (
                "stall_restart_probe_completion_generation",
                match self.restart_probe {
                    RestartProbe::Completed { generation, .. } => generation as f64,
                    _ => 0.0,
                },
            ),
            ("stall_entries", self.stall_recovery.entries as f64),
            ("stall_exits", self.stall_recovery.exits as f64),
            (
                "stall_closed_seconds",
                self.stall_recovery.closed_seconds
                    + self
                        .stall_recovery
                        .entered_at
                        .map_or(0.0, |at| now.saturating_duration_since(at).as_secs_f64()),
            ),
            ("stall_io_watermark", self.stall_recovery.watermark as f64),
            ("stall_grants_drained", f64::from(self.stall_grants_drained)),
            (
                "stall_recovery_healthy_seconds",
                self.stall_recovery
                    .healthy_since
                    .filter(|_| {
                        self.last_live_sample_at
                            .is_some_and(|at| now.saturating_duration_since(at) <= FRESHNESS)
                    })
                    .map_or(0.0, |at| now.saturating_duration_since(at).as_secs_f64()),
            ),
            (
                "stall_recovery_resets",
                self.stall_recovery.resets.iter().sum::<u64>() as f64,
            ),
            (
                "control_window_oldest_age_max_seconds",
                self.decision_oldest_age_max.as_secs_f64(),
            ),
            (
                "control_window_active_persist_age_max_seconds",
                self.decision_active_persist_age_max.as_secs_f64(),
            ),
            (
                "control_window_queued_bytes_max",
                self.decision_queued_bytes_max as f64,
            ),
            ("feedback_generation", self.last_generation as f64),
            ("decision_generation", self.decision_generation as f64),
            (
                "decision_persist_samples",
                self.decision_persist_samples as f64,
            ),
            ("decision_persist_p99_seconds", self.decision_persist),
            ("decision_channel_p99_seconds", self.decision_channel),
            ("decision_pending_p99_seconds", self.decision_pending),
            (
                "decision_persist_pressure_signal_seconds",
                self.decision_persist_pressure_signal,
            ),
            (
                "decision_queue_pressure_signal_seconds",
                self.decision_queue_pressure_signal,
            ),
            ("pressure_windows", self.high_windows as f64),
            ("pressure_windows_required", PRESSURE_WINDOWS as f64),
            ("decision_queued_bytes_mean", self.decision_queue_mean),
            ("decision_oldest_age_seconds", self.decision_oldest_age),
            (
                "decision_active_persist_age_seconds",
                self.decision_active_persist_age,
            ),
            (
                "decision_health",
                match self.decision_health {
                    Health::Unknown => -1.0,
                    Health::Healthy => 0.0,
                    Health::Hold => 0.5,
                    Health::Pressured => 1.0,
                },
            ),
            (
                "healthy_seconds",
                self.healthy_since
                    .map_or(0.0, |at| now.saturating_duration_since(at).as_secs_f64()),
            ),
        ];
        for (reason, blocked, reset) in REOPEN_BLOCKS {
            status.push((
                blocked,
                f64::from(
                    (self.stalled || self.reopening) && self.stall_recovery.blocked == Some(reason),
                ),
            ));
            if reason != ReopenBlock::Confirming {
                status.push((reset, self.stall_recovery.resets[reason as usize] as f64));
            }
        }
        status
    }

    pub fn store_tokens(&self) -> f64 {
        self.elastic.tokens
    }
}

#[cfg(test)]
pub(super) mod tests {
    use super::*;

    pub fn config() -> Config {
        Config {
            initial_rate: 2_000.0,
            guarantee_rate: 200.0,
            guard_cost: 10.0,
            guarantee_burst: Duration::from_millis(100),
            elastic_burst: Duration::from_millis(100),
            debt: Duration::from_millis(100),
            max_command_cost: 800,
            persist_pressure: Duration::from_millis(1),
            persist_recovery: Duration::from_micros(500),
            queue_pressure: Duration::from_millis(1),
            queue_recovery: Duration::from_micros(500),
            stall: Duration::from_millis(10),
            process_memory_emergency_ratio: 0.95,
        }
    }

    pub fn sample(at: Instant, generation: u64, micros: u64) -> RaftIoSample {
        let source = kvengine::write_pressure::RaftIoFeedback::default();
        for _ in 0..200 {
            source.finish_persist(Duration::from_micros(micros), 512 * 1024);
        }
        let mut sample = source.sample(Instant::now() + Duration::from_millis(101));
        // Policy tests use caller-supplied clocks. Real ticket scheduling can
        // cross a latency threshold when another parallel test is descheduled.
        // Build the one healthy queue visit from an explicit duration instead.
        let quiet = kvengine::write_pressure::RaftIoFeedback::default();
        quiet.finish_persist(Duration::from_micros(100), 1);
        let healthy_queue = quiet
            .sample(Instant::now() + Duration::from_millis(101))
            .persist;
        sample.channel = healthy_queue;
        sample.pending = healthy_queue;
        sample.generation = generation;
        sample.observed_at = at;
        sample.elapsed = Duration::from_secs(2);
        sample.oldest_age = Duration::ZERO;
        sample.submitted_through = 100;
        sample.completed_through = 100;
        sample
    }

    pub fn idle_sample(at: Instant, generation: u64, observed_at: Instant) -> RaftIoSample {
        let mut idle = sample(at, generation, 100);
        idle.persist = Default::default();
        idle.observed_at = observed_at;
        idle.submitted_through = 0;
        idle.completed_through = 0;
        idle
    }

    fn prime_idle_probe(budget: &mut Budget, now: Instant) -> Instant {
        for generation in 1..=4 {
            let at = now + Duration::from_millis(100 * generation);
            budget.update(idle_sample(at, generation, now), at);
        }
        now + Duration::from_millis(400)
    }

    pub fn seed_feedback_demand(budget: &mut Budget, utilization: f64, backlog: f64) {
        budget.granted_elastic += budget.effective_rate * utilization;
        budget.backlog_time += Duration::from_secs_f64(backlog);
    }

    pub fn seed_alternating_partition_demand(budget: &mut Budget) {
        seed_feedback_demand(budget, 0.6, 0.4);
        budget.private_backlog_time += Duration::from_millis(500);
        budget.partition_backlog_time += Duration::from_millis(900);
    }

    pub fn periodic_sample(at: Instant, generation: u64, window: u64) -> RaftIoSample {
        let mut io = sample(at, generation, 100);
        io.queued_bytes = if window % 2 == 0 {
            32 * 1024
        } else {
            16 * 1024
        };
        io
    }

    fn enter_stall(budget: &mut Budget, now: Instant) -> Instant {
        for generation in 1..=3 {
            let at = now + Duration::from_millis(100 * generation);
            let mut live = sample(at, generation, 100);
            live.oldest_age = Duration::from_millis(11);
            live.submitted_through = 101;
            live.completed_through = 100;
            let decision = budget.update(live, at);
            assert_eq!(decision.stalled, generation == 3);
            budget.allocate(budget.total_rate, at);
        }
        assert_eq!(budget.effective_rate, 0.0);
        assert_eq!(budget.stall_recovery.watermark, 101);
        now + Duration::from_millis(300)
    }

    fn busy_recovery_sample(at: Instant, generation: u64) -> RaftIoSample {
        let mut io = sample(at, generation, 100);
        io.submitted_through = 100 + generation;
        io.completed_through = io.submitted_through - 1;
        io.queued_units = 1;
        io.queued_bytes = if generation % 2 == 0 {
            16 * 1024
        } else {
            32 * 1024
        };
        io.oldest_age = Duration::from_micros(100);
        io.active_persist_age = Duration::from_micros(100);
        io
    }

    fn periodic_window(
        budget: &mut Budget,
        now: Instant,
        second: u64,
        utilization: f64,
    ) -> IoDecision {
        seed_feedback_demand(budget, utilization, 0.4);
        let mut decision = IoDecision::default();
        for tick in 1..=10 {
            let at = now + Duration::from_millis((second - 1) * 1_000 + tick * 100);
            decision = budget.update(periodic_sample(at, (second - 1) * 10 + tick, second), at);
        }
        decision
    }

    #[test]
    fn test_memory_protection_preserves_earned_guarantee_and_closes_elastic() {
        let at = Instant::now();
        let mut budget = Budget::new(config(), at);
        budget.set_active(1, true, at);
        budget.set_active(2, true, at);
        let now = at + Duration::from_millis(100);
        budget.refill(now);
        let earned = budget.tenants[&1].guarantee.tokens;
        assert!(earned >= 10.0);
        budget.protect_memory(true, now);
        budget.allocate(1_000.0, now);
        assert_eq!(budget.tenants[&1].guarantee.tokens, earned);
        assert_eq!(budget.effective_rate, 0.0);
        assert!(budget.guarantee_candidate(1, 10, true).is_some());
        assert!(budget.charge(1, 10, true).is_some());
        assert!(!budget.elastic_eligible(2, 100));
        assert!(budget.charge(2, 100, false).is_none());
        budget.protect_memory(false, now);
        budget.allocate(1_000.0, now);
        assert!(budget.effective_rate > 0.0);
        assert_eq!(budget.elastic.tokens, 0.0);
    }

    #[test]
    fn test_smooth_memory_cut_keeps_private_credit_and_real_debt() {
        let at = Instant::now();
        let mut budget = Budget::new(config(), at);
        budget.set_active(1, true, at);
        budget.set_active(2, true, at);
        let now = at + Duration::from_millis(100);
        budget.refill(now);
        for _ in 0..3 {
            assert!(budget.charge(1, 10, true).is_some());
        }
        let owed = budget.tenants[&1].guarantee.tokens;
        let earned = budget.tenants[&2].guarantee.tokens;
        assert!(owed < 0.0);
        assert!(earned > 0.0);
        budget.reset_elastic_credit(now);
        budget.allocate(800.0, now);
        assert_eq!(budget.tenants[&1].guarantee.tokens, owed);
        assert_eq!(budget.tenants[&2].guarantee.tokens, earned);
        assert!(budget.charge(2, 10, true).is_some());
        assert!(!budget.elastic_eligible(1, 100));
    }

    #[test]
    fn test_stale_subwindow_discards_exploration_history() {
        let now = Instant::now();
        let mut budget = Budget::new(config(), now);
        budget.set_active(1, true, now);
        for second in 1..=4 {
            periodic_window(&mut budget, now, second, 0.99);
        }
        assert_eq!(budget.exploration.len(), 4);
        let at = now + Duration::from_millis(4100);
        let mut stale = sample(at, 41, 100);
        stale.observed_at = at - Duration::from_secs(1);
        assert!(!budget.update(stale, at).exploration_ready);
        assert_eq!(budget.exploration.len(), 0);
    }

    #[test]
    fn test_periodic_budget_demand_can_probe_without_io_backlog() {
        let now = Instant::now();
        let mut budget = Budget::new(config(), now);
        budget.set_active(1, true, now);
        let mut decision = IoDecision::default();
        for second in 1..=6 {
            decision = periodic_window(&mut budget, now, second, 0.99);
            if second < 6 {
                assert!(!decision.probe_ready);
            }
        }
        assert_eq!(decision.health, Health::Hold);
        assert!(decision.probe_safe);
        assert!(decision.probe_binding);
        assert!(decision.probe_ready);
        assert!(!decision.binding);
        assert!(!decision.recover);
        assert!(!decision.cut);
        assert!(!decision.safety_recoverable);
        assert!(!decision.queue_stable);
        assert!(
            !budget
                .last_decision(now + Duration::from_secs(6))
                .probe_ready
        );
    }

    #[test]
    fn test_probe_requires_sustained_budget_binding() {
        let now = Instant::now();
        let mut budget = Budget::new(config(), now);
        budget.set_active(1, true, now);
        for second in 1..=8 {
            let decision = periodic_window(&mut budget, now, second, 0.94);
            assert!(decision.probe_safe);
            assert!(!decision.binding);
            assert!(!decision.probe_binding);
            assert!(!decision.probe_ready);
        }
        assert_eq!(budget.demand_windows, 0);
        assert_eq!(budget.probe_demand_windows, 0);
    }

    #[test]
    fn test_alternating_partition_wait_preserves_recovery_demand() {
        let now = Instant::now();
        let mut budget = Budget::new(config(), now);
        budget.set_active(1, true, now);
        for second in 1..=6 {
            let start = now + Duration::from_secs(second - 1);
            budget.pending_backlog(true, false, start);
            seed_feedback_demand(&mut budget, 0.6, 0.0);
            let mut decision = IoDecision::default();
            for tick in 1..=10 {
                let at = start + Duration::from_millis(tick * 100);
                if tick == 4 {
                    budget.pending_backlog(false, true, at);
                } else if tick == 9 {
                    budget.pending_backlog(false, false, at);
                }
                decision = budget.update(sample(at, (second - 1) * 10 + tick, 100), at);
            }
            assert!((budget.window_backlog_ratio - 0.4).abs() < 1e-9);
            assert!((budget.window_private_backlog_ratio - 0.5).abs() < 1e-9);
            assert!((budget.window_partition_backlog_ratio - 0.9).abs() < 1e-9);
            assert!(!decision.probe_binding);
            assert!(!decision.probe_ready);
            assert!(decision.partition_binding);
            assert_eq!(decision.partition_probe_ready, second == 6);
        }
        let at = now + Duration::from_secs(6);
        assert!(!budget.last_decision(at).partition_probe_ready);

        // New physical pressure revokes health immediately, including the
        // alternative demand gate. An old healthy window cannot authorize it.
        let at = at + Duration::from_millis(100);
        let mut pressured = sample(at, 61, 100);
        pressured.oldest_age = Duration::from_millis(20);
        pressured.submitted_through = 101;
        let decision = budget.update(pressured, at);
        assert!(!decision.probe_safe);
        assert!(!decision.partition_probe_ready);
        assert_eq!(budget.partition_demand_windows, 0);
    }

    #[test]
    fn test_overlapping_partition_wait_is_counted_once() {
        let now = Instant::now();
        let mut budget = Budget::new(config(), now);
        budget.set_active(1, true, now);
        for second in 1..=8 {
            let start = now + Duration::from_secs(second - 1);
            budget.pending_backlog(true, true, start);
            budget.pending_backlog(false, false, start + Duration::from_millis(200));
            let mut decision = IoDecision::default();
            for tick in 1..=10 {
                let at = start + Duration::from_millis(tick * 100);
                decision = budget.update(sample(at, (second - 1) * 10 + tick, 100), at);
            }
            assert!((budget.window_partition_backlog_ratio - 0.2).abs() < 1e-9);
            assert!(!decision.partition_binding);
            assert!(!decision.partition_probe_ready);
        }
    }

    #[test]
    fn test_material_raft_queue_growth_resets_probe_health() {
        let now = Instant::now();
        let mut budget = Budget::new(config(), now);
        budget.set_active(1, true, now);
        for second in 1..=5 {
            assert!(periodic_window(&mut budget, now, second, 0.99).probe_safe);
        }
        let at = now + Duration::from_secs(5) + Duration::from_millis(100);
        let mut growing = sample(at, 51, 100);
        growing.queued_bytes = 512 * 1024;
        let decision = budget.update(growing, at);
        assert!(!decision.probe_safe);
        assert!(!decision.probe_ready);
        assert!(!decision.safety_recoverable);
        assert_eq!(budget.probe_demand_windows, 0);
        assert!(budget.probe_healthy_since.is_none());
    }

    #[test]
    fn test_sparse_or_stale_raft_feedback_cannot_complete_probe() {
        let now = Instant::now();
        let mut budget = Budget::new(config(), now);
        budget.set_active(1, true, now);
        for second in 1..=5 {
            assert!(periodic_window(&mut budget, now, second, 0.99).probe_safe);
        }
        seed_feedback_demand(&mut budget, 0.99, 0.4);
        let mut decision = IoDecision::default();
        for tick in 1..=10 {
            let at = now + Duration::from_millis(5_000 + tick * 100);
            let mut sparse = periodic_sample(at, 50 + tick, 6);
            sparse.persist.count = 1;
            decision = budget.update(sparse, at);
        }
        assert!(!decision.probe_safe);
        assert!(!decision.probe_ready);
        assert_eq!(budget.probe_demand_windows, 0);

        let mut budget = Budget::new(config(), now);
        budget.set_active(1, true, now);
        for second in 1..=5 {
            periodic_window(&mut budget, now, second, 0.99);
        }
        let at = now + Duration::from_millis(5_600);
        let mut stale = periodic_sample(at, 51, 6);
        stale.observed_at = now + Duration::from_secs(5);
        let decision = budget.update(stale, at);
        assert!(!decision.probe_safe);
        assert!(!decision.probe_ready);
        assert_eq!(budget.probe_demand_windows, 0);
        assert!(budget.probe_healthy_since.is_none());
    }

    #[test]
    fn test_credit_observation_separates_guarantee_debt_from_shared_credit() {
        let now = Instant::now();
        let mut budget = Budget::new(config(), now);
        budget.set_active(3, true, now);
        budget.refill(now + Duration::from_millis(100));
        let mut snapshot = QueueSnapshot {
            state: QueueState::Ready,
            inflight_count: 0,
            inflight_bytes: 0,
            tenant_inflight: 0,
            guarantee_tokens: f64::NAN,
            tenant_elastic_tokens: f64::NAN,
            store_tokens: f64::NAN,
            store_elastic_tokens: f64::NAN,
            credit_wait: None,
        };
        budget.observe_queue_credit(3, 10, true, &mut snapshot);
        assert_eq!(snapshot.state, QueueState::ReadyGuarantee);
        let tenant = budget.tenants.get_mut(&3).unwrap();
        tenant.guarantee.tokens = -10.0;
        tenant.elastic.tokens = 0.0;
        let store_credit = budget.normal_total.tokens;
        let elastic_credit = budget.elastic.tokens;
        budget.observe_queue_credit(3, 10, true, &mut snapshot);
        assert_eq!(snapshot.state, QueueState::TenantGuaranteeDebt);
        assert!(snapshot.store_tokens >= 10.0 && snapshot.store_elastic_tokens >= 10.0);
        assert_eq!(budget.normal_total.tokens, store_credit);
        assert_eq!(budget.elastic.tokens, elastic_credit);
        assert_eq!(budget.tenants[&3].elastic.tokens, 0.0);

        // Commands larger than the protected limit still diagnose the shared
        // elastic ledgers independently of private guarantee debt.
        budget.tenants.get_mut(&3).unwrap().guarantee.tokens = 0.0;
        budget.observe_queue_credit(3, 11, true, &mut snapshot);
        assert_eq!(snapshot.state, QueueState::TenantElasticCredit);
        budget.tenants.get_mut(&3).unwrap().elastic.tokens = 20.0;
        budget.elastic.tokens = 0.0;
        budget.observe_queue_credit(3, 11, true, &mut snapshot);
        assert_eq!(snapshot.state, QueueState::StoreElasticCredit);
        budget.normal_total.tokens = 0.0;
        budget.observe_queue_credit(3, 11, true, &mut snapshot);
        assert_eq!(snapshot.state, QueueState::StoreTotalCredit);
    }

    #[test]
    fn test_equal_guarantee_uses_one_rate_and_idle_grace() {
        let now = Instant::now();
        let mut budget = Budget::new(config(), now);
        budget.allocate(2_000.0, now);
        budget.set_active(1, true, now);
        budget.set_active(2, true, now);
        assert_eq!(budget.active_set_epoch(), 2);
        assert_eq!(budget.active_count(), 2);
        assert_eq!(budget.guaranteed_rate(), 400.0);
        assert_eq!(budget.effective_rate, 1_600.0);
        assert_eq!(budget.tenants[&1].guarantee.rate, 200.0);
        assert_eq!(budget.tenants[&2].guarantee.rate, 200.0);

        budget.allocate(150.0, now);
        assert_eq!(budget.guaranteed_rate(), 150.0);
        assert_eq!(budget.tenants[&1].guarantee.rate, 75.0);
        assert_eq!(budget.tenants[&2].guarantee.rate, 75.0);
        assert_eq!(budget.effective_rate, 0.0);
        budget.set_active(2, false, now);
        assert_eq!(budget.active_set_epoch(), 3);
        budget.allocate(150.0, now + Duration::from_millis(500));
        assert_eq!(budget.active_count(), 2);
        budget.allocate(150.0, now + Duration::from_secs(2));
        assert_eq!(budget.active_set_epoch(), 3);
        assert_eq!(budget.active_count(), 1);
        assert_eq!(budget.guaranteed_rate(), 150.0);
        assert_eq!(budget.shortfall, 50.0);
    }

    #[test]
    fn test_wider_guarantee_burst_does_not_expand_elastic_credit() {
        let now = Instant::now();
        let mut cfg = config();
        cfg.guard_cost = 1.0;
        cfg.guarantee_burst = Duration::from_millis(50);
        cfg.elastic_burst = Duration::from_millis(20);
        cfg.debt = Duration::ZERO;
        let mut budget = Budget::new(cfg, now);
        budget.allocate(2_000.0, now);
        budget.set_active(1, true, now);
        budget.set_active(2, true, now);

        assert_eq!(budget.tenants[&1].guarantee.capacity, 10.0);
        assert_eq!(budget.tenants[&2].guarantee.capacity, 10.0);
        assert_eq!(budget.elastic.capacity, 32.0);
        assert_eq!(budget.tenants[&1].elastic.capacity, 32.0);
        assert_eq!(budget.normal_total.capacity, 53.0);

        budget.refill(now + Duration::from_millis(100));
        let elastic = budget.charge(1, 32, false).unwrap();
        assert_eq!(elastic.guarantee, 0.0);
        assert_eq!(elastic.elastic, 32.0);
        assert!(budget.charge(1, 2, false).is_none());
        assert_eq!(budget.protected_credit(), 20.0);
        assert!(budget.charge(2, 1, true).is_some());
    }

    #[test]
    fn test_short_idle_preserves_earned_private_credit_without_refilling_elastic() {
        let now = Instant::now();
        let mut budget = Budget::new(config(), now);
        budget.set_active(1, true, now);
        let at = now + Duration::from_millis(100);
        budget.refill(at);
        budget.charge(1, 10, true).unwrap();
        let private = budget.tenants[&1].guarantee.tokens;
        let total = budget.total_tokens();

        // Empty request queues must not turn every command into a cold start.
        // Reactivation preserves earned credit; it never mints a new burst.
        for _ in 0..1_000 {
            budget.set_active(1, false, at);
            assert_eq!(budget.tenants[&1].guarantee.tokens, private);
            assert_eq!(budget.tenants[&1].elastic.tokens, 0.0);
            budget.set_active(1, true, at);
        }
        assert_eq!(budget.total_tokens(), total);
        assert_eq!(budget.tenants[&1].guarantee.tokens, private);
        assert!(budget.guarantee_candidate(1, 10, true).is_some());
        assert_eq!(budget.wait(1, 10, true), Some(Duration::ZERO));
        let charge = budget.charge(1, 10, true).unwrap();
        assert_eq!(charge.guarantee, 10.0);
        assert_eq!(charge.elastic, 0.0);
        assert_eq!(budget.total_tokens(), total - 10.0);
    }

    #[test]
    fn test_idle_private_credit_is_reserved_from_elastic_until_grace_expires() {
        let now = Instant::now();
        let mut budget = Budget::new(config(), now);
        budget.set_active(1, true, now);
        budget.set_active(2, true, now);
        let at = now + Duration::from_millis(100);
        budget.refill(at);
        let reserved = budget.protected_credit();
        budget.set_active(1, false, at);
        assert_eq!(budget.protected_credit(), reserved);
        assert!(!budget.total_can_grant(budget.total_tokens() - reserved + 1.0, false));

        budget.set_active(1, true, at + Duration::from_millis(1));
        assert!(budget.charge(1, 10, true).is_some());
        budget.set_active(1, false, at + Duration::from_millis(1));
        let expired = at + Duration::from_millis(1) + IDLE_GRACE;
        budget.allocate(budget.total_rate, expired);
        assert!(!budget.tenants.contains_key(&1));
        assert_eq!(budget.active_count(), 1);
        assert_eq!(budget.idle_guarantee_expired_cost, 20.0);
    }

    #[test]
    fn test_reactivation_after_grace_can_borrow_bounded_guarantee() {
        let now = Instant::now();
        let mut budget = Budget::new(config(), now);
        budget.set_active(1, true, now);
        let at = now + Duration::from_millis(100);
        budget.refill(at);
        budget.set_active(1, false, at);
        // No feedback allocation occurs between expiry and reactivation.
        let expired = at + IDLE_GRACE;
        budget.set_active(1, true, expired);
        assert_eq!(budget.tenants[&1].guarantee.tokens, 0.0);
        assert_eq!(budget.tenants[&1].elastic.tokens, 0.0);
        assert!(budget.guarantee_candidate(1, 10, true).is_some());
        assert!(budget.charge(1, 10, true).is_some());
        assert_eq!(budget.tenants[&1].guarantee.tokens, -10.0);
        // The aggregate Store bucket still has credit from the previous
        // active epoch; only this reactivated tenant borrows here.
        assert_eq!(budget.store_total_debt(), 0.0);
        assert_eq!(budget.protected_debt_cost(), 10.0);
        assert!(budget.charge(1, 10, false).is_none());
        assert_eq!(budget.idle_guarantee_expired_cost, 20.0);
    }

    #[test]
    fn test_protected_debt_bridges_one_empty_guarantee_window() {
        let now = Instant::now();
        let mut budget = Budget::new(config(), now);
        budget.set_active(1, true, now);

        assert_eq!(
            budget.tenant_guarantee_debt_limit(&budget.tenants[&1]),
            10.0
        );
        assert_eq!(budget.store_guarantee_debt_limit(), 10.0);
        let charge = budget.charge(1, 10, true).unwrap();
        assert_eq!(budget.tenants[&1].guarantee.tokens, -10.0);
        assert_eq!(budget.store_total_debt(), 10.0);
        assert_eq!(budget.protected_debt_grants(), 1);
        assert_eq!(budget.protected_debt_cost(), 10.0);
        assert!(budget.guarantee_candidate(1, 10, true).is_none());
        assert_eq!(budget.wait(1, 10, true), Some(Duration::from_millis(50)));

        // Unstarted work returns both views of the borrowed credit exactly.
        budget.refund(1, charge, true);
        assert_eq!(budget.tenants[&1].guarantee.tokens, 0.0);
        assert_eq!(budget.store_total_debt(), 0.0);
    }

    #[test]
    fn test_backlogged_tenant_cannot_borrow_future_guarantee() {
        let now = Instant::now();
        let mut budget = Budget::new(config(), now);
        budget.set_active(1, true, now);

        assert!(budget.guarantee_candidate(1, 10, true).is_some());
        assert!(budget.guarantee_candidate(1, 10, false).is_none());
        assert!(
            budget
                .wait(1, 10, false)
                .is_some_and(|wait| !wait.is_zero())
        );
        assert_eq!(budget.protected_debt_grants(), 0);
    }

    #[test]
    fn test_protected_debt_repaid_before_elastic_borrowing() {
        let now = Instant::now();
        let mut budget = Budget::new(config(), now);
        budget.set_active(1, true, now);
        budget.charge(1, 10, true).unwrap();

        // Store credit recovers faster than this tenant's private share. The
        // tenant cannot switch to elastic while its guarantee is still owed.
        budget.refill(now + Duration::from_millis(20));
        assert!(budget.normal_total.tokens >= 11.0);
        assert!(budget.tenants[&1].guarantee.tokens < 0.0);
        assert!(budget.charge(1, 11, false).is_none());

        budget.refill(now + Duration::from_millis(50));
        assert_eq!(budget.tenants[&1].guarantee.tokens, 0.0);
        assert!(budget.charge(1, 11, false).is_some());
    }

    #[test]
    fn test_each_active_tenant_can_use_an_independent_guarantee_debt() {
        let now = Instant::now();
        let mut budget = Budget::new(config(), now);
        budget.set_active(1, true, now);
        budget.set_active(2, true, now);

        assert_eq!(budget.store_guarantee_debt_limit(), 20.0);
        assert!(budget.charge(1, 10, true).is_some());
        assert!(budget.charge(2, 10, true).is_some());
        assert_eq!(budget.store_total_debt(), 20.0);
        assert!(budget.charge(1, 1, true).is_none());
        assert!(budget.charge(2, 1, true).is_none());
    }

    #[test]
    fn test_reopening_does_not_create_new_guarantee_debt() {
        let now = Instant::now();
        let mut budget = Budget::new(config(), now);
        budget.set_active(1, true, now);
        budget.refill(now + Duration::from_millis(100));
        budget.normal_total.tokens = 0.0;
        budget.reopening = true;

        assert!(budget.tenants[&1].guarantee.tokens >= 10.0);
        assert!(budget.guarantee_candidate(1, 10, true).is_none());
        assert_eq!(budget.wait(1, 10, true), Some(Duration::from_millis(5)));
        assert!(budget.charge(1, 10, true).is_none());
        assert_eq!(budget.store_total_debt(), 0.0);
    }

    #[test]
    fn test_regulated_budget_clips_idle_private_credit_without_clearing_debt() {
        let now = Instant::now();
        let mut budget = Budget::new(config(), now);
        budget.set_active(1, true, now);
        let at = now + Duration::from_millis(100);
        budget.refill(at);
        budget.set_active(1, false, at);
        budget.allocate(50.0, at);
        assert_eq!(budget.tenants[&1].guarantee.capacity, 10.0);
        assert_eq!(budget.tenants[&1].guarantee.tokens, 10.0);
        assert_eq!(budget.idle_guarantee_clipped_cost, 10.0);

        budget.tenants.get_mut(&1).unwrap().elastic.tokens = -5.0;
        budget.set_active(1, true, at);
        assert_eq!(budget.tenants[&1].elastic.tokens, -5.0);
        budget.set_active(1, false, at);
        budget.allocate(0.0, at);
        assert_eq!(budget.tenants[&1].guarantee.tokens, 0.0);
        assert_eq!(budget.tenants[&1].elastic.tokens, -5.0);
        assert_eq!(budget.idle_guarantee_clipped_cost, 20.0);
    }

    #[test]
    fn test_private_grant_remains_available_after_elastic_debt() {
        let now = Instant::now();
        let mut budget = Budget::new(config(), now);
        budget.allocate(1_500.0, now);
        budget.set_active(1, true, now);
        budget.set_active(2, true, now);
        let at = now + Duration::from_millis(100);
        budget.refill(at);
        let offender = budget.charge(2, 100, false).unwrap();
        assert!(offender.elastic > 0.0);
        assert!(budget.guarantee_candidate(1, 10, true).is_some());
        let victim = budget.charge(1, 10, true).unwrap();
        assert_eq!(victim.guarantee, 10.0);
        assert_eq!(victim.elastic, 0.0);
        budget.refund(1, victim, true);
        assert_eq!(budget.tenants[&1].guarantee.tokens, 20.0);
    }

    #[test]
    fn test_elastic_debt_cannot_overdraw_store_total_before_private_refill() {
        let now = Instant::now();
        let mut budget = Budget::new(config(), now);
        budget.allocate(2_000.0, now);
        budget.set_active(2, true, now);
        let at = now + Duration::from_millis(105);
        budget.refill(at);
        let canceled = budget.charge(2, 100, false).unwrap();
        budget.refill(at + Duration::from_millis(50));
        budget.charge(2, 10, true).unwrap();
        budget.charge(2, 10, true).unwrap();
        budget.refund(2, canceled, true);
        assert_eq!(budget.tenants[&2].guarantee.tokens, 0.0);
        assert_eq!(budget.total_tokens(), budget.normal_total.capacity);

        // Elastic buckets could borrow 300 cost, but the aggregate Store
        // burst holds only 210. Borrowing there would block the victim's
        // newly accumulated private credit.
        assert!(
            budget.tenants[&2]
                .elastic
                .required(300.0, budget.config.debt)
                .is_some()
        );
        assert!(budget.charge(2, 300, false).is_none());
        budget.set_active(1, true, at + Duration::from_millis(50));
        budget.refill(at + Duration::from_millis(100));
        assert!(budget.guarantee_candidate(1, 10, true).is_some());
        assert!(budget.charge(1, 10, true).is_some());
    }

    #[test]
    fn test_many_tenants_cannot_release_the_sum_of_guard_credit_at_once() {
        let now = Instant::now();
        let mut cfg = config();
        cfg.initial_rate = 1_000.0;
        cfg.guarantee_rate = 20.0;
        let mut budget = Budget::new(cfg, now);
        budget.allocate(1_000.0, now);
        for id in 0..100 {
            budget.set_active(id, true, now);
        }
        assert_eq!(budget.guaranteed_rate(), 1_000.0);
        budget.refill(now + Duration::from_secs(1));
        let mut admitted = 0.0;
        for id in 0..100 {
            if let Some(charge) = budget.charge(id, 10, true) {
                admitted += charge.guarantee;
            }
        }
        assert_eq!(admitted, 210.0);
        assert_eq!(budget.total_tokens(), -100.0);
        assert!(admitted <= 1_000.0 * 0.1 + 10.0 + budget.store_guarantee_debt_limit());
    }

    #[test]
    fn test_one_tenant_can_borrow_all_idle_elastic_capacity() {
        let now = Instant::now();
        let mut cfg = config();
        cfg.debt = Duration::ZERO;
        let mut budget = Budget::new(cfg, now);
        budget.allocate(2_000.0, now);
        budget.set_active(1, true, now);
        budget.set_active(2, true, now);
        assert_eq!(budget.effective_rate, 1_600.0);
        assert_eq!(budget.tenants[&1].elastic.rate, 1_600.0);
        assert_eq!(budget.tenants[&2].elastic.rate, 1_600.0);

        budget.refill(now + Duration::from_millis(100));
        let borrower = budget.charge(1, 150, false).unwrap();
        assert_eq!(borrower.elastic, 150.0);
        assert_eq!(budget.elastic.tokens, 10.0);
        assert!(budget.charge(2, 50, false).is_none());
    }

    #[test]
    fn test_large_legal_command_probes_once_and_repayment_uses_idle_refill() {
        let now = Instant::now();
        let mut cfg = config();
        cfg.initial_rate = 100.0 * 1_048_576.0;
        cfg.guarantee_rate = 20.0 * 1_048_576.0;
        cfg.guard_cost = 64.0 * 1_024.0;
        cfg.guarantee_burst = Duration::from_millis(20);
        cfg.elastic_burst = Duration::from_millis(20);
        cfg.debt = Duration::from_millis(20);
        cfg.max_command_cost = 8 * 1_048_576;
        let mut budget = Budget::new(cfg, now);
        budget.allocate(100.0 * 1_048_576.0, now);
        budget.set_active(1, true, now);
        let large = 5 * 1_048_576;
        assert!(!budget.normal_envelope_fits(1, large));
        budget.last_decision = IoDecision {
            health: Health::Healthy,
            old_work_retired: true,
            ..IoDecision::default()
        };
        budget.last_decision_at = Some(now);
        let charge = budget.charge_probe(1, large, now).unwrap();
        assert_eq!(charge.probe, large as f64);
        assert!(!budget.probe_eligible(1, large, now));
        budget.refill(now + Duration::from_millis(20));
        assert_eq!(budget.probe_debt(), large as f64);
        budget.refill(now + Duration::from_millis(100));
        assert_eq!(budget.probe_debt(), 0.0);
        assert!(budget.probe_outstanding());
        budget.complete_probe(charge, true, now + Duration::from_millis(100));
        assert!(!budget.probe_outstanding());
        assert!(!budget.probe_eligible(1, large, now + Duration::from_millis(100)));
        budget.last_decision_at = Some(now + PROBE_INTERVAL);
        assert!(budget.probe_eligible(1, large, now + PROBE_INTERVAL));
    }

    #[test]
    fn test_elastic_head_that_cannot_fit_after_private_reserve_uses_probe() {
        let now = Instant::now();
        let mut cfg = config();
        cfg.initial_rate = 100.0 * 1_048_576.0;
        cfg.guarantee_rate = 20.0 * 1_048_576.0;
        cfg.guard_cost = 64.0 * 1_024.0;
        cfg.guarantee_burst = Duration::from_millis(20);
        cfg.elastic_burst = Duration::from_millis(20);
        cfg.debt = Duration::from_millis(20);
        cfg.max_command_cost = 8 * 1_048_576;
        let mut budget = Budget::new(cfg, now);
        budget.allocate(100.0 * 1_048_576.0, now);
        budget.set_active(1, true, now);
        let at = prime_idle_probe(&mut budget, now);
        budget.refill(at);
        let cost = 2 * 1_048_576;
        assert!(
            budget.tenants[&1]
                .elastic
                .required(cost as f64, budget.config.debt)
                .is_some()
        );
        assert!(!budget.normal_envelope_fits(1, cost));
        assert!(budget.probe_eligible(1, cost, at));
        assert_eq!(budget.charge_probe(1, cost, at).unwrap().probe, cost as f64);
    }

    #[test]
    fn test_unstarted_probe_and_mode_pause_do_not_mint_credit() {
        let now = Instant::now();
        let mut budget = Budget::new(config(), now);
        budget.allocate(100.0, now);
        budget.set_active(1, true, now);
        budget.last_decision = IoDecision {
            health: Health::Healthy,
            old_work_retired: true,
            ..IoDecision::default()
        };
        budget.last_decision_at = Some(now);
        let charge = budget.charge_probe(1, 100, now).unwrap();
        budget.pause(now + Duration::from_secs(10));
        budget.reset_positive(now + Duration::from_secs(10));
        assert_eq!(budget.probe_debt(), 100.0);
        assert_eq!(budget.total_tokens(), 0.0);
        budget.complete_probe(charge, false, now + Duration::from_secs(10));
        assert_eq!(budget.probe_debt(), 0.0);
        assert_eq!(budget.total_tokens(), 0.0);
    }

    #[test]
    fn test_io_feedback_proposes_cut_without_changing_store_rate() {
        let now = Instant::now();
        let mut budget = Budget::new(config(), now);
        budget.allocate(2_000.0, now);
        budget.set_active(1, true, now);
        budget.pending_backlog(true, false, now);
        let mut last = IoDecision::default();
        for i in 1..=30 {
            let at = now + Duration::from_millis(100 * i);
            last = budget.update(sample(at, i, 2_000), at);
            if i < 30 {
                assert!(!last.cut);
            }
        }
        assert!(last.cut);
        assert_eq!(last.health, Health::Pressured);
        assert_eq!(budget.total_rate, 2_000.0);
        assert!(!budget.last_decision(now + Duration::from_secs(3)).cut);
    }

    #[test]
    fn test_two_window_raft_spike_does_not_cut_or_join_later_pressure() {
        let now = Instant::now();
        let mut budget = Budget::new(config(), now);
        budget.set_active(1, true, now);
        budget.pending_backlog(true, false, now);
        // A burst spanning two windows must clear without changing R. New
        // sustained pressure starts its own confirmation sequence.
        for second in 1..=6 {
            let at = now + WINDOW * second;
            let micros = if second == 3 { 100 } else { 2_000 };
            let decision = budget.update(sample(at, second.into(), micros), at);
            assert_eq!(decision.cut, second == 6);
            if second == 3 {
                assert_eq!(budget.high_windows, 0);
            }
        }
    }

    #[test]
    fn test_rounded_p99_is_hold_and_confirmed_pressure_cuts_in_three_windows() {
        let now = Instant::now();
        let mut budget = Budget::new(config(), now);
        budget.set_active(1, true, now);
        budget.pending_backlog(true, false, now);
        for second in 1..=6 {
            let at = now + WINDOW * second;
            let micros = if second <= 3 { 950 } else { 1_100 };
            let mut io = sample(at, second.into(), micros);
            if second <= 3 {
                let source = kvengine::write_pressure::RaftIoFeedback::default();
                for _ in 0..200 {
                    source.finish_persist(Duration::from_micros(950), 512 * 1024);
                }
                source.finish_persist(Duration::from_micros(2_000), 512 * 1024);
                io.persist = source
                    .sample(Instant::now() + Duration::from_millis(101))
                    .persist;
            }
            let decision = budget.update(io, at);
            assert_eq!(decision.cut, second == 6);
            if second <= 3 {
                assert_eq!(decision.health, Health::Hold);
                assert_eq!(budget.high_windows, 0);
                assert!(budget.decision_persist > 0.001);
                assert!(budget.decision_persist_pressure_signal < 0.001);
                assert!(!decision.probe_safe);
            }
        }
    }

    #[test]
    fn test_missing_raft_window_resets_pressure_confirmation() {
        let now = Instant::now();
        let mut budget = Budget::new(config(), now);
        budget.set_active(1, true, now);
        budget.pending_backlog(true, false, now);
        for second in [1_u32, 2, 4, 5, 6] {
            let at = now + WINDOW * second;
            let decision = budget.update(sample(at, second.into(), 2_000), at);
            assert_eq!(decision.cut, second == 6);
            if second == 4 {
                assert_eq!(budget.high_windows, 1);
            }
        }
    }

    #[test]
    fn test_action_without_new_io_sample_uses_last_physical_watermark() {
        let now = Instant::now();
        let mut budget = Budget::new(config(), now);
        budget.allocate(2_000.0, now);
        budget.set_active(1, true, now);
        let mut before = sample(now + WINDOW, 1, 100);
        before.submitted_through = 130;
        budget.update(before, now + WINDOW);
        budget.record_action(None, now + WINDOW);
        assert_eq!(budget.action_watermark, 130);

        let mut pending = sample(now + WINDOW * 2, 2, 100);
        pending.submitted_through = 140;
        pending.completed_through = 100;
        assert!(!budget.update(pending, now + WINDOW * 2).old_work_retired);

        let mut retired = sample(now + WINDOW * 3, 3, 100);
        retired.submitted_through = 140;
        retired.completed_through = 130;
        assert!(budget.update(retired, now + WINDOW * 3).old_work_retired);
    }

    #[test]
    fn test_guarantee_only_cut_requires_new_post_action_private_backlog() {
        let now = Instant::now();
        let mut budget = Budget::new(config(), now);
        budget.allocate(150.0, now);
        budget.set_active(1, true, now);
        budget.set_active(2, true, now);
        budget.allocate(150.0, now);
        budget.record_action(None, now);
        assert_eq!(budget.effective_rate, 0.0);
        budget.pending_backlog(false, true, now);
        let mut last = IoDecision::default();
        for i in 1..=30 {
            let at = now + Duration::from_millis(100 * i);
            budget.refill(at);
            if budget.guarantee_candidate(1, 5, true).is_some() {
                budget.charge(1, 5, true).unwrap();
            }
            last = budget.update(sample(at, i, 2_000), at);
        }
        assert!(last.guarantee_overload);
        assert!(last.cut);
    }

    #[test]
    fn test_raft_queue_growth_blocks_io_and_safety_recovery() {
        let now = Instant::now();
        let mut budget = Budget::new(config(), now);
        budget.allocate(2_000.0, now);
        budget.set_active(1, true, now);
        assert!(!budget.last_decision(now).queue_stable);
        let first = budget.update(sample(now + WINDOW, 1, 100), now + WINDOW);
        assert_eq!(first.health, Health::Healthy);
        assert!(first.safety_recoverable);
        assert!(first.queue_stable);

        let at = now + WINDOW + Duration::from_millis(100);
        let mut growing = sample(at, 2, 100);
        growing.queued_bytes = 4_096;
        let partial = budget.update(growing, at);
        assert_eq!(partial.health, Health::Hold);
        assert!(!partial.safety_recoverable);
        assert!(!partial.queue_stable);

        let mut full = partial;
        for i in 3..=11 {
            let at = now + Duration::from_millis(1_000 + 100 * (i - 1));
            let mut growing = sample(at, i, 100);
            growing.queued_bytes = 4_096;
            full = budget.update(growing, at);
        }
        assert_eq!(full.health, Health::Hold);
        assert!(!full.safety_recoverable);
        assert!(!full.queue_stable);
        assert!(
            !budget
                .last_decision(now + Duration::from_secs(3))
                .queue_stable
        );
    }

    #[test]
    fn test_live_stall_revokes_healthy_feedback_before_lane_gate() {
        let now = Instant::now();
        let mut budget = Budget::new(config(), now);
        budget.allocate(2_000.0, now);
        budget.set_active(1, true, now);
        let first = budget.update(sample(now + WINDOW, 1, 100), now + WINDOW);
        assert_eq!(first.health, Health::Healthy);

        let at = now + WINDOW + Duration::from_millis(100);
        let mut stalled = sample(at, 2, 100);
        stalled.oldest_age = Duration::from_millis(11);
        let decision = budget.update(stalled, at);
        assert_eq!(decision.health, Health::Hold);
        assert!(!decision.safety_recoverable);
        assert!(!decision.stalled);
        assert!(budget.healthy_since.is_none());
    }

    #[test]
    fn test_small_busy_queue_reopens_current_rate_without_minting_credit() {
        let now = Instant::now();
        let mut cfg = config();
        cfg.guarantee_burst = Duration::from_millis(20);
        cfg.elastic_burst = Duration::from_millis(20);
        let mut budget = Budget::new(cfg, now);
        budget.allocate(1_200.0, now);
        budget.set_active(1, true, now);
        budget.set_active(2, true, now);
        enter_stall(&mut budget, now);
        budget.elastic.tokens = -7.0;
        budget.tenants.get_mut(&2).unwrap().elastic.tokens = -7.0;

        // The queue alternates between small ordinary batches while new
        // victim work continuously retires. Its 1 KiB growth resets for R
        // recovery must not keep the existing elastic partition closed.
        for tick in 4..=14 {
            let at = now + Duration::from_millis(100 * tick);
            let decision = budget.update(busy_recovery_sample(at, tick), at);
            assert!(!decision.probe_safe);
            assert!(!decision.probe_ready);
            assert!(!decision.recover);
            assert!(!decision.safety_recoverable);
            assert_eq!(decision.stalled, tick < 14);
            assert!(budget.healthy_since.is_none());
            assert!(budget.probe_healthy_since.is_none());
            let private = budget.tenants[&1].guarantee.tokens;
            let total = budget.total_tokens();
            budget.allocate(budget.total_rate, at);
            assert_eq!(budget.total_rate, 1_200.0);
            assert!(budget.total_tokens() <= total);
            assert_eq!(budget.tenants[&1].guarantee.tokens, private);
            assert_eq!(budget.elastic.tokens, -7.0);
            assert_eq!(budget.tenants[&2].elastic.tokens, -7.0);
        }
        assert!(budget.reopening());
        assert_eq!(budget.effective_rate, 0.0);
        assert_eq!(budget.stall_recovery.entries, 1);
        assert_eq!(budget.stall_recovery.exits, 0);
        assert_eq!(budget.stall_recovery.resets, [0; 7]);
        assert!(budget.charge(2, 11, false).is_none());
        assert_eq!(budget.charge(1, 10, true).unwrap().guarantee, 10.0);
        let at = now + Duration::from_millis(1_400);
        let total = budget.total_tokens();
        let private = budget.tenants[&1].guarantee.tokens;
        let probe = budget.charge_probe(2, 11, at).unwrap();
        assert_eq!(probe.probe, 11.0);
        assert_eq!(probe.guarantee + probe.elastic, 0.0);
        assert_eq!(budget.total_tokens(), total);
        assert_eq!(budget.tenants[&1].guarantee.tokens, private);
        assert!(!budget.probe_eligible(2, 11, at));
        budget.complete_probe(probe, true, at);
        assert!(budget.reopening());
        assert_eq!(budget.effective_rate, 0.0);
        assert!(!budget.update(busy_recovery_sample(at, 14), at).probe_ready);
        for tick in 15..=16 {
            let at = now + Duration::from_millis(100 * tick);
            budget.update(busy_recovery_sample(at, tick), at);
            let total = budget.total_tokens();
            budget.allocate(budget.total_rate, at);
            assert!(budget.total_tokens() <= total);
            assert_eq!(budget.reopening(), tick < 16);
            assert_eq!(budget.elastic.tokens, -7.0);
            assert_eq!(budget.tenants[&2].elastic.tokens, -7.0);
        }
        assert_eq!(budget.total_rate, 1_200.0);
        assert_eq!(budget.effective_rate, 800.0);
        assert_eq!(budget.stall_recovery.exits, 1);
        assert!((budget.stall_recovery.closed_seconds - 1.3).abs() < 1e-9);
    }

    #[test]
    fn test_stall_reopen_waits_for_entry_physical_and_admission_watermarks() {
        let now = Instant::now();
        let mut budget = Budget::new(config(), now);
        budget.set_active(1, true, now);
        enter_stall(&mut budget, now);
        for tick in 4..=24 {
            let at = now + Duration::from_millis(100 * tick);
            let mut io = busy_recovery_sample(at, tick);
            if tick <= 14 {
                io.completed_through = 100;
            } else {
                budget.stall_grants_drained = false;
            }
            assert!(budget.update(io, at).stalled);
            assert!(budget.stall_recovery.healthy_since.is_none());
            assert_eq!(budget.stall_recovery.blocked, Some(ReopenBlock::OldWork));
        }
        budget.stall_grants_drained = true;
        for tick in 25..=35 {
            let at = now + Duration::from_millis(100 * tick);
            assert_eq!(
                budget.update(busy_recovery_sample(at, tick), at).stalled,
                tick < 35
            );
        }
        assert!(budget.reopening());
        assert_eq!(budget.stall_recovery.exits, 0);
    }

    #[test]
    fn test_unsafe_stall_reopen_evidence_resets_confirmation_with_reason() {
        for expected in [
            ReopenBlock::Stale,
            ReopenBlock::LiveAge,
            ReopenBlock::Queue,
            ReopenBlock::Latency,
            ReopenBlock::OldWork,
        ] {
            let now = Instant::now();
            let mut budget = Budget::new(config(), now);
            budget.set_active(1, true, now);
            enter_stall(&mut budget, now);
            let at = now + Duration::from_millis(400);
            assert!(budget.update(busy_recovery_sample(at, 4), at).stalled);
            assert!(budget.stall_recovery.healthy_since.is_some());
            let at = now + Duration::from_millis(500);
            let mut io = busy_recovery_sample(at, 5);
            match expected {
                ReopenBlock::Stale => io.observed_at = at - FRESHNESS - Duration::from_millis(1),
                ReopenBlock::LiveAge => io.oldest_age = budget.config.stall,
                ReopenBlock::Queue => io.queued_bytes = PROBE_QUEUE_LIVE_BYTES + 1,
                ReopenBlock::Latency => {
                    io.persist = sample(at, 5, 2_000).persist;
                }
                ReopenBlock::OldWork => budget.stall_grants_drained = false,
                _ => unreachable!(),
            }
            assert!(budget.update(io, at).stalled);
            assert!(budget.stall_recovery.healthy_since.is_none());
            assert_eq!(budget.stall_recovery.blocked, Some(expected));
            assert_eq!(budget.stall_recovery.resets[expected as usize], 1);
            assert_eq!(budget.stall_recovery.entries, 1);
            assert_eq!(budget.stall_recovery.exits, 0);
        }
    }

    #[test]
    fn test_nonempty_stall_reopen_requires_new_completion_progress() {
        let now = Instant::now();
        let mut budget = Budget::new(config(), now);
        budget.set_active(1, true, now);
        enter_stall(&mut budget, now);
        for tick in 4..=14 {
            let at = now + Duration::from_millis(100 * tick);
            let mut io = busy_recovery_sample(at, tick);
            io.completed_through = 101;
            assert!(budget.update(io, at).stalled);
        }
        assert_eq!(budget.stall_recovery.blocked, Some(ReopenBlock::NoProgress));
        assert_eq!(
            budget.stall_recovery.resets[ReopenBlock::NoProgress as usize],
            1
        );
    }

    #[test]
    fn test_restart_probe_without_new_io_retries_without_opening_or_free_credit() {
        let now = Instant::now();
        let mut budget = Budget::new(config(), now);
        budget.set_active(1, true, now);
        enter_stall(&mut budget, now);
        for tick in 4..=14 {
            let at = now + Duration::from_millis(100 * tick);
            budget.update(busy_recovery_sample(at, tick), at);
        }
        let at = now + Duration::from_millis(1_400);
        let charge = budget.charge_probe(1, 100, at).unwrap();
        let tokens = budget.total_tokens();
        budget.complete_probe(charge, true, at);
        assert_eq!(budget.probe_debt(), 100.0);
        assert_eq!(budget.total_tokens(), tokens);
        for tick in 15..=17 {
            let at = now + Duration::from_millis(100 * tick);
            let mut idle = sample(at, tick, 100);
            idle.submitted_through = 114;
            idle.completed_through = 114;
            budget.update(idle, at);
            budget.allocate(budget.total_rate, at);
            assert!(budget.reopening());
            assert_eq!(budget.effective_rate, 0.0);
            assert_eq!(budget.stall_recovery.exits, 0);
        }
        let at = now + Duration::from_millis(1_700);
        assert!(budget.probe_eligible(1, 100, at));
        let charge = budget.charge_probe(1, 100, at).unwrap();
        let tokens = budget.total_tokens();
        budget.complete_probe(charge, false, at);
        assert_eq!(budget.total_tokens(), tokens);
        assert_eq!(budget.probe_debt(), 0.0);
        assert!(budget.reopening());
        assert!(!budget.probe_eligible(1, 100, at));
    }

    #[test]
    fn test_new_stall_or_mode_change_revokes_old_restart_probe_ownership() {
        for mode_change in [false, true] {
            let now = Instant::now();
            let mut budget = Budget::new(config(), now);
            budget.set_active(1, true, now);
            enter_stall(&mut budget, now);
            for tick in 4..=14 {
                let at = now + Duration::from_millis(100 * tick);
                budget.update(busy_recovery_sample(at, tick), at);
            }
            let at = now + Duration::from_millis(1_400);
            let charge = budget.charge_probe(1, 100, at).unwrap();
            if mode_change {
                budget.reset_positive(at);
                assert_eq!(budget.probe_debt(), 100.0);
                assert!(budget.probe_outstanding());
            }
            for tick in 15..=17 {
                let at = now + Duration::from_millis(100 * tick);
                let mut io = busy_recovery_sample(at, tick);
                if !mode_change {
                    io.oldest_age = Duration::from_millis(11);
                }
                budget.update(io, at);
            }
            assert!(matches!(budget.restart_probe, RestartProbe::None));
            let at = now + Duration::from_millis(1_700);
            budget.complete_probe(charge, true, at);
            assert!(matches!(budget.restart_probe, RestartProbe::None));
            for tick in 18..=28 {
                let at = now + Duration::from_millis(100 * tick);
                budget.update(busy_recovery_sample(at, tick), at);
                budget.allocate(budget.total_rate, at);
                assert_eq!(budget.effective_rate, 0.0);
                assert_eq!(budget.stall_recovery.exits, 0);
            }
            assert!(!budget.stalled);
            assert!(budget.reopening());
            assert!(budget.probe_eligible(1, 100, now + Duration::from_millis(2_800)));
        }
    }

    #[test]
    fn test_mode_pause_stops_stall_duration_and_restarts_confirmation() {
        let now = Instant::now();
        let mut budget = Budget::new(config(), now);
        budget.set_active(1, true, now);
        enter_stall(&mut budget, now);
        for tick in 4..=8 {
            let at = now + Duration::from_millis(100 * tick);
            assert!(budget.update(busy_recovery_sample(at, tick), at).stalled);
        }
        budget.reset_positive(now + Duration::from_millis(800));
        assert_eq!(budget.stall_recovery.entries, 1);
        assert_eq!(budget.stall_recovery.watermark, 101);
        assert_eq!(budget.stall_recovery.closed_seconds, 0.5);
        assert!(budget.stall_recovery.entered_at.is_none());
        assert!(budget.stall_recovery.healthy_since.is_none());
        for second in 1..=10 {
            let at = now + Duration::from_secs(second);
            budget.pause(at);
            let status = budget.feedback_status(at);
            assert_eq!(
                status
                    .iter()
                    .find(|(k, _)| *k == "stall_closed_seconds")
                    .unwrap()
                    .1,
                0.5
            );
        }
        let start = now + Duration::from_secs(10);
        budget.reset_positive(start);
        for tick in 1..=12 {
            let at = start + Duration::from_millis(100 * tick);
            assert_eq!(
                budget
                    .update(busy_recovery_sample(at, tick + 8), at)
                    .stalled,
                tick < 12
            );
        }
        assert!(budget.reopening());
        budget.pause(start + Duration::from_millis(1_200));
        assert!((budget.stall_recovery.closed_seconds - 1.6).abs() < 1e-9);
        assert_eq!(budget.stall_recovery.entries, 1);
        assert_eq!(budget.stall_recovery.exits, 0);
    }

    #[test]
    fn test_control_window_retains_live_peaks_between_decisions() {
        let now = Instant::now();
        let mut budget = Budget::new(config(), now);
        for tick in 1..=20 {
            let at = now + Duration::from_millis(100 * tick);
            let mut io = sample(at, tick, 100);
            if tick == 1 {
                io.oldest_age = Duration::from_millis(11);
                io.active_persist_age = Duration::from_millis(3);
                io.queued_bytes = 200 * 1024;
            }
            budget.update(io, at);
            if (10..20).contains(&tick) {
                assert_eq!(budget.decision_oldest_age_max, Duration::from_millis(11));
                assert_eq!(
                    budget.decision_active_persist_age_max,
                    Duration::from_millis(3)
                );
                assert_eq!(budget.decision_queued_bytes_max, 200 * 1024);
            }
        }
        assert_eq!(budget.decision_oldest_age_max, Duration::ZERO);
        assert_eq!(budget.decision_active_persist_age_max, Duration::ZERO);
        assert_eq!(budget.decision_queued_bytes_max, 0);
    }

    #[test]
    fn test_idle_drain_reopens_stalled_lane_without_claiming_healthy_io() {
        let now = Instant::now();
        let mut budget = Budget::new(config(), now);
        budget.allocate(2_000.0, now);
        budget.set_active(1, true, now);
        for generation in 1..=3 {
            let at = now + WINDOW + Duration::from_millis(100 * generation);
            let mut live = sample(at, generation, 100);
            live.oldest_age = Duration::from_millis(11);
            live.submitted_through = 101;
            live.completed_through = 100;
            budget.update(live, at);
        }
        assert!(budget.stalled);
        budget.allocate(budget.total_rate, now + WINDOW + Duration::from_millis(300));
        assert_eq!(budget.effective_rate, 0.0);

        let start = now + WINDOW + Duration::from_millis(400);
        for tick in 0..=50 {
            let at = start + Duration::from_millis(100 * tick);
            let mut idle = sample(at, tick + 4, 100);
            idle.persist = Default::default();
            idle.observed_at = now;
            idle.submitted_through = 101;
            idle.completed_through = 101;
            budget.update(idle, at);
        }
        assert!(!budget.stalled);
        assert_eq!(
            budget.last_decision(start + HEALTHY).health,
            Health::Unknown
        );
        budget.allocate(budget.total_rate, start + HEALTHY);
        assert!(budget.reopening());
        assert_eq!(budget.effective_rate, 0.0);
        let at = start + HEALTHY;
        let probe = budget.charge_probe(1, 100, at).unwrap();
        budget.complete_probe(probe, true, at);
        let at = at + Duration::from_millis(100);
        let mut completed = sample(at, 55, 100);
        completed.submitted_through = 102;
        completed.completed_through = 102;
        budget.update(completed, at);
        budget.allocate(budget.total_rate, at);
        assert!(!budget.reopening());
        assert!(budget.effective_rate > 0.0);
    }

    #[test]
    fn test_stalled_lane_needs_fresh_probe_health_after_reopening() {
        let now = Instant::now();
        let mut budget = Budget::new(config(), now);
        budget.allocate(2_000.0, now);
        budget.set_active(1, true, now);
        budget.safety_command_blocked = true;
        enter_stall(&mut budget, now);

        // Quiet physical IO while the lane is closed must not earn probe time,
        // even when a blocked command makes the Store look budget-bound.
        for tick in 4..=14 {
            if tick % 10 == 0 {
                seed_feedback_demand(&mut budget, 0.99, 0.9);
            }
            let at = now + Duration::from_millis(100 * tick);
            let decision = budget.update(busy_recovery_sample(at, tick), at);
            assert!(!decision.probe_safe);
            assert!(!decision.probe_ready);
            assert!(!decision.recover);
        }
        assert!(!budget.stalled);
        assert!(budget.reopening());
        assert!(budget.healthy_since.is_none());
        assert!(budget.probe_healthy_since.is_none());
        assert_eq!(budget.probe_demand_windows, 0);
        let at = now + Duration::from_millis(1_400);
        let probe = budget.charge_probe(1, 100, at).unwrap();
        budget.complete_probe(probe, true, at);
        for tick in 15..=16 {
            let at = now + Duration::from_millis(100 * tick);
            let decision = budget.update(busy_recovery_sample(at, tick), at);
            assert!(!decision.probe_safe);
            assert!(!decision.probe_ready);
            assert!(budget.healthy_since.is_none());
            assert!(budget.probe_healthy_since.is_none());
        }
        assert!(!budget.reopening());
        budget.allocate(2_000.0, now + Duration::from_millis(1_600));
        assert!(budget.effective_rate > 0.0);

        for tick in 17..=70 {
            if tick % 10 == 0 {
                seed_feedback_demand(&mut budget, 0.99, 0.4);
            }
            let at = now + Duration::from_millis(100 * tick);
            let active = sample(at, tick, 100);
            let decision = budget.update(active, at);
            if tick < 70 {
                assert!(!decision.probe_ready);
            } else {
                assert!(decision.probe_safe);
                assert!(decision.probe_ready);
            }
        }
    }

    #[test]
    fn test_ineffective_relief_needs_fresh_probe_health_after_reopening() {
        let now = Instant::now();
        let mut budget = Budget::new(config(), now);
        budget.allocate(2_000.0, now);
        budget.set_active(1, true, now);
        budget.ineffective = true;

        for second in 1..=12 {
            seed_feedback_demand(&mut budget, 0.99, 0.4);
            let mut decision = IoDecision::default();
            for tick in 1..=10 {
                let generation = (second - 1) * 10 + tick;
                let at = now + Duration::from_millis((second - 1) * 1_000 + tick * 100);
                decision = budget.update(sample(at, generation, 100), at);
            }
            if second <= 6 {
                assert!(!decision.probe_safe);
                assert!(!decision.probe_ready);
                assert!(budget.probe_healthy_since.is_none());
            } else if second < 12 {
                assert!(decision.probe_safe);
                assert!(!decision.probe_ready);
            } else {
                assert!(decision.probe_ready);
            }
        }
        assert!(!budget.ineffective);
    }

    #[test]
    fn test_sparse_completed_io_allows_repeated_bounded_large_probes() {
        let now = Instant::now();
        let mut cfg = config();
        cfg.initial_rate = 100.0 * 1_048_576.0;
        cfg.guarantee_rate = 20.0 * 1_048_576.0;
        cfg.guard_cost = 64.0 * 1_024.0;
        cfg.guarantee_burst = Duration::from_millis(20);
        cfg.elastic_burst = Duration::from_millis(20);
        cfg.debt = Duration::from_millis(20);
        cfg.max_command_cost = 8 * 1_048_576;
        let mut budget = Budget::new(cfg, now);
        budget.allocate(100.0 * 1_048_576.0, now);
        budget.set_active(1, true, now);
        let cost = 5 * 1_048_576;
        let first_at = prime_idle_probe(&mut budget, now);
        let first = budget.charge_probe(1, cost, first_at).unwrap();
        budget.complete_probe(first, true, first_at + Duration::from_millis(100));
        budget.refill(now + WINDOW * 2);
        assert_eq!(budget.probe_debt(), 0.0);

        let sparse_at = now + WINDOW * 2;
        let mut sparse = sample(sparse_at, 5, 100);
        sparse.persist.count = 1;
        let decision = budget.update(sparse, sparse_at);
        assert_eq!(decision.health, Health::Hold);
        assert!(!decision.recover);
        let at = sparse_at + PROBE_INTERVAL;
        let mut idle = idle_sample(at, 6, sparse_at);
        idle.submitted_through = 100;
        idle.completed_through = 100;
        budget.update(idle, at);
        assert!(budget.probe_eligible(1, cost, at));
        assert_eq!(budget.charge_probe(1, cost, at).unwrap().probe, cost as f64);
    }

    #[test]
    fn test_probe_requires_new_physical_snapshot_after_previous_probe() {
        let now = Instant::now();
        let mut cfg = config();
        cfg.initial_rate = 100.0 * 1_048_576.0;
        cfg.guarantee_rate = 20.0 * 1_048_576.0;
        cfg.guard_cost = 64.0 * 1_024.0;
        cfg.guarantee_burst = Duration::from_millis(20);
        cfg.elastic_burst = Duration::from_millis(20);
        cfg.debt = Duration::from_millis(20);
        cfg.max_command_cost = 8 * 1_048_576;
        let mut budget = Budget::new(cfg, now);
        budget.allocate(100.0 * 1_048_576.0, now);
        budget.set_active(1, true, now);
        let cost = 5 * 1_048_576;
        assert!(!budget.probe_eligible(1, cost, now));
        let first_at = prime_idle_probe(&mut budget, now);
        let first = budget.charge_probe(1, cost, first_at).unwrap();
        budget.complete_probe(first, true, first_at + Duration::from_millis(100));
        budget.refill(first_at + PROBE_INTERVAL);
        assert_eq!(budget.probe_debt(), 0.0);
        assert!(!budget.probe_eligible(1, cost, first_at + PROBE_INTERVAL));
    }

    #[test]
    fn test_expired_pressure_histogram_does_not_enable_early_probe() {
        let now = Instant::now();
        let mut cfg = config();
        cfg.initial_rate = 100.0 * 1_048_576.0;
        cfg.guarantee_rate = 20.0 * 1_048_576.0;
        cfg.guard_cost = 64.0 * 1_024.0;
        cfg.guarantee_burst = Duration::from_millis(20);
        cfg.elastic_burst = Duration::from_millis(20);
        cfg.debt = Duration::from_millis(20);
        cfg.max_command_cost = 8 * 1_048_576;
        let mut budget = Budget::new(cfg, now);
        budget.allocate(100.0 * 1_048_576.0, now);
        budget.set_active(1, true, now);
        let cost = 5 * 1_048_576;
        let first_at = prime_idle_probe(&mut budget, now);
        let first = budget.charge_probe(1, cost, first_at).unwrap();
        budget.complete_probe(first, true, first_at + Duration::from_millis(100));

        let pressure_at = now + Duration::from_secs(2);
        let pressured = sample(pressure_at, 5, 2_000);
        assert_eq!(
            budget.update(pressured, pressure_at).health,
            Health::Pressured
        );
        for tick in 1..=15 {
            let at = pressure_at + Duration::from_millis(100 * tick);
            let idle = idle_sample(at, tick + 5, pressure_at);
            budget.update(idle, at);
        }
        let at = pressure_at + Duration::from_millis(1500);
        assert_eq!(budget.last_decision(at).health, Health::Unknown);
        assert!(!budget.probe_eligible(1, cost, at));

        for tick in 16..=50 {
            let at = pressure_at + Duration::from_millis(100 * tick);
            let idle = idle_sample(at, tick + 5, pressure_at);
            budget.update(idle, at);
        }
        assert!(budget.probe_eligible(1, cost, pressure_at + HEALTHY));
    }

    #[test]
    fn test_ineffective_relief_clears_after_sustained_healthy_io() {
        let now = Instant::now();
        let mut budget = Budget::new(config(), now);
        budget.allocate(2_000.0, now);
        budget.set_active(1, true, now);
        budget.ineffective = true;
        for second in 1..=6 {
            let at = now + Duration::from_secs(second);
            budget.update(sample(at, second, 100), at);
            if second < 6 {
                assert!(budget.ineffective);
            }
        }
        assert!(!budget.ineffective);
        assert_eq!(budget.reason, "relief_recovered");
    }

    #[test]
    fn test_new_queue_growth_reopens_cut_after_ineffective_relief() {
        let now = Instant::now();
        let mut budget = Budget::new(config(), now);
        budget.allocate(2_000.0, now);
        budget.set_active(1, true, now);
        budget.ineffective = true;
        let at = now + WINDOW;
        let mut worsening = sample(at, 1, 2_000);
        worsening.queued_bytes = 4_096;
        let decision = budget.update(worsening, at);
        assert_eq!(decision.health, Health::Pressured);
        assert!(!budget.ineffective);
    }
}
