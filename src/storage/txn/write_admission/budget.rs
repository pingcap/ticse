// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Store-local elastic IO control and private guarantee ledgers. Every cost
//! token has one source; guarantees never wait on an elastic reservation.

use std::{
    collections::{BTreeMap, VecDeque},
    time::{Duration, Instant},
};

use kvengine::write_pressure::RaftIoSample;

use super::controller::Health;

const WINDOW: Duration = Duration::from_secs(1);
const FRESHNESS: Duration = Duration::from_millis(500);
const COOLDOWN: Duration = Duration::from_secs(2);
const HEALTHY: Duration = Duration::from_secs(5);
const MIN_QUEUE_GROWTH_BYTES: f64 = 1024.0;
const QUEUE_GROWTH_MARGIN: f64 = 0.1;

#[derive(Clone, Debug)]
pub struct Policy {
    pub tenant: u32,
    pub guarantee: f64,
    pub maximum: f64,
    pub weight: f64,
    /// Maximum command cost eligible for private guarantee credit.
    pub guard: f64,
    pub pending_bytes: usize,
    pub inflight_bytes: usize,
    pub slots: usize,
}

#[derive(Clone, Debug)]
pub struct Config {
    pub seed: f64,
    pub maximum: f64,
    pub burst: Duration,
    pub debt: Duration,
    pub max_command_cost: u64,
    pub persist_high: Duration,
    pub persist_low: Duration,
    pub queue_high: Duration,
    pub queue_low: Duration,
    pub stall: Duration,
    pub policies: Vec<Policy>,
}

#[derive(Clone, Copy, Debug, Default)]
pub struct Charge {
    pub guarantee: f64,
    pub elastic: f64,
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
    policy: Policy,
    active: bool,
    guarantee: Bucket,
    elastic: Bucket,
    guarantee_service: u128,
    granted: [f64; 2],
    refunded: [f64; 2],
    last_refill: Instant,
}

impl Tenant {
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

/// Debug/metric snapshot, restricted to the bounded configured policy set.
pub struct TenantStatus {
    pub tenant: u32,
    pub nominal: f64,
    pub guaranteed: f64,
    pub elastic: f64,
    pub guarantee_tokens: f64,
    pub elastic_tokens: f64,
    pub burst: f64,
    pub grants: [f64; 2],
    pub refunds: [f64; 2],
}

pub struct Budget {
    pub config: Config,
    pub io_rate: f64,
    pub effective_rate: f64,
    pub last_good: Option<f64>,
    pub reason: &'static str,
    pub changes: u64,
    pub shortfall: f64,
    pub relief_ineffective: u64,
    pub old_grants_drained: bool,
    /// A runnable elastic head fits its policy but not the current Store
    /// partition.
    pub safety_command_blocked: bool,
    tenants: BTreeMap<u32, Tenant>,
    elastic: Bucket,
    last_refill: Instant,
    last_window: Instant,
    last_generation: u64,
    action_at: Instant,
    action_watermark: u64,
    high_windows: usize,
    healthy_since: Option<Instant>,
    demand_windows: usize,
    backlog_since: Option<Instant>,
    backlog_time: Duration,
    granted_elastic: f64,
    granted_guarantee: f64,
    refunded_elastic: f64,
    refunded_guarantee: f64,
    guaranteed_rate: f64,
    rate_time: f64,
    capacity_time: f64,
    window_rate: f64,
    window_utilization: f64,
    window_total_rate: f64,
    window_capacity_utilization: f64,
    safety_probe_generation: u64,
    window_backlog_ratio: f64,
    healthy_rates: VecDeque<(Instant, f64)>,
    queued_bytes_sum: f64,
    queue_samples: usize,
    previous_queue_mean: f64,
    decision_persist: f64,
    decision_channel: f64,
    decision_pending: f64,
    decision_queue_mean: f64,
    decision_oldest_age: f64,
    decision_active_persist_age: f64,
    decision_health: Health,
    decision_safety: Health,
    decision_generation: u64,
    previous_batch: Option<f64>,
    cut_persist: Option<f64>,
    cut_batch: Option<f64>,
    cut_grant_rate: Option<f64>,
    awaiting_relief: bool,
    stall_samples: usize,
    stalled: bool,
    ineffective: bool,
}

impl Budget {
    pub fn new(config: Config, now: Instant) -> Self {
        let mut tenants = BTreeMap::new();
        for policy in &config.policies {
            tenants.insert(
                policy.tenant,
                Tenant {
                    policy: policy.clone(),
                    active: false,
                    guarantee: Bucket::default(),
                    elastic: Bucket::default(),
                    guarantee_service: 0,
                    granted: [0.0; 2],
                    refunded: [0.0; 2],
                    last_refill: now,
                },
            );
        }
        Self {
            io_rate: config.seed,
            effective_rate: 0.0,
            config,
            last_good: None,
            reason: "seed",
            changes: 0,
            shortfall: 0.0,
            relief_ineffective: 0,
            old_grants_drained: true,
            safety_command_blocked: false,
            tenants,
            elastic: Bucket::default(),
            last_refill: now,
            last_window: now,
            last_generation: 0,
            action_at: now,
            action_watermark: 0,
            high_windows: 0,
            healthy_since: None,
            demand_windows: 0,
            backlog_since: None,
            backlog_time: Duration::ZERO,
            granted_elastic: 0.0,
            granted_guarantee: 0.0,
            refunded_elastic: 0.0,
            refunded_guarantee: 0.0,
            guaranteed_rate: 0.0,
            rate_time: 0.0,
            capacity_time: 0.0,
            window_rate: 0.0,
            window_utilization: 0.0,
            window_total_rate: 0.0,
            window_capacity_utilization: 0.0,
            safety_probe_generation: 0,
            window_backlog_ratio: 0.0,
            healthy_rates: VecDeque::new(),
            queued_bytes_sum: 0.0,
            queue_samples: 0,
            previous_queue_mean: 0.0,
            decision_persist: f64::NAN,
            decision_channel: f64::NAN,
            decision_pending: f64::NAN,
            decision_queue_mean: 0.0,
            decision_oldest_age: f64::NAN,
            decision_active_persist_age: f64::NAN,
            decision_health: Health::Unknown,
            decision_safety: Health::Unknown,
            decision_generation: 0,
            previous_batch: None,
            cut_persist: None,
            cut_batch: None,
            cut_grant_rate: None,
            awaiting_relief: false,
            stall_samples: 0,
            stalled: false,
            ineffective: false,
        }
    }

    pub fn accepts_tenant(&self, id: u32) -> bool {
        self.tenants.contains_key(&id) || self.tenants.len() < 8192
    }

    pub fn has_debt(&self) -> bool {
        self.elastic.tokens < 0.0
            || self
                .tenants
                .values()
                .any(|tenant| tenant.guarantee.tokens < 0.0 || tenant.elastic.tokens < 0.0)
    }

    pub fn reset_positive(&mut self, now: Instant) {
        self.refill(now);
        self.elastic.tokens = self.elastic.tokens.min(0.0);
        for tenant in self.tenants.values_mut() {
            tenant.refill(now);
            tenant.guarantee.tokens = tenant.guarantee.tokens.min(0.0);
            tenant.elastic.tokens = tenant.elastic.tokens.min(0.0);
        }
        self.high_windows = 0;
        self.healthy_since = None;
        self.demand_windows = 0;
        self.safety_command_blocked = false;
        self.healthy_rates.clear();
        self.last_window = now;
        self.granted_elastic = 0.0;
        self.granted_guarantee = 0.0;
        self.refunded_elastic = 0.0;
        self.refunded_guarantee = 0.0;
        self.rate_time = 0.0;
        self.capacity_time = 0.0;
        self.backlog_time = Duration::ZERO;
        self.backlog_since = None;
        self.queued_bytes_sum = 0.0;
        self.queue_samples = 0;
        self.previous_queue_mean = 0.0;
    }

    pub fn refill(&mut self, now: Instant) {
        let elapsed = now
            .saturating_duration_since(self.last_refill)
            .as_secs_f64();
        self.rate_time += elapsed * self.effective_rate;
        self.capacity_time += elapsed * (self.effective_rate + self.guaranteed_rate);
        self.elastic.refill(elapsed);
        self.last_refill = now;
    }

    /// Partition the safe Store rate once, then water-fill elastic among active
    /// tenants. Idle guarantee is never lent. Preserve cost debt across
    /// changes.
    pub fn allocate(&mut self, safe: f64, now: Instant) {
        self.refill(now);
        let nominal: f64 = self.config.policies.iter().map(|p| p.guarantee).sum();
        let scale = if nominal > 0.0 {
            (safe / nominal).min(1.0)
        } else {
            1.0
        };
        // Partition the Store rate directly. Reconstructing it from scaled
        // guarantees can leave rounding credit in an otherwise stopped elastic lane.
        let guarantee = nominal.min(safe);
        self.shortfall = (nominal - guarantee).max(0.0);
        self.guaranteed_rate = guarantee;
        let available = self.io_rate.min((safe - guarantee).max(0.0));
        self.effective_rate = if self.stalled { 0.0 } else { available };
        self.elastic
            .set_rate(self.effective_rate, self.config.burst, 0.0);
        for tenant in self.tenants.values_mut() {
            tenant.refill(now);
            tenant.guarantee.set_rate(
                tenant.policy.guarantee * scale,
                self.config.burst,
                if tenant.policy.guarantee > 0.0 {
                    tenant.policy.guard
                } else {
                    0.0
                },
            );
        }
        let policies = &self.config.policies;
        self.tenants.retain(|id, tenant| {
            tenant.active || tenant.elastic.tokens < 0.0 || policies.iter().any(|p| p.tenant == *id)
        });
        let mut remaining = self.effective_rate;
        let mut weight: f64 = self
            .tenants
            .values()
            .filter(|t| t.active)
            .map(|t| t.policy.weight)
            .sum();
        // Capped tenants leave the water-fill set; at least one leaves each pass.
        let mut rates = BTreeMap::new();
        loop {
            let mut capped = false;
            for (&id, tenant) in &self.tenants {
                if !tenant.active || rates.contains_key(&id) {
                    continue;
                }
                let cap = (tenant.policy.maximum - tenant.guarantee.rate).max(0.0);
                let share = if weight > 0.0 {
                    remaining * tenant.policy.weight / weight
                } else {
                    0.0
                };
                if cap <= share {
                    rates.insert(id, cap);
                    remaining = (remaining - cap).max(0.0);
                    weight -= tenant.policy.weight;
                    capped = true;
                }
            }
            if !capped {
                break;
            }
        }
        for (&id, tenant) in &mut self.tenants {
            let rate = if !tenant.active {
                0.0
            } else {
                rates.get(&id).copied().unwrap_or_else(|| {
                    if weight > 0.0 {
                        remaining * tenant.policy.weight / weight
                    } else {
                        0.0
                    }
                })
            };
            if tenant.active {
                tenant.elastic.set_rate(rate, self.config.burst, 0.0);
            } else {
                tenant
                    .elastic
                    .set_rate(tenant.elastic.rate, Duration::ZERO, 0.0);
            }
        }
    }

    pub fn set_active(&mut self, id: u32, active: bool, safe: f64, now: Instant) {
        self.refill(now);
        let maximum = self.config.maximum;
        let tenant = self.tenants.entry(id).or_insert_with(|| Tenant {
            policy: Policy {
                tenant: id,
                guarantee: 0.0,
                maximum,
                weight: 1.0,
                guard: 0.0,
                pending_bytes: 0,
                inflight_bytes: 0,
                slots: 0,
            },
            active: false,
            guarantee: Bucket::default(),
            elastic: Bucket::default(),
            guarantee_service: 0,
            granted: [0.0; 2],
            refunded: [0.0; 2],
            last_refill: now,
        });
        if tenant.active == active {
            return;
        }
        tenant.active = active;
        self.allocate(safe, now);
    }

    /// Requests outside the current finite atomic envelope need upstream
    /// splitting. A stopped elastic lane is temporary and is not a size error.
    pub fn oversized(&self, id: u32, cost: u64) -> bool {
        let tenant = &self.tenants[&id];
        if cost as f64 <= tenant.policy.guard || self.stalled {
            return false;
        }
        let envelope =
            tenant.elastic.capacity + tenant.elastic.rate * self.config.debt.as_secs_f64();
        (tenant.elastic.rate > 0.0 && cost as f64 > envelope && !self.safety_size_bound(id, cost))
            || (tenant.policy.maximum <= tenant.policy.guarantee
                && cost as f64 > tenant.policy.guard)
    }

    /// Temporary Store safety reductions must not turn a policy-sized command
    /// into a permanent size error. The command still waits for a finite
    /// envelope.
    pub fn safety_size_bound(&self, id: u32, cost: u64) -> bool {
        let tenant = &self.tenants[&id];
        let policy_rate = (tenant.policy.maximum - tenant.policy.guarantee)
            .max(0.0)
            .min(self.io_rate);
        let current =
            tenant.elastic.capacity + tenant.elastic.rate * self.config.debt.as_secs_f64();
        let policy = policy_rate * (self.config.burst + self.config.debt).as_secs_f64();
        self.effective_rate < self.io_rate
            && cost as f64 > tenant.policy.guard
            && cost as f64 > current
            && cost as f64 <= policy
    }

    pub fn guarantee_candidate(&self, id: u32, cost: u64) -> Option<u128> {
        let tenant = self.tenants.get(&id)?;
        ((cost as f64) <= tenant.policy.guard
            && tenant.balance(&tenant.guarantee, self.last_refill) >= cost as f64)
            .then_some(tenant.guarantee_service)
    }

    /// Eligibility of this tenant's head; does not reserve any partial credit.
    pub fn elastic_eligible(&self, id: u32, cost: u64) -> bool {
        let tenant = &self.tenants[&id];
        let guarantee = if cost as f64 <= tenant.policy.guard {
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
            && (elastic <= self.elastic.capacity || self.elastic.tokens >= 0.0)
    }

    pub fn charge(&mut self, id: u32, cost: u64, private: bool) -> Option<Charge> {
        let tenant = self.tenants.get_mut(&id).unwrap();
        tenant.refill(self.last_refill);
        let guarantee = if private {
            cost as f64
        } else if cost as f64 <= tenant.policy.guard {
            tenant
                .balance(&tenant.guarantee, self.last_refill)
                .max(0.0)
                .min(cost as f64)
        } else {
            0.0
        };
        let elastic = cost as f64 - guarantee;
        if elastic > 0.0 {
            let needed = self.elastic.required(elastic, self.config.debt)?;
            if self.elastic.tokens < needed {
                return None;
            }
        }
        tenant.guarantee.tokens -= guarantee;
        tenant.elastic.tokens -= elastic;
        self.elastic.tokens -= elastic;
        tenant.granted[0] += guarantee;
        tenant.granted[1] += elastic;
        tenant.guarantee_service = tenant.guarantee_service.saturating_add(guarantee as u128);
        self.granted_elastic += elastic;
        self.granted_guarantee += guarantee;
        Some(Charge { guarantee, elastic })
    }

    pub fn refund(&mut self, id: u32, charge: Charge, current_epoch: bool) {
        self.refunded_elastic += charge.elastic;
        self.refunded_guarantee += charge.guarantee;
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
        self.tenants[&id].policy.weight
    }

    pub fn wait(&self, id: u32, cost: u64) -> Option<Duration> {
        let tenant = &self.tenants[&id];
        let guarantee_bucket = Bucket {
            tokens: tenant.balance(&tenant.guarantee, self.last_refill),
            ..tenant.guarantee
        };
        let elastic_bucket = Bucket {
            tokens: tenant.balance(&tenant.elastic, self.last_refill),
            ..tenant.elastic
        };
        let private = if cost as f64 <= tenant.policy.guard {
            guarantee_bucket.wait(cost as f64, Duration::ZERO)
        } else {
            None
        };
        let guarantee = if cost as f64 <= tenant.policy.guard {
            tenant
                .balance(&tenant.guarantee, self.last_refill)
                .max(0.0)
                .min(cost as f64)
        } else {
            0.0
        };
        let elastic = cost as f64 - guarantee;
        let shared = elastic_bucket
            .wait(elastic, self.config.debt)
            .zip(self.elastic.wait(elastic, self.config.debt))
            .map(|(a, b)| a.max(b));
        match (private, shared) {
            (Some(a), Some(b)) => Some(a.min(b)),
            (a, b) => a.or(b),
        }
    }

    pub fn pending_backlog(&mut self, present: bool, now: Instant) {
        if let Some(start) = self.backlog_since.take() {
            self.backlog_time += now.saturating_duration_since(start);
        }
        self.backlog_since = present.then_some(now);
    }

    fn change(&mut self, rate: f64, reason: &'static str, sample: RaftIoSample, now: Instant) {
        self.io_rate = rate.min(self.config.maximum).max(0.0);
        self.reason = reason;
        self.changes += 1;
        self.action_at = now;
        self.action_watermark = sample.submitted_through;
        self.high_windows = 0;
        self.healthy_since = None;
        self.demand_windows = 0;
    }

    /// Consume each fast epoch once. Ordinary cuts use disjoint one-second
    /// windows; post-cut evidence waits for both propagation and old-work
    /// retirement.
    pub fn update(&mut self, sample: RaftIoSample, safety: Health, now: Instant) {
        self.refill(now);
        if sample.generation <= self.last_generation {
            return;
        }
        self.last_generation = sample.generation;
        self.queued_bytes_sum += sample.queued_bytes as f64;
        self.queue_samples += 1;
        let live_stall = sample.oldest_age >= self.config.stall
            || sample.active_persist_age >= self.config.stall;
        self.stall_samples = if live_stall {
            self.stall_samples + 1
        } else {
            0
        };
        if self.stall_samples >= 3 && !self.stalled {
            self.stalled = true;
            self.change(self.io_rate, "live_stall", sample, now);
        }
        if now.saturating_duration_since(self.last_window) < WINDOW {
            return;
        }
        let elapsed = now
            .saturating_duration_since(self.last_window)
            .as_secs_f64();
        self.pending_backlog(self.backlog_since.is_some(), now);
        let utilization = if self.rate_time > 0.0 {
            (self.granted_elastic - self.refunded_elastic).max(0.0) / self.rate_time
        } else {
            0.0
        };
        let backlog = self.backlog_time.as_secs_f64() / elapsed;
        self.window_utilization = utilization;
        self.window_backlog_ratio = backlog;
        self.window_rate = self.granted_elastic / elapsed;
        self.window_total_rate = (self.granted_elastic + self.granted_guarantee) / elapsed;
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
        self.refunded_elastic = 0.0;
        self.refunded_guarantee = 0.0;
        self.rate_time = 0.0;
        self.capacity_time = 0.0;
        self.backlog_time = Duration::ZERO;
        self.last_window = now;
        let fresh = now.saturating_duration_since(sample.observed_at) <= FRESHNESS
            && sample.elapsed >= WINDOW;
        let persist = sample.persist.quantile(0.99).map(|v| v / 1e6);
        let queue = sample
            .channel
            .quantile(0.99)
            .into_iter()
            .chain(sample.pending.quantile(0.99))
            .fold(None, |max: Option<f64>, v| {
                Some(max.unwrap_or(0.0).max(v / 1e6))
            });
        let usable = fresh && sample.persist.count > 0 && queue.is_some();
        let queue_mean = self.queued_bytes_sum / self.queue_samples.max(1) as f64;
        self.queued_bytes_sum = 0.0;
        self.queue_samples = 0;
        let growing = queue_mean
            > self.previous_queue_mean
                + self
                    .previous_queue_mean
                    .mul_add(QUEUE_GROWTH_MARGIN, MIN_QUEUE_GROWTH_BYTES);
        self.previous_queue_mean = queue_mean;
        self.decision_queue_mean = queue_mean;
        self.decision_oldest_age = sample.oldest_age.as_secs_f64();
        self.decision_active_persist_age = sample.active_persist_age.as_secs_f64();
        self.decision_generation = sample.generation;
        self.decision_safety = safety;
        self.decision_persist = persist.unwrap_or(f64::NAN);
        self.decision_channel = sample.channel.quantile(0.99).map_or(f64::NAN, |v| v / 1e6);
        self.decision_pending = sample.pending.quantile(0.99).map_or(f64::NAN, |v| v / 1e6);
        self.decision_health = Health::Unknown;
        self.previous_batch = sample.bytes.quantile(0.99);
        self.healthy_rates
            .retain(|(at, _)| now.saturating_duration_since(*at) <= Duration::from_secs(30));
        if !usable || safety != Health::Healthy {
            self.healthy_since = None;
            self.demand_windows = 0;
            self.high_windows = 0;
            self.reason = if fresh {
                "insufficient_samples"
            } else {
                "stale"
            };
            return;
        }
        let persist_signal = if sample.persist.count >= 200 {
            persist.unwrap()
        } else {
            sample.persist.max / 1e6
        };
        let small_service_floor = !growing
            && queue.unwrap() < self.config.queue_high.as_secs_f64()
            && self
                .previous_batch
                .is_some_and(|bytes| bytes <= 64.0 * 1024.0)
            && sample.size_classes[0].count >= 200
            && sample.size_classes[0]
                .quantile(0.99)
                .is_some_and(|us| us / 1e6 > self.config.persist_high.as_secs_f64());
        let pressure = !small_service_floor
            && (persist_signal > self.config.persist_high.as_secs_f64()
                || (queue.unwrap() > self.config.queue_high.as_secs_f64() && growing));
        if small_service_floor {
            self.reason = "service_floor";
        }
        let healthy = sample.persist.count >= 200
            && !live_stall
            // Byte occupancy varies with unit sizes even when all waits remain
            // bounded. Require both completed and live latency to be low;
            // mean-byte growth alone must not reset recovery in that regime.
            && sample.oldest_age < self.config.queue_low
            && sample.active_persist_age < self.config.persist_low
            && persist.unwrap() < self.config.persist_low.as_secs_f64()
            && queue.unwrap() < self.config.queue_low.as_secs_f64();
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
        if !self.old_grants_drained
            || sample.completed_through < self.action_watermark
            || now.saturating_duration_since(self.action_at) < COOLDOWN
        {
            return;
        }
        if self.awaiting_relief {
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
        if self.high_windows >= 2
            && !self.stalled
            && !self.ineffective
            && (self.window_rate > 0.0 || backlog >= 0.8)
        {
            let mut base = self.io_rate;
            if self.changes == 0 && self.healthy_rates.len() >= 5 {
                let mut history: Vec<_> =
                    self.healthy_rates.iter().map(|(_, rate)| *rate).collect();
                history.sort_by(f64::total_cmp);
                base = base.min(history[(history.len() * 95 / 100).min(history.len() - 1)] * 1.1);
            }
            let next = (base * 0.8).min(self.last_good.unwrap_or(f64::INFINITY));
            self.cut_persist = persist;
            self.cut_batch = self.previous_batch;
            self.cut_grant_rate = Some(self.window_rate);
            self.awaiting_relief = true;
            self.change(next, "io_pressure", sample, now);
            return;
        }
        if self.ineffective {
            self.reason = "ineffective_relief";
        }
        if !healthy {
            return;
        }
        let since = *self.healthy_since.get_or_insert(now);
        let binding = self.effective_rate >= self.io_rate * 0.999 && self.io_rate > 0.0;
        self.demand_windows = if binding && utilization >= 0.95 && backlog >= 0.8 {
            self.demand_windows + 1
        } else {
            0
        };
        if self.window_rate > 0.0 && binding && utilization >= 0.95 && backlog >= 0.8 {
            self.healthy_rates.push_back((now, self.window_rate));
            if self.healthy_rates.len() > 30 {
                self.healthy_rates.pop_front();
            }
        }
        if now.saturating_duration_since(since) < HEALTHY {
            return;
        }
        if self.ineffective {
            self.ineffective = false;
        }
        if self.stalled {
            self.stalled = false;
            let seed = self
                .config
                .seed
                .min(self.last_good.unwrap_or(self.io_rate) * 0.8);
            self.change(seed, "stall_recovery", sample, now);
        } else if self.demand_windows >= 3 && !self.ineffective {
            self.last_good = Some(self.io_rate);
            self.change(self.io_rate * 1.05, "healthy_probe", sample, now);
        }
    }

    /// Consume a healthy, demand-bound window at most once for Store safety
    /// recovery. Saturated elastic counts without lending unused guarantees.
    /// Shortfall or a policy-sized head that cannot fit the Store partition
    /// also proves Store binding; tenant caps and a smaller IO ceiling do
    /// not.
    pub fn take_safety_probe(&mut self, safe: f64) -> bool {
        let ready = safe.is_finite()
            && safe > 0.0
            && self.guaranteed_rate + self.effective_rate >= safe * 0.999
            && (self.window_capacity_utilization >= 0.95
                || (self.effective_rate > 0.0 && self.window_utilization >= 0.95)
                || self.shortfall > 0.0
                || self.safety_command_blocked)
            && self.window_backlog_ratio >= 0.8
            && self.decision_health == Health::Healthy
            && self.decision_safety == Health::Healthy
            && self.old_grants_drained
            && !self.stalled
            && self.decision_generation > self.safety_probe_generation;
        if ready {
            self.safety_probe_generation = self.decision_generation;
        }
        ready
    }

    pub fn tenant_status(&self) -> impl Iterator<Item = TenantStatus> + '_ {
        self.config.policies.iter().map(move |p| {
            let tenant = &self.tenants[&p.tenant];
            TenantStatus {
                tenant: p.tenant,
                nominal: p.guarantee,
                guaranteed: tenant.guarantee.rate,
                elastic: tenant.elastic.rate,
                guarantee_tokens: tenant.balance(&tenant.guarantee, self.last_refill),
                elastic_tokens: tenant.balance(&tenant.elastic, self.last_refill),
                burst: tenant.guarantee.capacity + tenant.elastic.capacity,
                grants: tenant.granted,
                refunds: tenant.refunded,
            }
        })
    }

    /// Current control evidence and settings, using the same internal window.
    pub fn feedback_status(&self, now: Instant) -> [(&'static str, f64); 31] {
        [
            ("elastic_grant_rate_1s", self.window_rate),
            ("elastic_utilization_1s", self.window_utilization),
            ("total_grant_rate_1s", self.window_total_rate),
            (
                "safety_command_blocked",
                f64::from(self.safety_command_blocked),
            ),
            (
                "allocated_capacity_rate",
                self.guaranteed_rate + self.effective_rate,
            ),
            (
                "allocated_capacity_utilization_1s",
                self.window_capacity_utilization,
            ),
            ("elastic_backlog_ratio_1s", self.window_backlog_ratio),
            ("demand_windows", self.demand_windows as f64),
            (
                "cooldown_remaining_seconds",
                COOLDOWN
                    .saturating_sub(now.saturating_duration_since(self.action_at))
                    .as_secs_f64(),
            ),
            (
                "old_grants_drained",
                if self.old_grants_drained { 1.0 } else { 0.0 },
            ),
            ("action_io_watermark", self.action_watermark as f64),
            ("burst_seconds", self.config.burst.as_secs_f64()),
            ("large_command_debt_seconds", self.config.debt.as_secs_f64()),
            ("max_command_cost", self.config.max_command_cost as f64),
            (
                "persist_high_seconds",
                self.config.persist_high.as_secs_f64(),
            ),
            ("persist_low_seconds", self.config.persist_low.as_secs_f64()),
            ("queue_high_seconds", self.config.queue_high.as_secs_f64()),
            ("queue_low_seconds", self.config.queue_low.as_secs_f64()),
            ("live_stall_seconds", self.config.stall.as_secs_f64()),
            ("stalled", if self.stalled { 1.0 } else { 0.0 }),
            ("feedback_generation", self.last_generation as f64),
            ("decision_generation", self.decision_generation as f64),
            ("decision_persist_p99_seconds", self.decision_persist),
            ("decision_channel_p99_seconds", self.decision_channel),
            ("decision_pending_p99_seconds", self.decision_pending),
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
                "decision_safety_health",
                match self.decision_safety {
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
        ]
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
            seed: 2000.0,
            maximum: 4000.0,
            burst: Duration::from_millis(100),
            debt: Duration::from_millis(100),
            max_command_cost: 800,
            persist_high: Duration::from_millis(1),
            persist_low: Duration::from_micros(500),
            queue_high: Duration::from_millis(1),
            queue_low: Duration::from_micros(500),
            stall: Duration::from_millis(10),
            policies: vec![Policy {
                tenant: 1,
                guarantee: 200.0,
                maximum: 200.0,
                weight: 1.0,
                guard: 10.0,
                pending_bytes: 2000,
                inflight_bytes: 2000,
                slots: 1,
            }],
        }
    }

    pub fn sample(at: Instant, generation: u64, micros: u64) -> RaftIoSample {
        let source = kvengine::write_pressure::RaftIoFeedback::default();
        for _ in 0..200 {
            source.finish_persist(Duration::from_micros(micros), 512 * 1024);
        }
        let ticket = source.start(1, 100);
        let now = Instant::now();
        ticket.receive(now);
        source.select(now, 100);
        drop(ticket);
        let mut sample = source.sample(now + Duration::from_millis(101));
        sample.generation = generation;
        sample.observed_at = at;
        sample.elapsed = Duration::from_secs(2);
        sample.oldest_age = Duration::ZERO;
        sample.submitted_through = 100;
        sample.completed_through = 100;
        sample
    }

    #[test]
    fn test_guarantee_partitions_safe_rate_and_refunds_only_original_sources() {
        let now = Instant::now();
        let mut budget = Budget::new(config(), now);
        budget.set_active(1, true, 1500.0, now);
        budget.set_active(3, true, 1500.0, now);
        assert_eq!(budget.effective_rate, 1300.0);
        budget.refill(now + Duration::from_millis(100));
        let private = budget.charge(1, 10, true).unwrap();
        let elastic = budget.charge(3, 200, false).unwrap();
        assert_eq!(budget.elastic.tokens, -70.0);
        budget.refund(1, private, true);
        assert_eq!(budget.elastic.tokens, -70.0);
        assert_eq!(budget.tenants[&1].guarantee.tokens, 20.0);
        budget.refund(3, elastic, false);
        assert_eq!(budget.elastic.tokens, 0.0);
        budget.allocate(100.0, now + Duration::from_millis(100));
        assert_eq!(budget.tenants[&1].guarantee.rate, 100.0);
        assert_eq!(budget.effective_rate, 0.0);
        assert_eq!(budget.shortfall, 100.0);
    }

    #[test]
    fn test_rate_changes_and_idle_rejoin_preserve_elastic_debt() {
        let now = Instant::now();
        let mut budget = Budget::new(config(), now);
        budget.set_active(3, true, f64::INFINITY, now);
        let at = now + Duration::from_millis(100);
        budget.refill(at);
        budget.charge(3, 350, false).unwrap();
        assert_eq!(budget.store_tokens(), -150.0);
        budget.set_active(3, false, f64::INFINITY, at);
        budget.io_rate = 1000.0;
        budget.allocate(f64::INFINITY, at);
        assert_eq!(budget.store_tokens(), -150.0);
        budget.reset_positive(at);
        budget.set_active(3, true, f64::INFINITY, at);
        assert_eq!(budget.tenants[&3].elastic.tokens, -150.0);
        budget.refill(at + Duration::from_millis(150));
        assert_eq!(budget.store_tokens(), 0.0);
    }

    #[test]
    fn test_two_new_windows_cut_once_then_wait_for_old_watermark() {
        let now = Instant::now();
        let mut budget = Budget::new(config(), now);
        budget.set_active(3, true, f64::INFINITY, now);
        budget.pending_backlog(true, now);
        for i in 1..=20 {
            let at = now + Duration::from_millis(100 * i);
            budget.update(sample(at, i, 2000), Health::Healthy, at);
        }
        assert_eq!(budget.io_rate, 1600.0);
        assert_eq!(budget.changes, 1);
        for i in 21..=60 {
            let at = now + Duration::from_millis(100 * i);
            let mut old_work = sample(at, i, 2000);
            old_work.completed_through = 90;
            budget.update(old_work, Health::Healthy, at);
        }
        assert_eq!(budget.changes, 1);
        let at = now + Duration::from_secs(7);
        budget.update(sample(at, 70, 2000), Health::Healthy, at);
        assert_eq!(budget.changes, 2);
    }

    #[test]
    fn test_recovery_requires_sustained_grant_utilization_and_stops_when_idle() {
        let now = Instant::now();
        let mut budget = Budget::new(config(), now);
        budget.set_active(3, true, f64::INFINITY, now);
        budget.pending_backlog(true, now);
        for i in 1..=75 {
            let at = now + Duration::from_millis(100 * i);
            budget.refill(at);
            assert!(budget.elastic_eligible(3, 200));
            budget.charge(3, 200, false).unwrap();
            budget.update(sample(at, i, 100), Health::Healthy, at);
            budget.allocate(f64::INFINITY, at);
        }
        assert_eq!(budget.io_rate, 2100.0);
        assert_eq!(budget.last_good, Some(2000.0));
        assert_eq!(budget.changes, 1);
        budget.pending_backlog(false, now + Duration::from_millis(7500));
        for i in 76..=180 {
            let at = now + Duration::from_millis(100 * i);
            budget.update(sample(at, i, 100), Health::Healthy, at);
            budget.allocate(f64::INFINITY, at);
        }
        assert_eq!(budget.io_rate, 2100.0);
    }

    #[test]
    fn test_safety_recovery_counts_private_grants_and_consumes_each_window_once() {
        for safe in [1500.0_f64, 100.0, 2500.0] {
            let now = Instant::now();
            let mut config = config();
            config.policies[0].guard = 20.0;
            let mut budget = Budget::new(config, now);
            budget.set_active(1, true, safe, now);
            budget.set_active(3, true, safe, now);
            budget.pending_backlog(true, now);
            let guarantee = safe.min(200.0) / 10.0;
            let elastic = (safe - 200.0).clamp(0.0, 2000.0) / 10.0;
            for i in 1..=20 {
                let at = now + Duration::from_millis(100 * i);
                budget.refill(at);
                budget.charge(1, guarantee as u64, true).unwrap();
                if elastic > 0.0 {
                    budget.charge(3, elastic as u64, false).unwrap();
                }
                budget.update(sample(at, i, 100), Health::Healthy, at);
                budget.allocate(safe, at);
            }
            assert_eq!(budget.take_safety_probe(safe), safe < 2500.0);
            assert!(!budget.take_safety_probe(safe));
        }
    }

    #[test]
    fn test_store_recovery_uses_saturated_elastic_with_unused_guarantee() {
        let now = Instant::now();
        let mut budget = Budget::new(config(), now);
        let safe = 300.0;
        budget.set_active(1, true, safe, now);
        budget.set_active(3, true, safe, now);
        budget.pending_backlog(true, now);
        for i in 1..=20 {
            let at = now + Duration::from_millis(100 * i);
            budget.refill(at);
            budget.charge(1, 5, true).unwrap();
            budget.charge(3, 10, false).unwrap();
            budget.update(sample(at, i, 100), Health::Healthy, at);
            budget.allocate(safe, at);
        }
        assert!(budget.take_safety_probe(safe));
    }

    #[test]
    fn test_store_recovery_keeps_policy_sized_heads_through_small_partitions() {
        for safe in [100.0, 210.0] {
            let now = Instant::now();
            let mut budget = Budget::new(config(), now);
            budget.set_active(1, true, safe, now);
            budget.set_active(3, true, safe, now);
            budget.pending_backlog(true, now);
            assert!(!budget.oversized(3, 10));
            assert!(budget.safety_size_bound(3, 10));
            budget.safety_command_blocked = true;
            for i in 1..=20 {
                let at = now + Duration::from_millis(100 * i);
                budget.refill(at);
                budget.charge(1, 5, true).unwrap();
                budget.update(sample(at, i, 100), Health::Healthy, at);
                budget.allocate(safe, at);
            }
            assert!(budget.take_safety_probe(safe));
            budget.allocate(500.0, now + Duration::from_secs(2));
            assert!(!budget.safety_size_bound(3, 10));
        }
    }

    #[test]
    fn test_store_pressure_does_not_hide_a_configured_size_violation() {
        let now = Instant::now();
        let mut config = config();
        let mut policy = config.policies[0].clone();
        policy.tenant = 3;
        policy.guarantee = 0.0;
        policy.maximum = 30.0;
        policy.guard = 0.0;
        policy.pending_bytes = 0;
        policy.inflight_bytes = 0;
        policy.slots = 0;
        config.policies.push(policy);
        let mut budget = Budget::new(config, now);
        budget.set_active(3, true, 210.0, now);
        assert!(!budget.safety_size_bound(3, 10));
        assert!(budget.oversized(3, 10));
    }

    #[test]
    fn test_store_shortfall_has_no_elastic_rounding_credit() {
        let now = Instant::now();
        let mut config = config();
        config.seed = 400.0 * 1_048_576.0;
        config.maximum = config.seed;
        config.policies[0].guarantee = 20.0 * 1_048_576.0;
        config.policies[0].maximum = config.policies[0].guarantee;
        let mut budget = Budget::new(config, now);
        for safe in [8_001_274.315_504_993, 7_620_261.252_861_898] {
            budget.set_active(3, true, safe, now);
            budget.allocate(safe, now);
            assert_eq!(budget.effective_rate, 0.0);
            assert!(!budget.oversized(3, 100));
        }
    }

    #[test]
    fn test_unstarted_refunds_do_not_create_recovery_demand() {
        let now = Instant::now();
        let mut budget = Budget::new(config(), now);
        budget.set_active(3, true, f64::INFINITY, now);
        budget.pending_backlog(true, now);
        for i in 1..=75 {
            let at = now + Duration::from_millis(100 * i);
            budget.refill(at);
            let charge = budget.charge(3, 200, false).unwrap();
            budget.refund(3, charge, true);
            budget.update(sample(at, i, 100), Health::Healthy, at);
            budget.allocate(f64::INFINITY, at);
        }
        assert_eq!(budget.io_rate, 2000.0);
        assert_eq!(budget.window_utilization, 0.0);
    }

    #[test]
    fn test_bounded_live_queue_recovers_despite_bytes_variance() {
        let now = Instant::now();
        let mut budget = Budget::new(config(), now);
        budget.set_active(3, true, f64::INFINITY, now);
        budget.pending_backlog(true, now);
        for i in 1..=75 {
            let at = now + Duration::from_millis(100 * i);
            budget.refill(at);
            budget.charge(3, 200, false).unwrap();
            let mut observed = sample(at, i, 100);
            observed.queued_bytes = if (i / 10) % 2 == 0 { 16_384 } else { 4096 };
            observed.oldest_age = Duration::from_micros(100);
            budget.update(observed, Health::Healthy, at);
            budget.allocate(f64::INFINITY, at);
        }
        assert_eq!(budget.io_rate, 2100.0);
    }

    #[test]
    fn test_live_queue_delay_blocks_recovery_before_completed_histograms_catch_up() {
        let now = Instant::now();
        let mut budget = Budget::new(config(), now);
        budget.set_active(3, true, f64::INFINITY, now);
        budget.pending_backlog(true, now);
        for i in 1..=75 {
            let at = now + Duration::from_millis(100 * i);
            budget.refill(at);
            budget.charge(3, 200, false).unwrap();
            let mut observed = sample(at, i, 100);
            observed.oldest_age = Duration::from_micros(750);
            budget.update(observed, Health::Healthy, at);
            budget.allocate(f64::INFINITY, at);
        }
        assert_eq!(budget.io_rate, 2000.0);
    }

    #[test]
    fn test_high_queue_latency_without_growing_backlog_does_not_cut() {
        let now = Instant::now();
        let mut budget = Budget::new(config(), now);
        budget.set_active(3, true, f64::INFINITY, now);
        budget.pending_backlog(true, now);
        let queue_source = kvengine::write_pressure::RaftIoFeedback::default();
        let ticket = queue_source.start(1, 100);
        ticket.receive(Instant::now() + Duration::from_millis(20));
        queue_source.select(Instant::now(), 100);
        drop(ticket);
        let queue = queue_source
            .sample(Instant::now() + Duration::from_millis(200))
            .channel;
        for i in 1..=100 {
            let at = now + Duration::from_millis(100 * i);
            let mut feedback = sample(at, i, 100);
            feedback.channel = queue;
            feedback.queued_bytes = 4096;
            budget.update(feedback, Health::Healthy, at);
        }
        assert_eq!(budget.io_rate, 2000.0);
        assert_eq!(budget.changes, 0);
        assert_eq!(budget.decision_health, Health::Hold);
    }

    #[test]
    fn test_small_batch_service_floor_holds_even_with_elastic_demand() {
        let now = Instant::now();
        let mut budget = Budget::new(config(), now);
        budget.set_active(3, true, f64::INFINITY, now);
        budget.pending_backlog(true, now);
        let source = kvengine::write_pressure::RaftIoFeedback::default();
        for _ in 0..200 {
            source.finish_persist(Duration::from_millis(2), 1024);
        }
        let ticket = source.start(1, 100);
        ticket.receive(Instant::now());
        source.select(Instant::now(), 100);
        drop(ticket);
        let mut feedback = source.sample(Instant::now() + Duration::from_millis(101));
        feedback.elapsed = Duration::from_secs(2);
        feedback.oldest_age = Duration::ZERO;
        for i in 1..=100 {
            let at = now + Duration::from_millis(100 * i);
            feedback.observed_at = at;
            feedback.generation = i;
            budget.update(feedback, Health::Healthy, at);
        }
        assert_eq!(budget.io_rate, 2000.0);
        assert_eq!(budget.changes, 0);
        assert_eq!(budget.reason, "service_floor");
    }

    #[test]
    fn test_idle_and_stale_feedback_never_probe_or_forget_finite_ceiling() {
        let now = Instant::now();
        let mut budget = Budget::new(config(), now);
        budget.set_active(3, true, f64::INFINITY, now);
        for i in 1..=100 {
            let at = now + Duration::from_millis(100 * i);
            budget.update(sample(at, i, 100), Health::Healthy, at);
        }
        assert_eq!(budget.io_rate, 2000.0);
        assert_eq!(budget.changes, 0);
        let at = now + Duration::from_secs(11);
        budget.update(sample(now, 110, 2000), Health::Healthy, at);
        assert_eq!(budget.io_rate, 2000.0);
        assert_eq!(budget.reason, "stale");
    }

    #[test]
    fn test_single_stall_incident_stops_elastic_and_recovers_with_bounded_seed() {
        let now = Instant::now();
        let mut budget = Budget::new(config(), now);
        budget.set_active(3, true, f64::INFINITY, now);
        for i in 1..=30 {
            let at = now + Duration::from_millis(100 * i);
            let mut stalled = sample(at, i, 2000);
            stalled.oldest_age = Duration::from_millis(30);
            budget.update(stalled, Health::Healthy, at);
            budget.allocate(f64::INFINITY, at);
        }
        assert_eq!(budget.effective_rate, 0.0);
        assert_eq!(budget.changes, 1);
        for i in 31..=100 {
            let at = now + Duration::from_millis(100 * i);
            budget.update(sample(at, i, 100), Health::Healthy, at);
            budget.allocate(f64::INFINITY, at);
        }
        assert_eq!(budget.changes, 2);
        assert_eq!(budget.io_rate, 1600.0);
        assert!(!budget.stalled);
    }
}
