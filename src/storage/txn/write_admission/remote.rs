// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Source-local admission constraints for current Region replica destinations.
//! The same command must fit each relevant destination; rates are never
//! multiplied and a remote report cannot reduce unrelated Regions' Store R.

use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
    time::{Duration, Instant},
};

use kvengine::write_pressure::RaftIoSample;
use smallvec::SmallVec;
use tikv_util::write_pressure::{FollowerPressureFeedback, RemoteMemoryPressure};

use super::{
    budget::{Budget, Charge, Config},
    remote_policy::{Decision, Input, Policy},
};

const REFRESH_INTERVAL: Duration = Duration::from_millis(100);
const IDLE_TIMEOUT: Duration = Duration::from_secs(30);
const MAX_DESTINATIONS: usize = 4096;
const MAX_SCOPED_TENANT_RECORDS: usize = 8192 * 3;

/// None is unknown membership; Some(empty) is a known local-only replica set.
pub(super) type ReplicaResolver = Arc<dyn Fn(u64) -> Option<Vec<u64>> + Send + Sync>;

/// One feedback pass has a common pre-action base for independent pressure
/// candidates, and a post-action local ceiling for allocation and recovery.
#[derive(Clone, Copy, Debug)]
pub(super) struct LocalRates {
    pub current: f64,
    pub candidate_base: f64,
}

/// One executable pending head. Resource-blocked work must not earn recovery.
#[derive(Clone, Copy, Debug)]
pub(super) struct RouteWork {
    pub region: u64,
    pub tenant: u32,
    pub cost: u64,
    pub resources: bool,
}

/// Keeps the original destinations and token sources until the permit ends,
/// including after membership or mode changes. Common three-replica requests
/// do not allocate a reservation on the heap.
#[derive(Debug, Default)]
pub(super) struct RemoteReservation {
    charges: SmallVec<[(u64, Option<Charge>); 3]>,
}

impl RemoteReservation {
    pub(super) fn has_probe(&self) -> bool {
        self.charges
            .iter()
            .any(|(_, charge)| charge.is_some_and(|charge| charge.probe > 0.0))
    }
}

pub(super) struct RemoteStatus {
    pub store_id: u64,
    pub values: Vec<(&'static str, f64)>,
}

#[derive(Default)]
struct GrantRate {
    granted: f64,
    refunded: f64,
    previous_net: f64,
    since: Option<Instant>,
    last_rate: Option<f64>,
}

impl GrantRate {
    fn mode_changed(&mut self, now: Instant) {
        self.previous_net = self.granted - self.refunded;
        self.since = Some(now);
        self.last_rate = None;
    }

    fn sample(&mut self, now: Instant) -> Option<f64> {
        let since = self.since.get_or_insert(now);
        let elapsed = now.saturating_duration_since(*since);
        if elapsed >= Duration::from_secs(1) {
            let net = self.granted - self.refunded;
            self.last_rate = Some((net - self.previous_net).max(0.0) / elapsed.as_secs_f64());
            self.previous_net = net;
            self.since = Some(now);
        }
        self.last_rate
    }
}

struct Scope {
    policy: Policy,
    recovery_seed: u64,
    decision: Option<Decision>,
    budget: Option<Budget>,
    active: BTreeSet<u32>,
    /// A charged tenant stays alive even after its Region moves elsewhere.
    owned: BTreeMap<u32, usize>,
    last_report: Option<(RemoteMemoryPressure, Instant)>,
    tenant_limit_hits: u64,
    grants: GrantRate,
    last_interest: Instant,
}

impl Scope {
    fn new(now: Instant, recovery_seed: u64) -> Self {
        Self {
            policy: Policy::with_recovery_phase(now, recovery_seed),
            recovery_seed,
            decision: None,
            budget: None,
            active: BTreeSet::new(),
            owned: BTreeMap::new(),
            last_report: None,
            tenant_limit_hits: 0,
            grants: GrantRate::default(),
            last_interest: now,
        }
    }

    fn stopped(&self) -> bool {
        self.decision.is_some_and(|decision| decision.stop)
    }

    fn normal_eligible(&self, tenant: u32, cost: u64) -> bool {
        if self.stopped() || !self.active.contains(&tenant) {
            return false;
        }
        self.budget.as_ref().is_none_or(|budget| {
            budget.guarantee_candidate(tenant, cost).is_some()
                || budget.elastic_eligible(tenant, cost)
        })
    }

    fn probe_eligible(&self, tenant: u32, cost: u64, now: Instant) -> bool {
        !self.stopped()
            && self.decision.is_some_and(|decision| decision.fresh_safe)
            && self
                .budget
                .as_ref()
                .is_some_and(|budget| budget.probe_eligible(tenant, cost, now))
    }

    fn tenant_record_count(&self) -> usize {
        self.budget
            .as_ref()
            .map_or(self.active.len(), |budget| budget.tenant_record_count())
    }
}

// The running count is conservative between 100 ms reconciliations: ordinary
// ledger pruning may free records, but no new registration may exceed it.
fn reserve_tenant_record(budget: Option<&Budget>, tenant: u32, records: &mut usize) -> bool {
    if budget.is_some_and(|budget| budget.contains_tenant(tenant)) {
        return true;
    }
    if *records >= MAX_SCOPED_TENANT_RECORDS
        || budget.is_some_and(|budget| !budget.accepts_tenant(tenant))
    {
        return false;
    }
    *records += 1;
    true
}

struct Route {
    stores: SmallVec<[u64; 3]>,
    refreshed_at: Instant,
    overflow: bool,
    unknown: bool,
}

/// Destination policies and their local ledgers. This owns no Region queues,
/// distributed credits, or guarantee leases.
#[derive(Default)]
pub(super) struct RemoteConstraints {
    config: Option<Config>,
    feedback: Option<FollowerPressureFeedback>,
    resolver: Option<ReplicaResolver>,
    routes: BTreeMap<u64, Route>,
    scopes: BTreeMap<u64, Scope>,
    enforcing: bool,
    tenant_records: usize,
    metadata_limit_hits: u64,
    recovery_source_seed: u64,
}

impl RemoteConstraints {
    pub(super) fn configure(
        &mut self,
        config: Config,
        feedback: FollowerPressureFeedback,
        resolver: ReplicaResolver,
        now: Instant,
    ) {
        for scope in self.scopes.values_mut() {
            if let Some(budget) = &mut scope.budget {
                budget.config = config.clone();
                budget.reset_positive(now);
            }
        }
        self.recovery_source_seed = feedback.snapshot(now).local.boot_generation;
        self.config = Some(config);
        self.feedback = Some(feedback);
        self.resolver = Some(resolver);
    }

    pub(super) fn is_enabled(&self) -> bool {
        self.config.is_some()
    }

    pub(super) fn has_debt(&self) -> bool {
        self.scopes.values().any(|scope| {
            scope
                .budget
                .as_ref()
                .is_some_and(|budget| budget.has_debt() || budget.probe_outstanding())
        })
    }

    pub(super) fn has_safety_stop(&self) -> bool {
        self.scopes.values().any(Scope::stopped)
    }

    /// A guarded cost-model replacement cannot reinterpret an old numeric cap.
    /// Transport identity survives; ordinary mode changes never use this reset.
    pub(super) fn reconfigure_cost(&mut self, config: Config, now: Instant) {
        assert!(!self.enforcing && !self.has_debt() && !self.has_safety_stop());
        for scope in self.scopes.values_mut() {
            assert!(scope.owned.is_empty());
            scope.policy = Policy::with_recovery_phase(now, scope.recovery_seed);
            scope.decision = None;
            scope.budget = None;
            scope.active.clear();
            scope.grants = GrantRate::default();
        }
        self.routes.clear();
        self.config = Some(config);
        self.tenant_records = 0;
    }

    /// New requests install routing before a same-tick fast grant. Subsequent
    /// controller ticks re-resolve only active Regions; no full peer scan.
    pub(super) fn ensure_route(&mut self, region: u64, tenant: u32, now: Instant) {
        if !self.is_enabled() {
            return;
        }
        if self.routes.get(&region).is_none_or(|route| {
            now.saturating_duration_since(route.refreshed_at) >= REFRESH_INTERVAL
        }) {
            self.refresh_route(region, now);
        }
        let Some(route) = self.routes.get(&region) else {
            return;
        };
        for store_id in &route.stores {
            let Some(scope) = self.scopes.get_mut(store_id) else {
                continue;
            };
            let stopped = scope.stopped();
            scope.last_interest = now;
            if !scope.active.contains(&tenant)
                && !reserve_tenant_record(scope.budget.as_ref(), tenant, &mut self.tenant_records)
            {
                scope.tenant_limit_hits += 1;
                self.metadata_limit_hits += 1;
                continue;
            }
            if scope.active.insert(tenant) {
                if let Some(budget) = &mut scope.budget {
                    if !self.enforcing || stopped {
                        budget.pause(now);
                    }
                    budget.set_active(tenant, true, now);
                }
            }
            scope.last_interest = now;
        }
    }

    fn refresh_route(&mut self, region: u64, now: Instant) {
        let Some(resolved) = self.resolver.as_ref().unwrap()(region) else {
            let route = self.routes.entry(region).or_insert_with(|| Route {
                stores: SmallVec::new(),
                refreshed_at: now,
                overflow: false,
                unknown: true,
            });
            route.refreshed_at = now;
            route.unknown = true;
            self.feedback
                .as_ref()
                .unwrap()
                .observe_replica_stores(&route.stores, now);
            return;
        };
        let mut stores: SmallVec<[u64; 3]> =
            resolved.into_iter().filter(|store| *store != 0).collect();
        stores.sort_unstable();
        stores.dedup();
        self.feedback
            .as_ref()
            .unwrap()
            .observe_replica_stores(&stores, now);
        let mut overflow = false;
        for store_id in &stores {
            if let Some(scope) = self.scopes.get_mut(store_id) {
                scope.last_interest = now;
            } else if self.scopes.len() < MAX_DESTINATIONS {
                let seed = self.recovery_source_seed ^ store_id.wrapping_mul(0x9e37_79b9_7f4a_7c15);
                self.scopes.insert(*store_id, Scope::new(now, seed));
            } else {
                overflow = true;
            }
        }
        self.routes.insert(
            region,
            Route {
                stores,
                refreshed_at: now,
                overflow,
                unknown: false,
            },
        );
    }

    pub(super) fn update(
        &mut self,
        demand: &[RouteWork],
        inflight: &BTreeMap<(u64, u32), usize>,
        local_rates: LocalRates,
        local_safe: bool,
        io: Option<RaftIoSample>,
        now: Instant,
    ) {
        let Some(config) = self.config.clone() else {
            return;
        };
        self.tenant_records = self.scopes.values().map(Scope::tenant_record_count).sum();
        let regions: BTreeSet<_> = demand
            .iter()
            .map(|work| work.region)
            .chain(inflight.keys().map(|(region, _)| *region))
            .collect();
        self.routes.retain(|region, _| regions.contains(region));
        for region in regions {
            self.refresh_route(region, now);
        }
        let mut active: BTreeMap<u64, BTreeSet<u32>> = BTreeMap::new();
        let mut executable: BTreeMap<u64, Vec<RouteWork>> = BTreeMap::new();
        for (region, tenant) in demand
            .iter()
            .map(|work| (work.region, work.tenant))
            .chain(inflight.keys().copied())
        {
            if let Some(route) = self.routes.get(&region) {
                for store_id in &route.stores {
                    active.entry(*store_id).or_default().insert(tenant);
                }
            }
        }
        let reports: BTreeMap<_, _> = self
            .feedback
            .as_ref()
            .unwrap()
            .snapshot(now)
            .remote
            .into_iter()
            .map(|report| (report.store_id, report))
            .collect();
        for work in demand.iter().filter(|work| work.resources) {
            if let Some(route) = self.routes.get(&work.region) {
                if route.unknown || route.overflow {
                    continue;
                }
                // Demand blocked by another destination's safety state cannot
                // justify raising this cap. Credit alone must not block this
                // test: guarantee-only workloads still need bounded recovery.
                let safe = route.stores.iter().all(|store| {
                    self.scopes.get(store).is_some_and(|scope| !scope.stopped())
                        && reports
                            .get(store)
                            .is_some_and(super::remote_policy::report_has_recovery_headroom)
                });
                if !safe {
                    continue;
                }
                for store in &route.stores {
                    executable.entry(*store).or_default().push(*work);
                }
            }
        }
        for (store_id, scope) in &mut self.scopes {
            let stopped = scope.stopped();
            let mut desired = active.remove(store_id).unwrap_or_default();
            desired.extend(scope.owned.keys().copied());
            if let Some(budget) = &mut scope.budget {
                if !self.enforcing || stopped {
                    budget.pause(now);
                } else {
                    budget.refill(now);
                }
                for tenant in scope.active.difference(&desired) {
                    budget.set_active(*tenant, false, now);
                }
                let mut rejected = SmallVec::<[u32; 4]>::new();
                for tenant in desired.difference(&scope.active) {
                    if reserve_tenant_record(Some(budget), *tenant, &mut self.tenant_records) {
                        budget.set_active(*tenant, true, now);
                    } else {
                        scope.tenant_limit_hits += 1;
                        self.metadata_limit_hits += 1;
                        rejected.push(*tenant);
                    }
                }
                for tenant in rejected {
                    desired.remove(&tenant);
                }
            } else {
                let mut rejected = SmallVec::<[u32; 4]>::new();
                for tenant in desired.difference(&scope.active) {
                    if !reserve_tenant_record(None, *tenant, &mut self.tenant_records) {
                        scope.tenant_limit_hits += 1;
                        self.metadata_limit_hits += 1;
                        rejected.push(*tenant);
                    }
                }
                for tenant in rejected {
                    desired.remove(&tenant);
                }
            }
            scope.active = desired;
            let pending = executable.get(store_id).is_some_and(|work| {
                work.iter()
                    .any(|work| !scope.normal_eligible(work.tenant, work.cost))
            });
            let unknown = RemoteMemoryPressure {
                store_id: *store_id,
                boot_generation: 0,
                epoch: 0,
                age: Duration::MAX,
                sample: None,
            };
            if let Some(report) = reports.get(store_id) {
                scope.last_report = Some((report.clone(), now));
            }
            if !self.enforcing {
                // Off/DryRun transport remains live, but unregulated writes
                // cannot justify imaginary cuts or earn Auto recovery time.
                continue;
            }
            let decision = scope.policy.update(
                reports.get(store_id).unwrap_or(&unknown),
                Input {
                    local_rate: local_rates.current,
                    candidate_base_rate: local_rates.candidate_base,
                    nominal_guarantee: config.guarantee_rate
                        * scope
                            .budget
                            .as_ref()
                            .map_or(scope.active.len(), |budget| budget.active_count())
                            as f64,
                    demand: pending,
                    local_safe,
                    admitted_cost_rate: scope.grants.sample(now),
                },
                now,
            );
            if scope.budget.is_none() && (decision.rate.is_some() || decision.stop) {
                let mut budget = Budget::new(config.clone(), now);
                for tenant in &scope.active {
                    budget.set_active(*tenant, true, now);
                }
                scope.budget = Some(budget);
            }
            if let Some(budget) = &mut scope.budget {
                if scope.decision.is_some_and(|old| old.stop != decision.stop) {
                    budget.reset_positive(now);
                }
                if self.enforcing && !decision.stop {
                    if let Some(io) = io {
                        budget.update(io, now);
                    }
                    budget.allocate(
                        decision
                            .rate
                            .unwrap_or(local_rates.current)
                            .min(local_rates.current),
                        now,
                    );
                } else {
                    budget.pause(now);
                }
            }
            scope.decision = Some(decision);
        }
        self.scopes.retain(|_, scope| {
            now.saturating_duration_since(scope.last_interest) <= IDLE_TIMEOUT
                || !scope.owned.is_empty()
                || scope.budget.as_ref().is_some_and(|budget| {
                    budget.has_debt() || budget.probe_outstanding()
                })
                // A never-restricted Unknown scope has no safety state to
                // forget. Established caps/stops survive stale telemetry.
                || scope.decision.is_some_and(|decision| {
                    decision.stop
                        || decision.rate.is_some_and(|rate| {
                            !decision.fresh_safe || rate < local_rates.current
                        })
                })
        });
        self.tenant_records = self.scopes.values().map(Scope::tenant_record_count).sum();
    }

    pub(super) fn eligible(
        &self,
        region: u64,
        tenant: u32,
        cost: u64,
        allow_probe: bool,
        now: Instant,
    ) -> bool {
        if !self.is_enabled() {
            return true;
        }
        let Some(route) = self.routes.get(&region) else {
            return false;
        };
        !route.overflow
            && !route.unknown
            && route.stores.iter().all(|store| {
                let scope = &self.scopes[store];
                scope.normal_eligible(tenant, cost)
                    || (allow_probe && scope.probe_eligible(tenant, cost, now))
            })
    }

    /// Safety eligibility only. Private pending work waiting for its earned
    /// tokens still blocks a competing probe, while a stopped destination
    /// cannot block another Region's otherwise safe probe.
    pub(super) fn route_open(&self, region: u64) -> bool {
        !self.is_enabled()
            || self.routes.get(&region).is_some_and(|route| {
                !route.overflow
                    && !route.unknown
                    && route
                        .stores
                        .iter()
                        .all(|store| self.scopes.get(store).is_some_and(|scope| !scope.stopped()))
            })
    }

    pub(super) fn charge(
        &mut self,
        region: u64,
        tenant: u32,
        cost: u64,
        allow_probe: bool,
        now: Instant,
    ) -> Option<RemoteReservation> {
        if !self.is_enabled() {
            return Some(RemoteReservation::default());
        }
        if !self.eligible(region, tenant, cost, allow_probe, now) {
            return None;
        }
        let mut reservation = RemoteReservation::default();
        for store in &self.routes[&region].stores {
            let scope = self.scopes.get_mut(store).unwrap();
            let normal = scope.normal_eligible(tenant, cost);
            let charge = if let Some(budget) = &mut scope.budget {
                let charge = if normal {
                    let private = budget.guarantee_candidate(tenant, cost).is_some();
                    budget.charge(tenant, cost, private)
                } else {
                    budget.charge_probe(tenant, cost, now)
                };
                // All ledgers were checked above under the same controller
                // lock. No partial reservation can escape this transition.
                Some(charge.expect("checked remote budget eligibility"))
            } else {
                None
            };
            scope.grants.granted += cost as f64;
            *scope.owned.entry(tenant).or_default() += 1;
            reservation.charges.push((*store, charge));
        }
        Some(reservation)
    }

    pub(super) fn complete(
        &mut self,
        reservation: RemoteReservation,
        tenant: u32,
        cost: u64,
        started: bool,
        current_epoch: bool,
        now: Instant,
    ) {
        for (store, charge) in reservation.charges {
            let scope = self
                .scopes
                .get_mut(&store)
                .expect("live remote permit scope");
            let stopped = scope.stopped();
            if let Some(budget) = &mut scope.budget {
                if self.enforcing && !stopped {
                    budget.refill(now);
                } else {
                    budget.pause(now);
                }
                if let Some(charge) = charge {
                    if charge.probe > 0.0 {
                        budget.complete_probe(charge, started, now);
                    } else if !started {
                        budget.refund(tenant, charge, current_epoch);
                    }
                }
            }
            if !started {
                scope.grants.refunded += cost as f64;
            }
            let count = scope.owned.get_mut(&tenant).expect("owned remote tenant");
            *count -= 1;
            if *count == 0 {
                scope.owned.remove(&tenant);
            }
        }
    }

    pub(super) fn probe_outstanding(&self) -> bool {
        self.scopes.values().any(|scope| {
            scope
                .budget
                .as_ref()
                .is_some_and(|budget| budget.probe_outstanding())
        })
    }

    /// Every scheduler visit advances rate time; private service must not be
    /// quantized to the slower pressure-observation tick.
    pub(super) fn refill(&mut self, now: Instant) {
        for scope in self.scopes.values_mut() {
            let stopped = scope.stopped();
            if let Some(budget) = &mut scope.budget {
                if self.enforcing && !stopped {
                    budget.refill(now);
                } else {
                    budget.pause(now);
                }
            }
        }
    }

    pub(super) fn mode_changed(&mut self, enforcing: bool, now: Instant) {
        self.enforcing = enforcing;
        for scope in self.scopes.values_mut() {
            scope.policy.pause(now);
            scope.grants.mode_changed(now);
            if let Some(decision) = &mut scope.decision {
                decision.fresh_safe = false;
                decision.action = "mode_pause";
            }
            if let Some(budget) = &mut scope.budget {
                budget.reset_positive(now);
            }
        }
    }

    pub(super) fn wait(
        &self,
        region: u64,
        tenant: u32,
        cost: u64,
        _now: Instant,
    ) -> Option<Duration> {
        if !self.is_enabled() {
            return Some(Duration::ZERO);
        }
        let route = self.routes.get(&region)?;
        if route.overflow || route.unknown {
            return Some(REFRESH_INTERVAL);
        }
        route.stores.iter().try_fold(Duration::ZERO, |wait, store| {
            let scope = &self.scopes[store];
            if scope.stopped() || !scope.active.contains(&tenant) {
                Some(wait.max(REFRESH_INTERVAL))
            } else if let Some(budget) = &scope.budget {
                scope.active.contains(&tenant).then_some(())?;
                budget.wait(tenant, cost).map(|delay| wait.max(delay))
            } else {
                Some(wait)
            }
        })
    }

    pub(super) fn status(&self, now: Instant) -> Vec<RemoteStatus> {
        let mut status: Vec<_> = self
            .scopes
            .iter()
            .map(|(store_id, scope)| {
                let mut values = scope.policy.status(now);
                values.extend([
                    ("grant_rate", scope.grants.last_rate.unwrap_or(f64::NAN)),
                    ("granted_cost", scope.grants.granted),
                    ("refunded_cost", scope.grants.refunded),
                    ("active_tenants", scope.active.len() as f64),
                    ("owned_permits", scope.owned.values().sum::<usize>() as f64),
                    ("ledger_enabled", u8::from(scope.budget.is_some()) as f64),
                    ("tenant_limit_hits", scope.tenant_limit_hits as f64),
                ]);
                for action in [
                    "elastic_cut",
                    "guarantee_cut",
                    "recovery_failed",
                    "recover",
                    "safety_stop",
                    "safety_reopen",
                    "ineffective_relief",
                    "unknown",
                ] {
                    values.push((
                        action,
                        u8::from(scope.decision.is_some_and(|d| d.action == action)) as f64,
                    ));
                }
                if let Some((report, sampled_at)) = &scope.last_report {
                    values.extend([
                        ("report_epoch", report.epoch as f64),
                        ("report_boot_generation", report.boot_generation as f64),
                        (
                            "report_age_seconds",
                            report
                                .age
                                .saturating_add(now.saturating_duration_since(*sampled_at))
                                .as_secs_f64(),
                        ),
                        (
                            "report_memtable_bytes",
                            report.sample.map_or(f64::NAN, |s| s.memtable_bytes as f64),
                        ),
                        (
                            "report_soft_limit_bytes",
                            report
                                .sample
                                .map_or(f64::NAN, |s| s.soft_limit_bytes as f64),
                        ),
                        (
                            "report_hard_limit_bytes",
                            report
                                .sample
                                .map_or(f64::NAN, |s| s.hard_limit_bytes as f64),
                        ),
                        (
                            "report_process_pressure",
                            report
                                .sample
                                .map_or(f64::NAN, |s| u8::from(s.process_memory_pressure) as f64),
                        ),
                    ]);
                }
                if let Some(budget) = &scope.budget {
                    let partition_tenants = budget.active_count();
                    values.extend([
                        ("allocated_rate", budget.total_rate),
                        ("guaranteed_rate", budget.guaranteed_rate()),
                        ("guarantee_partition_tenants", partition_tenants as f64),
                        (
                            "effective_guarantee_per_tenant",
                            if partition_tenants == 0 {
                                0.0
                            } else {
                                budget.guaranteed_rate() / partition_tenants as f64
                            },
                        ),
                        ("elastic_rate", budget.effective_rate),
                        ("probe_debt", budget.probe_debt()),
                        ("total_tokens", budget.total_tokens()),
                    ]);
                }
                RemoteStatus {
                    store_id: *store_id,
                    values,
                }
            })
            .collect();
        // Store zero is the route-registry aggregate, never a destination.
        status.push(RemoteStatus {
            store_id: 0,
            values: vec![
                ("active_routes", self.routes.len() as f64),
                ("enforcing", u8::from(self.enforcing) as f64),
                ("tenant_records", self.tenant_records as f64),
                ("tenant_record_limit", MAX_SCOPED_TENANT_RECORDS as f64),
                ("metadata_limit_hits", self.metadata_limit_hits as f64),
                (
                    "unknown_routes",
                    self.routes.values().filter(|r| r.unknown).count() as f64,
                ),
                (
                    "overflow_routes",
                    self.routes.values().filter(|r| r.overflow).count() as f64,
                ),
            ],
        });
        status
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;

    use super::*;

    type Routes = Arc<Mutex<BTreeMap<u64, Vec<u64>>>>;

    fn unchanged_rates(rate: f64) -> LocalRates {
        LocalRates {
            current: rate,
            candidate_base: rate,
        }
    }

    fn constraints(now: Instant) -> (RemoteConstraints, Routes) {
        let routes = Arc::new(Mutex::new(BTreeMap::from([
            (10, vec![2]),
            (20, vec![3]),
            (30, vec![2]),
        ])));
        let resolver_routes = routes.clone();
        let feedback = FollowerPressureFeedback::default();
        feedback.initialize_store(1);
        let mut remote = RemoteConstraints::default();
        remote.configure(
            super::super::budget::tests::config(),
            feedback,
            Arc::new(move |region| resolver_routes.lock().unwrap().get(&region).cloned()),
            now,
        );
        remote.mode_changed(true, now);
        (remote, routes)
    }

    fn constrain(remote: &mut RemoteConstraints, store: u64, rate: f64, now: Instant) {
        let scope = remote.scopes.get_mut(&store).unwrap();
        let mut budget = Budget::new(remote.config.as_ref().unwrap().clone(), now);
        for tenant in &scope.active {
            budget.set_active(*tenant, true, now);
        }
        budget.allocate(rate, now);
        scope.budget = Some(budget);
        scope.decision = Some(Decision {
            rate: Some(rate),
            stop: false,
            fresh_safe: true,
            action: "test",
        });
    }

    #[test]
    fn test_destination_recovery_phase_survives_cost_unit_reset() {
        let now = Instant::now();
        let (mut remote, _) = constraints(now);
        remote.recovery_source_seed = 123;
        remote.ensure_route(10, 1, now);
        remote.ensure_route(20, 1, now);
        let phase = |scope: &Scope| {
            scope
                .policy
                .status(now)
                .into_iter()
                .find(|(name, _)| *name == "recovery_phase_fraction")
                .unwrap()
                .1
        };
        let before = phase(&remote.scopes[&2]);
        assert_ne!(before, phase(&remote.scopes[&3]));
        remote.mode_changed(false, now);
        remote.reconfigure_cost(remote.config.clone().unwrap(), now);
        assert_eq!(before, phase(&remote.scopes[&2]));
    }

    #[test]
    fn test_remote_pressure_preserves_unrelated_region_and_private_share() {
        let now = Instant::now();
        let (mut remote, _) = constraints(now);
        remote.ensure_route(10, 1, now);
        remote.ensure_route(20, 1, now);
        remote.ensure_route(30, 2, now);
        constrain(&mut remote, 2, 200.0, now);
        let later = now + Duration::from_millis(100);
        remote.refill(later);
        assert!(!remote.eligible(10, 1, 100, false, later));
        assert!(remote.eligible(20, 1, 100, false, later));
        assert!(remote.eligible(30, 2, 5, false, later));
        let reservation = remote.charge(30, 2, 5, false, later).unwrap();
        assert!(!reservation.has_probe());
        remote.complete(reservation, 2, 5, true, true, later);
    }

    #[test]
    fn test_membership_change_keeps_original_charge_until_refund() {
        let now = Instant::now();
        let (mut remote, routes) = constraints(now);
        remote.ensure_route(10, 1, now);
        constrain(&mut remote, 2, 2_000.0, now);
        let later = now + Duration::from_millis(100);
        remote.refill(later);
        let reservation = remote.charge(10, 1, 5, false, later).unwrap();
        routes.lock().unwrap().insert(10, vec![3]);
        remote.update(
            &[],
            &BTreeMap::from([((10, 1), 1)]),
            unchanged_rates(2_000.0),
            false,
            None,
            later,
        );
        assert_eq!(remote.routes[&10].stores.as_slice(), &[3]);
        assert_eq!(remote.scopes[&2].owned.get(&1), Some(&1));
        remote.complete(reservation, 1, 5, false, true, later);
        assert!(remote.scopes[&2].owned.is_empty());
        assert_eq!(remote.scopes[&2].grants.refunded, 5.0);
        assert_eq!(remote.scopes[&3].grants.refunded, 0.0);
    }

    #[test]
    fn test_off_pause_preserves_debt_and_old_refund_cannot_mint_credit() {
        let now = Instant::now();
        let (mut remote, _) = constraints(now);
        remote.ensure_route(10, 1, now);
        constrain(&mut remote, 2, 2_000.0, now);
        let granted = now + Duration::from_secs(1);
        remote.refill(granted);
        let reservation = remote.charge(10, 1, 190, false, granted).unwrap();
        assert!(remote.has_debt());
        remote.mode_changed(false, granted);
        let later = granted + Duration::from_secs(60);
        remote.refill(later);
        assert!(remote.has_debt());
        assert_eq!(
            remote.scopes[&2].budget.as_ref().unwrap().total_tokens(),
            0.0
        );
        remote.complete(reservation, 1, 190, false, false, later);
        let budget = remote.scopes[&2].budget.as_ref().unwrap();
        assert!(!budget.has_debt());
        assert_eq!(budget.total_tokens(), 0.0);
        assert_eq!(budget.tenant_status().next().unwrap().elastic_tokens, 0.0);
    }

    #[test]
    fn test_private_refill_uses_scheduler_visits_between_feedback_ticks() {
        let now = Instant::now();
        let (mut remote, _) = constraints(now);
        remote.ensure_route(10, 1, now);
        constrain(&mut remote, 2, 200.0, now);
        for millis in [25, 50, 75] {
            let at = now + Duration::from_millis(millis);
            remote.refill(at);
            let reservation = remote.charge(10, 1, 5, false, at).unwrap();
            remote.complete(reservation, 1, 5, true, true, at);
        }
        assert_eq!(remote.scopes[&2].grants.granted, 15.0);
    }

    #[test]
    fn test_unrestricted_destination_has_no_second_token_wait() {
        let now = Instant::now();
        let (mut remote, _) = constraints(now);
        remote.ensure_route(10, 1, now);
        assert!(remote.scopes[&2].budget.is_none());
        let reservation = remote.charge(10, 1, 800, false, now).unwrap();
        remote.complete(reservation, 1, 800, false, true, now);
        assert_eq!(remote.scopes[&2].grants.granted, 800.0);
        assert_eq!(remote.scopes[&2].grants.refunded, 800.0);
        assert!(remote.scopes[&2].budget.is_none());
    }

    #[test]
    fn test_recovery_demand_requires_all_route_destinations_safe() {
        let now = Instant::now();
        let (mut remote, routes) = constraints(now);
        routes.lock().unwrap().insert(10, vec![2, 3]);
        routes.lock().unwrap().insert(20, vec![2]);
        remote.ensure_route(10, 1, now);
        let leader = remote.feedback.as_ref().unwrap().clone();
        let a = FollowerPressureFeedback::default();
        a.initialize_store(2);
        let b = FollowerPressureFeedback::default();
        b.initialize_store(3);
        let blocked = [RouteWork {
            region: 10,
            tenant: 1,
            cost: 800,
            resources: true,
        }];
        let tick = |remote: &mut RemoteConstraints, at: Instant, bytes_a, demand: &[RouteWork]| {
            for (follower, bytes) in [(&a, bytes_a), (&b, 200)] {
                follower.record_local(
                    tikv_util::write_pressure::StoreMemoryPressure {
                        memtable_bytes: bytes,
                        soft_limit_bytes: 100,
                        hard_limit_bytes: 200,
                        process_memory_pressure: false,
                    },
                    at,
                );
            }
            for message in leader.messages_to_send(at) {
                if message.get_to_peer().get_store_id() == 2 {
                    assert!(a.handle_message(&message, at));
                } else {
                    assert!(b.handle_message(&message, at));
                }
            }
            for follower in [&a, &b] {
                for message in follower.messages_to_send(at) {
                    assert!(leader.handle_message(&message, at));
                }
            }
            remote.update(
                demand,
                &BTreeMap::new(),
                unchanged_rates(2_000.0),
                true,
                None,
                at,
            );
        };
        let recoveries = |remote: &RemoteConstraints, at| {
            remote.scopes[&2]
                .policy
                .status(at)
                .into_iter()
                .find(|(name, _)| *name == "recoveries_total")
                .unwrap()
                .1
        };

        // Establish A's cap while B is stopped. A's later low water cannot
        // make the same blocked Region executable recovery demand.
        for i in 0..=64 {
            let at = now + Duration::from_millis(i * 250);
            tick(&mut remote, at, if i <= 12 { 110 } else { 50 }, &blocked);
        }
        let at = now + Duration::from_secs(16);
        assert!(remote.scopes[&3].stopped());
        assert!(remote.scopes[&2].decision.unwrap().rate.is_some());
        assert_eq!(recoveries(&remote, at), 0.0);

        // Another Region using only A can earn recovery; B must not freeze
        // all traffic to an otherwise healthy destination.
        let unrelated = [RouteWork {
            region: 20,
            ..blocked[0]
        }];
        for i in 65..=112 {
            let at = now + Duration::from_millis(i * 250);
            tick(&mut remote, at, 50, &unrelated);
        }
        assert!(recoveries(&remote, now + Duration::from_secs(28)) > 0.0);
        assert!(remote.scopes[&3].stopped());
    }

    #[test]
    fn test_unknown_membership_cannot_erase_old_destination_constraint() {
        let now = Instant::now();
        let (mut remote, routes) = constraints(now);
        remote.ensure_route(10, 1, now);
        constrain(&mut remote, 2, 200.0, now);
        routes.lock().unwrap().remove(&10);
        let later = now + REFRESH_INTERVAL;
        remote.ensure_route(10, 1, later);
        assert!(remote.routes[&10].unknown);
        assert_eq!(remote.routes[&10].stores.as_slice(), &[2]);
        assert!(!remote.route_open(10));
        assert!(!remote.eligible(10, 1, 1, false, later));
        assert!(remote.scopes[&2].budget.is_some());

        // Known local-only membership is different from missing metadata.
        routes.lock().unwrap().insert(10, Vec::new());
        let later = later + REFRESH_INTERVAL;
        remote.ensure_route(10, 1, later);
        assert!(remote.route_open(10));
        assert!(remote.eligible(10, 1, 1, false, later));
    }

    #[test]
    fn test_unknown_new_route_is_not_treated_as_a_local_only_region() {
        let now = Instant::now();
        let (mut remote, _) = constraints(now);
        remote.ensure_route(999, 1, now);
        assert!(!remote.route_open(999));
        assert!(!remote.eligible(999, 1, 1, true, now));
        assert!(remote.charge(999, 1, 1, true, now).is_none());
    }

    #[test]
    fn test_off_reports_refresh_without_cutting_or_earning_auto_recovery() {
        let now = Instant::now();
        let (mut remote, _) = constraints(now);
        remote.ensure_route(10, 1, now);
        let leader = remote.feedback.as_ref().unwrap().clone();
        let follower = FollowerPressureFeedback::default();
        follower.initialize_store(2);
        let work = [RouteWork {
            region: 10,
            tenant: 1,
            cost: 5,
            resources: true,
        }];
        let sample = |bytes| tikv_util::write_pressure::StoreMemoryPressure {
            memtable_bytes: bytes,
            soft_limit_bytes: 100,
            hard_limit_bytes: 200,
            process_memory_pressure: false,
        };
        let deliver = |at, bytes| {
            for subscription in leader.messages_to_send(at) {
                follower.handle_message(&subscription, at);
            }
            follower.record_local(sample(bytes), at);
            for report in follower.messages_to_send(at) {
                leader.handle_message(&report, at);
            }
        };
        deliver(now, 50);
        remote.update(
            &work,
            &BTreeMap::new(),
            unchanged_rates(2_000.0),
            true,
            None,
            now,
        );
        assert!(remote.scopes[&2].decision.unwrap().rate.is_none());
        remote.mode_changed(false, now);
        for tick in 1..=40 {
            let at = now + Duration::from_millis(250 * tick);
            deliver(at, 150 + tick);
            remote.update(
                &work,
                &BTreeMap::new(),
                unchanged_rates(2_000.0),
                true,
                None,
                at,
            );
            let decision = remote.scopes[&2].decision.unwrap();
            assert!(decision.rate.is_none());
            assert!(!decision.stop);
        }
        let at = now + Duration::from_secs(10);
        remote.mode_changed(true, at);
        remote.update(
            &work,
            &BTreeMap::new(),
            unchanged_rates(2_000.0),
            true,
            None,
            at,
        );
        let status = remote.scopes[&2].policy.status(at);
        assert_eq!(
            status
                .iter()
                .find(|(kind, _)| *kind == "cuts_total")
                .unwrap()
                .1,
            0.0
        );
        assert_eq!(
            status
                .iter()
                .find(|(kind, _)| *kind == "recoveries_total")
                .unwrap()
                .1,
            0.0
        );
        assert_eq!(
            status
                .iter()
                .find(|(kind, _)| *kind == "stops_total")
                .unwrap()
                .1,
            0.0
        );
    }

    #[test]
    fn test_metadata_limit_blocks_only_new_scoped_tenant_registration() {
        let now = Instant::now();
        let (mut remote, _) = constraints(now);
        remote.ensure_route(10, 1, now);
        remote.tenant_records = MAX_SCOPED_TENANT_RECORDS;
        remote.ensure_route(20, 2, now);
        assert!(remote.eligible(10, 1, 5, false, now));
        assert!(!remote.eligible(20, 2, 5, false, now));
        assert_eq!(remote.wait(20, 2, 5, now), Some(REFRESH_INTERVAL));
        assert!(remote.scopes[&3].active.is_empty());
        assert_eq!(remote.metadata_limit_hits, 1);
    }

    #[test]
    fn test_feedback_tick_cannot_build_more_than_total_scoped_record_limit() {
        let now = Instant::now();
        let (mut remote, routes) = constraints(now);
        routes
            .lock()
            .unwrap()
            .extend([(40, vec![4]), (50, vec![5])]);
        let mut demand = Vec::new();
        for region in [10, 20, 40] {
            for tenant in 0..8192 {
                demand.push(RouteWork {
                    region,
                    tenant,
                    cost: 5,
                    resources: true,
                });
            }
        }
        demand.push(RouteWork {
            region: 50,
            tenant: 0,
            cost: 5,
            resources: true,
        });
        remote.update(
            &demand,
            &BTreeMap::new(),
            unchanged_rates(2_000.0),
            false,
            None,
            now,
        );
        assert_eq!(remote.tenant_records, MAX_SCOPED_TENANT_RECORDS);
        assert_eq!(
            remote
                .scopes
                .values()
                .map(Scope::tenant_record_count)
                .sum::<usize>(),
            MAX_SCOPED_TENANT_RECORDS
        );
        assert!(remote.eligible(10, 0, 5, false, now));
        assert!(!remote.eligible(50, 0, 5, false, now));
        assert!(remote.scopes[&5].active.is_empty());
        assert_eq!(remote.metadata_limit_hits, 1);
    }
}
