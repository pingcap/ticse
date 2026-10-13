// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::{collections::BTreeMap, time::Instant};

use lazy_static::lazy_static;
use parking_lot::RwLock;
use prometheus::{
    Counter, CounterVec, GaugeVec, HistogramVec, IntCounter, IntCounterVec, exponential_buckets,
    register_counter_vec, register_gauge_vec, register_histogram_vec, register_int_counter,
    register_int_counter_vec,
};

use super::{
    Observation, Work,
    controller::{Controller, Health, LSM_MAX_AGE, Mode, Pressure, SAMPLE_INTERVAL, Sample, State},
};

// A lifetime bound, not an active-keyspace bound: tenant churn must not grow
// Prometheus cardinality forever. Overflow remains visible as an aggregate.
const MAX_METRIC_KEYSPACES: usize = 128;

#[derive(Clone, Copy)]
pub enum WorkStage {
    DryRun,
    Offered,
    Admitted,
    Canceled,
}

type KeyspaceCounters = [[[IntCounter; 3]; 4]; 2];

fn effective_health(sample: Sample, domain: &str, now: Instant) -> Health {
    let max_age = if domain == "lsm" {
        LSM_MAX_AGE
    } else {
        SAMPLE_INTERVAL * 5
    };
    if now.saturating_duration_since(sample.at) > max_age {
        Health::Unknown
    } else {
        sample.health
    }
}

struct WorkCounters {
    family: IntCounterVec,
    keyspaces: BTreeMap<u32, KeyspaceCounters>,
    overflow: KeyspaceCounters,
}

impl WorkCounters {
    fn new(family: IntCounterVec) -> Self {
        let overflow = Self::counters(&family, "overflow");
        Self {
            family,
            keyspaces: BTreeMap::new(),
            overflow,
        }
    }

    fn counters(family: &IntCounterVec, tenant: &str) -> KeyspaceCounters {
        ["normal", "txn_file"].map(|path| {
            ["dryrun", "offered", "admitted", "canceled_before_start"].map(|stage| {
                ["bytes", "keys", "commands"]
                    .map(|quantity| family.with_label_values(&[tenant, path, stage, quantity]))
            })
        })
    }

    fn record(counters: &KeyspaceCounters, work: Work, stage: WorkStage) {
        let counters = &counters[usize::from(work.txn_file)][stage as usize];
        counters[0].inc_by(work.bytes as u64);
        counters[1].inc_by(work.keys as u64);
        counters[2].inc();
    }

    fn record_new_keyspace(&mut self, work: Work, stage: WorkStage) {
        if !self.keyspaces.contains_key(&work.tenant) && self.keyspaces.len() < MAX_METRIC_KEYSPACES
        {
            let tenant = Self::counters(&self.family, &work.tenant.to_string());
            self.keyspaces.insert(work.tenant, tenant);
        }
        let tenant = self.keyspaces.get(&work.tenant).unwrap_or(&self.overflow);
        Self::record(tenant, work, stage);
    }
}

/// Independent B/K/N, counted once at the named boundary. The admission
/// counters are cumulative grants, not completions; unstarted cancellations
/// are reported separately and never subtracted from monotonic counters.
pub fn record_work(work: Work, stage: WorkStage) {
    let counters = WORK.read();
    if let Some(tenant) = counters.keyspaces.get(&work.tenant) {
        WorkCounters::record(tenant, work, stage);
        return;
    }
    if counters.keyspaces.len() >= MAX_METRIC_KEYSPACES {
        WorkCounters::record(&counters.overflow, work, stage);
        return;
    }
    drop(counters);
    WORK.write().record_new_keyspace(work, stage);
}

type LaneCounters = [[Counter; 2]; 2];

struct GrantCounters {
    keyspaces: BTreeMap<u32, LaneCounters>,
    overflow: LaneCounters,
    family: CounterVec,
}

impl GrantCounters {
    fn labels(family: &CounterVec, id: &str) -> LaneCounters {
        ["granted", "refunded_before_start"].map(|stage| {
            ["guarantee", "elastic"].map(|lane| family.with_label_values(&[id, stage, lane]))
        })
    }
    fn new() -> Self {
        let family = register_counter_vec!("tikv_storage_write_admission_lane_cost_total", "Actual grant/refund cost by source, independent of detailed diagnostics; first 128 keyspaces plus overflow", &["keyspace_id", "stage", "lane"]).unwrap();
        Self {
            overflow: Self::labels(&family, "overflow"),
            family,
            keyspaces: BTreeMap::new(),
        }
    }
}

pub fn record_lane_cost(id: u32, charge: super::budget::Charge, refund: bool) {
    let counters = LANE_COST.read();
    let record = |lane: &LaneCounters| {
        let lane = &lane[usize::from(refund)];
        lane[0].inc_by(charge.guarantee);
        lane[1].inc_by(charge.elastic);
    };
    if let Some(lane) = counters.keyspaces.get(&id) {
        record(lane);
        return;
    }
    if counters.keyspaces.len() >= MAX_METRIC_KEYSPACES {
        record(&counters.overflow);
        return;
    }
    drop(counters);
    let mut counters = LANE_COST.write();
    if !counters.keyspaces.contains_key(&id) && counters.keyspaces.len() < MAX_METRIC_KEYSPACES {
        let labels = GrantCounters::labels(&counters.family, &id.to_string());
        counters.keyspaces.insert(id, labels);
    }
    record(counters.keyspaces.get(&id).unwrap_or(&counters.overflow));
}

lazy_static! {
    static ref LANE_COST: RwLock<GrantCounters> = RwLock::new(GrantCounters::new());
    static ref IO_FEEDBACK: GaugeVec = register_gauge_vec!(
        "tikv_storage_write_admission_raft_io_feedback", "Completed trailing-second physical IO feedback; latency seconds, bytes encoded; missing percentiles are NaN", &["kind"]
    ).unwrap();
    static ref IO_SIZE_CLASS: GaugeVec = register_gauge_vec!(
        "tikv_storage_write_admission_raft_io_size_class", "Physical persist latency seconds and sample count by bounded encoded-byte size class", &["class", "kind"]
    ).unwrap();
    static ref IO_BUDGET: GaugeVec = register_gauge_vec!(
        "tikv_storage_write_admission_io_budget", "Local IO and safety cost rates, token balance, action generation and shortfall; Open safety rate is +Inf", &["kind"]
    ).unwrap();
    static ref IO_REASON: GaugeVec = register_gauge_vec!(
        "tikv_storage_write_admission_io_reason", "Current local IO controller reason (one-hot)", &["reason"]
    ).unwrap();
    static ref TENANT_BUDGET: GaugeVec = register_gauge_vec!(
        "tikv_storage_write_admission_tenant_budget", "Configured/effective tenant guarantee and elastic rates, credit, shortfall and retained resources", &["keyspace_id", "kind"]
    ).unwrap();
    static ref TENANT_BLOCK: GaugeVec = register_gauge_vec!(
        "tikv_storage_write_admission_tenant_block", "Policy tenant head block reason (one-hot); full waiting duration remains in admission_wait", &["keyspace_id", "reason"]
    ).unwrap();
    static ref WORK: RwLock<WorkCounters> = RwLock::new(WorkCounters::new(
        register_int_counter_vec!(
            "tikv_storage_write_admission_work_total",
            "Independent post-TxnFile pre-latch B/K/N; first 128 keyspaces per process plus overflow; off/bypass excluded",
            &["keyspace", "path", "stage", "quantity"]
        ).unwrap()
    ));
    static ref SOURCE: GaugeVec = register_gauge_vec!(
        "tikv_storage_write_admission_source",
        "Source observations: raw WAL/apply age peaks and batching-adjusted WAL pressure peak (seconds), pending batches, WAL busy ratio, LSM ratio, generation and source age (seconds); unavailable values are NaN",
        &["domain", "kind"]
    ).unwrap();
    static ref TENANT_CEILING: GaugeVec = register_gauge_vec!(
        "tikv_storage_write_admission_tenant_ceiling",
        "Startup-only per-keyspace relative cost ceiling: rate in cost/s, burst and tokens in cost units",
        &["keyspace_id", "kind"]
    ).unwrap();
    static ref SOURCE_VALUES: HistogramVec = register_histogram_vec!(
        "tikv_storage_write_admission_source_observation",
        "New source epochs only: WAL/apply batch age peak in seconds, LSM occupancy ratio dimensionless",
        &["domain"],
        vec![0.0, 0.0001, 0.0005, 0.001, 0.005, 0.01, 0.02, 0.05, 0.1, 0.2, 0.3, 0.5, 1.0, 2.0, 5.0, 10.0, 30.0, 60.0]
    ).unwrap();
    static ref SAMPLES: IntCounterVec = register_int_counter_vec!(
        "tikv_storage_write_admission_samples_total",
        "Controller observations including repeated source epochs, by effective health",
        &["domain", "health"]
    ).unwrap();
    static ref TRANSITIONS: IntCounterVec = register_int_counter_vec!(
        "tikv_storage_write_admission_budget_changes_total",
        "Controller state or rate changes, labeled by resulting reason",
        &["reason"]
    ).unwrap();
    static ref SAMPLE_INTERVALS: HistogramVec = register_histogram_vec!(
        "tikv_storage_write_admission_sample_interval_seconds",
        "Actual monotonic time between pressure observations",
        &[],
        vec![0.05, 0.1, 0.11, 0.15, 0.2, 0.3, 0.5, 1.0, 5.0]
    ).unwrap();
    static ref STATE: GaugeVec = register_gauge_vec!(
        "tikv_storage_write_admission_state",
        "Current admission mode/state (one-hot)",
        &["kind", "value"]
    )
    .unwrap();
    static ref RESOURCES: GaugeVec = register_gauge_vec!(
        "tikv_storage_write_admission_resources",
        "Admission resources and relative cost budget",
        &["kind"]
    )
    .unwrap();
    static ref PRESSURE: GaugeVec = register_gauge_vec!(
        "tikv_storage_write_admission_pressure",
        "Pressure domain: unknown=-1, healthy=0, hold=0.5, pressured=1",
        &["domain"]
    )
    .unwrap();
    pub static ref ADMITTED_COST: IntCounter = register_int_counter!(
        "tikv_storage_write_admission_admitted_cost_total",
        "Relative cost actually admitted by Auto"
    )
    .unwrap();
    pub static ref OBSERVED_COST: IntCounter = register_int_counter!(
        "tikv_storage_write_admission_observed_cost_total",
        "Actual relative write cost observed in dryrun"
    )
    .unwrap();
    pub static ref OUTCOMES: IntCounterVec = register_int_counter_vec!(
        "tikv_storage_write_admission_requests_total",
        "Admission decisions",
        &["outcome"]
    )
    .unwrap();
    pub static ref WAIT: HistogramVec = register_histogram_vec!(
        "tikv_storage_write_admission_wait_seconds",
        "Pre-latch admission waiting time",
        &["outcome"],
        exponential_buckets(0.00001, 2.0, 21).unwrap()
    )
    .unwrap();
}

pub fn record<T>(c: &Controller<T>, p: Pressure, now: Instant, detailed: bool) {
    let reserved = c.reserved_head_status(now);
    for (keyspace_id, rate, burst, tokens) in c.tenant_ceiling_status() {
        let keyspace = keyspace_id.to_string();
        for (kind, value) in [("rate", rate), ("burst", burst), ("tokens", tokens)] {
            TENANT_CEILING
                .with_label_values(&[&keyspace, kind])
                .set(value);
        }
    }
    for (name, mode) in [
        ("off", Mode::Off),
        ("dryrun", Mode::DryRun),
        ("auto", Mode::Auto),
    ] {
        STATE
            .with_label_values(&["mode", name])
            .set(if c.mode == mode { 1.0 } else { 0.0 });
    }
    for (name, state) in [
        ("bootstrap", State::Bootstrap),
        ("open", State::Open),
        ("regulated", State::Regulated),
    ] {
        STATE
            .with_label_values(&["state", name])
            .set(if c.state == state { 1.0 } else { 0.0 });
    }
    for reason in [
        "disabled",
        "mode_change",
        "idle",
        "unknown_pressure",
        "wal",
        "apply",
        "lsm",
        "budget_precision",
        "healthy",
        "healthy_probe",
    ] {
        STATE
            .with_label_values(&["reason", reason])
            .set(if c.reason == reason { 1.0 } else { 0.0 });
    }
    for (name, value) in [
        ("rate", c.rate.unwrap_or(0.0)),
        ("recent_cost_rate", c.recent_rate().unwrap_or(f64::NAN)),
        ("detailed_diagnostics", if detailed { 1.0 } else { 0.0 }),
        ("tokens", c.tokens),
        ("memory_pressure", if c.memory_pressure { 1.0 } else { 0.0 }),
        ("pending_bytes", c.pending_bytes as f64),
        ("pending_count", c.pending_count() as f64),
        ("inflight_bytes", c.inflight_bytes as f64),
        ("inflight_count", c.inflight_count as f64),
        ("active_keyspaces", c.active_tenants() as f64),
        (
            "reserved_head_count",
            if reserved.is_some() { 1.0 } else { 0.0 },
        ),
        (
            "reserved_head_age_seconds",
            reserved.map_or(0.0, |(_, _, age)| age.as_secs_f64()),
        ),
        (
            "reserved_head_cost",
            reserved.map_or(0.0, |(_, cost, _)| cost as f64),
        ),
        (
            "reserved_head_keyspace_id",
            reserved.map_or(f64::NAN, |(keyspace, ..)| keyspace as f64),
        ),
    ] {
        RESOURCES.with_label_values(&[name]).set(value);
    }
    for (name, sample) in [("wal", p.wal), ("apply", p.apply), ("lsm", p.lsm)] {
        let health = effective_health(sample, name, now);
        PRESSURE.with_label_values(&[name]).set(match health {
            Health::Unknown => -1.0,
            Health::Healthy => 0.0,
            Health::Hold => 0.5,
            Health::Pressured => 1.0,
        });
    }
}

/// Export the same internal source used by control, including with diagnostics
/// off.
pub fn record_io<T>(
    c: &Controller<T>,
    sample: Option<kvengine::write_pressure::RaftIoSample>,
    store_lsm_ratio: Option<f64>,
    now: Instant,
) {
    SOURCE
        .with_label_values(&["lsm", "store_ratio"])
        .set(store_lsm_ratio.unwrap_or(f64::NAN));
    if let Some(sample) = sample {
        let percentile = |hist: kvengine::write_pressure::IoHistogram| {
            hist.quantile(0.99).map_or(f64::NAN, |v| v / 1e6)
        };
        for (kind, value) in [
            ("generation", sample.generation as f64),
            (
                "source_age_seconds",
                now.saturating_duration_since(sample.observed_at)
                    .as_secs_f64(),
            ),
            (
                "fresh",
                if now.saturating_duration_since(sample.observed_at) <= SAMPLE_INTERVAL * 5 {
                    1.0
                } else {
                    0.0
                },
            ),
            ("persist_samples", sample.persist.count as f64),
            (
                "persist_p99_seconds",
                if sample.persist.count >= 200 {
                    percentile(sample.persist)
                } else {
                    f64::NAN
                },
            ),
            ("persist_max_seconds", sample.persist.max / 1e6),
            (
                "batch_p99_bytes",
                sample.bytes.quantile(0.99).unwrap_or(f64::NAN),
            ),
            ("channel_samples", sample.channel.count as f64),
            ("channel_p99_seconds", percentile(sample.channel)),
            ("pending_samples", sample.pending.count as f64),
            ("pending_p99_seconds", percentile(sample.pending)),
            ("queued_units", sample.queued_units as f64),
            ("queued_bytes", sample.queued_bytes as f64),
            ("oldest_age_seconds", sample.oldest_age.as_secs_f64()),
            (
                "active_persist_age_seconds",
                sample.active_persist_age.as_secs_f64(),
            ),
            ("submitted_through", sample.submitted_through as f64),
            ("completed_through", sample.completed_through as f64),
        ] {
            IO_FEEDBACK.with_label_values(&[kind]).set(value);
        }
        for (class, hist) in ["le_64k", "le_256k", "le_1m", "gt_1m"]
            .iter()
            .copied()
            .zip(sample.size_classes)
        {
            IO_SIZE_CLASS
                .with_label_values(&[class, "samples"])
                .set(hist.count as f64);
            IO_SIZE_CLASS
                .with_label_values(&[class, "p99_seconds"])
                .set(percentile(hist));
        }
    }
    let Some(budget) = &c.io_budget else {
        return;
    };
    for (kind, value) in [
        (
            "safe_rate",
            if c.state == State::Open {
                f64::INFINITY
            } else {
                c.rate.unwrap_or(f64::NAN)
            },
        ),
        ("io_elastic_rate", budget.io_rate),
        ("effective_elastic_rate", budget.effective_rate),
        ("elastic_tokens", budget.store_tokens()),
        ("last_good_rate", budget.last_good.unwrap_or(f64::NAN)),
        ("changes", budget.changes as f64),
        ("capacity_shortfall", budget.shortfall),
        ("relief_ineffective", budget.relief_ineffective as f64),
    ] {
        IO_BUDGET.with_label_values(&[kind]).set(value);
    }
    for reason in [
        "seed",
        "live_stall",
        "io_pressure",
        "insufficient_samples",
        "stale",
        "ineffective_relief",
        "service_floor",
        "stall_recovery",
        "healthy_probe",
    ] {
        IO_REASON
            .with_label_values(&[reason])
            .set(if budget.reason == reason { 1.0 } else { 0.0 });
    }
    for (kind, value) in budget.feedback_status(now) {
        IO_BUDGET.with_label_values(&[kind]).set(value);
    }
    for tenant in budget.tenant_status() {
        let id = tenant.tenant.to_string();
        for (kind, value) in [
            ("configured_guarantee", tenant.nominal),
            ("effective_guarantee", tenant.guaranteed),
            ("elastic_rate", tenant.elastic),
            ("ceiling_rate", tenant.guaranteed + tenant.elastic),
            ("guarantee_tokens", tenant.guarantee_tokens),
            ("elastic_tokens", tenant.elastic_tokens),
            ("burst_cost", tenant.burst),
            ("capacity_shortfall", tenant.nominal - tenant.guaranteed),
            ("granted_guarantee_cost", tenant.grants[0]),
            ("granted_elastic_cost", tenant.grants[1]),
            ("refunded_guarantee_cost", tenant.refunds[0]),
            ("refunded_elastic_cost", tenant.refunds[1]),
        ] {
            TENANT_BUDGET.with_label_values(&[&id, kind]).set(value);
        }
    }
    for tenant in c.tenant_resources() {
        let id = tenant.tenant.to_string();
        for (kind, value) in [
            ("pending_count", tenant.pending_count as f64),
            ("pending_cost", tenant.pending_cost as f64),
            ("pending_bytes", tenant.pending_bytes as f64),
            ("inflight_count", tenant.inflight_count as f64),
            ("inflight_cost", tenant.inflight_cost as f64),
            ("inflight_bytes", tenant.inflight_bytes as f64),
            (
                "protected_pending_bytes",
                tenant.protected_pending_bytes as f64,
            ),
            (
                "protected_inflight_bytes",
                tenant.protected_inflight_bytes as f64,
            ),
            (
                "protected_inflight_count",
                tenant.protected_inflight_count as f64,
            ),
        ] {
            TENANT_BUDGET.with_label_values(&[&id, kind]).set(value);
        }
        for reason in [
            "none",
            "memory",
            "resources",
            "ready",
            "tenant_credit",
            "elastic_credit",
        ] {
            TENANT_BLOCK
                .with_label_values(&[&id, reason])
                .set(if reason == tenant.block { 1.0 } else { 0.0 });
        }
    }
}

/// A per-scheduler diagnostic cursor. It never changes controller state or
/// refreshes producer timestamps. Raw values and transitions share one tick.
#[derive(Default)]
pub struct Diagnostics {
    started_at: Option<Instant>,
    last_sample: Option<Instant>,
    generations: [u64; 3],
    health: [Option<Health>; 3],
}

impl Diagnostics {
    /// Exclude a disabled interval from sample spacing and health transitions.
    /// Preserve generations so re-enabling cannot count an old LSM epoch twice.
    pub fn pause(&mut self) {
        self.last_sample = None;
        self.health = [None; 3];
    }

    fn new_source_value(
        &mut self,
        index: usize,
        generation: u64,
        value: Option<f64>,
    ) -> Option<f64> {
        if generation <= self.generations[index] {
            return None;
        }
        self.generations[index] = generation;
        value.filter(|value| value.is_finite() && *value >= 0.0)
    }

    pub fn record<T>(
        &mut self,
        c: &Controller<T>,
        observation: Observation,
        before: (State, Option<f64>),
        now: Instant,
    ) {
        let p = observation.pressure;
        let wal_busy_ratio = observation.wal.and_then(|work| work.busy_ratio());
        let wal_pressure_peak = observation.wal.map(|work| work.pressure_peak.as_secs_f64());
        let elapsed = now
            .saturating_duration_since(*self.started_at.get_or_insert(now))
            .as_secs_f64();
        if let Some(last) = self.last_sample.replace(now) {
            SAMPLE_INTERVALS
                .with_label_values(&[])
                .observe(now.saturating_duration_since(last).as_secs_f64());
        }
        for (index, (name, sample, value, pending)) in [
            (
                "wal",
                p.wal,
                observation.wal.map(|work| work.peak.as_secs_f64()),
                observation.wal.map(|work| work.pending),
            ),
            (
                "apply",
                p.apply,
                observation.apply.map(|work| work.peak.as_secs_f64()),
                observation.apply.map(|work| work.pending),
            ),
            ("lsm", p.lsm, observation.lsm_ratio, None),
        ]
        .iter()
        .copied()
        .enumerate()
        {
            SOURCE
                .with_label_values(&[name, "value"])
                .set(value.unwrap_or(f64::NAN));
            if name != "lsm" {
                SOURCE
                    .with_label_values(&[name, "pending_batches"])
                    .set(pending.map_or(f64::NAN, |count| count as f64));
            }
            if let Some(value) = self.new_source_value(index, sample.generation, value) {
                SOURCE_VALUES.with_label_values(&[name]).observe(value);
            }
            let age = now.saturating_duration_since(sample.at);
            SOURCE
                .with_label_values(&[name, "age_seconds"])
                .set(age.as_secs_f64());
            SOURCE
                .with_label_values(&[name, "generation"])
                .set(sample.generation as f64);
            let health = effective_health(sample, name, now);
            SAMPLES
                .with_label_values(&[
                    name,
                    match health {
                        Health::Unknown => "unknown",
                        Health::Healthy => "healthy",
                        Health::Hold => "hold",
                        Health::Pressured => "pressured",
                    },
                ])
                .inc();
            if self.health[index] != Some(health) {
                info!("write admission pressure changed";
                    "domain" => name, "previous_health" => ?self.health[index],
                    "health" => ?health, "value" => ?value, "pending_batches" => ?pending,
                    "wal_busy_ratio" => ?wal_busy_ratio,
                    "wal_pressure_peak_seconds" => ?wal_pressure_peak,
                    "store_lsm_ratio" => ?observation.store_lsm_ratio,
                    "generation" => sample.generation, "source_age_seconds" => age.as_secs_f64(),
                    "sampler_elapsed_seconds" => elapsed);
                self.health[index] = Some(health);
            }
        }
        SOURCE
            .with_label_values(&["wal", "busy_ratio"])
            .set(wal_busy_ratio.unwrap_or(f64::NAN));
        SOURCE
            .with_label_values(&["wal", "pressure_peak_seconds"])
            .set(wal_pressure_peak.unwrap_or(f64::NAN));
        if before != (c.state, c.rate) {
            TRANSITIONS.with_label_values(&[c.reason]).inc();
            // At most one record per controller sample, normally <= 2/s while
            // adjusting. No request data or per-tenant labels enter this log.
            info!("write admission budget changed";
                "mode" => ?c.mode, "state" => ?c.state, "reason" => c.reason,
                "previous_rate" => ?before.1, "rate" => ?c.rate,
                "recent_cost_rate" => ?c.recent_rate(), "tokens" => c.tokens,
                "wal" => ?observation.wal.map(|work| (work.pending, work.peak)),
                "apply" => ?observation.apply.map(|work| (work.pending, work.peak)),
                "wal_busy_ratio" => ?wal_busy_ratio,
                "wal_pressure_peak_seconds" => ?wal_pressure_peak,
                "lsm_ratio" => ?observation.lsm_ratio,
                "wal_generation" => p.wal.generation,
                "apply_generation" => p.apply.generation,
                "lsm_generation" => p.lsm.generation,
                "sampler_elapsed_seconds" => elapsed,
                "lsm_age_seconds" => now.saturating_duration_since(p.lsm.at).as_secs_f64());
        }
    }
}

pub fn outcome(outcome: &str, waited: std::time::Duration) {
    OUTCOMES.with_label_values(&[outcome]).inc();
    WAIT.with_label_values(&[outcome])
        .observe(waited.as_secs_f64());
}

#[cfg(test)]
mod tests {
    use prometheus::{Opts, core::Collector};

    use super::*;

    fn counters() -> WorkCounters {
        WorkCounters::new(
            IntCounterVec::new(
                Opts::new("test_work", "test"),
                &["keyspace", "path", "stage", "quantity"],
            )
            .unwrap(),
        )
    }

    #[test]
    fn test_diagnostics_count_only_new_valid_source_epochs() {
        let mut diagnostics = Diagnostics::default();
        assert_eq!(diagnostics.new_source_value(2, 0, None), None);
        assert_eq!(diagnostics.new_source_value(2, 1, Some(1.5)), Some(1.5));
        assert_eq!(diagnostics.new_source_value(2, 1, Some(1.5)), None);
        assert_eq!(diagnostics.new_source_value(2, 2, Some(f64::NAN)), None);
        assert_eq!(diagnostics.new_source_value(2, 3, Some(-1.0)), None);
        assert_eq!(diagnostics.new_source_value(2, 4, Some(0.0)), Some(0.0));
        assert_eq!(diagnostics.new_source_value(0, 1, Some(0.02)), Some(0.02));
        assert_eq!(diagnostics.generations, [1, 0, 4]);
    }

    #[test]
    fn test_diagnostics_switch_gates_sampling_without_changing_mode() {
        let admission = super::super::Admission::<()>::new(
            super::super::controller::Limits {
                pending_bytes: 100_000,
                tenant_pending_bytes: 30_000,
                inflight_bytes: 50_000,
                inflight_count: 8,
            },
            Mode::DryRun,
            false,
            super::super::CostModel::default(),
            &[],
        );
        let mut sampler = super::super::Sampler::new();
        admission.update_pressure(sampler.sample(None));
        assert!(admission.diagnostics.lock().last_sample.is_none());

        admission
            .update_config(None, None, None, Some(true))
            .unwrap();
        admission.update_pressure(sampler.sample(None));
        assert!(admission.diagnostics.lock().last_sample.is_some());
        admission
            .update_config(None, None, None, Some(false))
            .unwrap();
        admission.update_pressure(sampler.sample(None));
        assert!(admission.diagnostics.lock().last_sample.is_none());
        assert_eq!(admission.controller.lock().mode, Mode::DryRun);
    }

    #[test]
    fn test_diagnostics_pause_excludes_disabled_gap_without_recounting_epochs() {
        let now = Instant::now();
        let mut diagnostics = Diagnostics {
            started_at: Some(now),
            last_sample: Some(now),
            generations: [10, 10, 2],
            health: [Some(Health::Healthy); 3],
        };
        diagnostics.pause();
        assert_eq!(diagnostics.last_sample, None);
        assert_eq!(diagnostics.health, [None; 3]);
        assert_eq!(diagnostics.started_at, Some(now));
        assert_eq!(diagnostics.new_source_value(2, 2, Some(0.5)), None);
        assert_eq!(diagnostics.new_source_value(2, 3, Some(0.5)), Some(0.5));
    }

    #[test]
    fn test_diagnostic_staleness_matches_fast_and_lsm_domains() {
        let now = Instant::now();
        let sample = Sample {
            generation: 1,
            at: now,
            health: Health::Healthy,
        };
        let later = now + std::time::Duration::from_millis(501);
        assert_eq!(effective_health(sample, "wal", later), Health::Unknown);
        assert_eq!(effective_health(sample, "apply", later), Health::Unknown);
        assert_eq!(effective_health(sample, "lsm", later), Health::Healthy);
        assert_eq!(
            effective_health(sample, "lsm", now + LSM_MAX_AGE + SAMPLE_INTERVAL),
            Health::Unknown
        );
        assert_eq!(
            effective_health(
                Sample {
                    health: Health::Unknown,
                    ..sample
                },
                "wal",
                now
            ),
            Health::Unknown
        );
    }

    #[test]
    fn test_work_counters_keep_independent_dimensions_and_cancellation() {
        let mut counters = counters();
        let normal = Work {
            tenant: 7,
            bytes: 1234,
            keys: 9,
            txn_file: false,
        };
        let file = Work {
            tenant: 7,
            bytes: 65536,
            keys: 0,
            txn_file: true,
        };
        for work in [normal, file] {
            for stage in [WorkStage::Offered, WorkStage::Admitted, WorkStage::Canceled] {
                counters.record_new_keyspace(work, stage);
            }
        }
        let tenant = &counters.keyspaces[&7];
        for (path, work) in [normal, file].iter().copied().enumerate() {
            assert_eq!(tenant[path][WorkStage::DryRun as usize][2].get(), 0);
            for stage in [WorkStage::Offered, WorkStage::Admitted, WorkStage::Canceled] {
                let totals = &tenant[path][stage as usize];
                assert_eq!(totals[0].get(), work.bytes as u64);
                assert_eq!(totals[1].get(), work.keys as u64);
                assert_eq!(totals[2].get(), 1);
                assert_eq!(
                    work.cost(super::super::CostModel::default()),
                    Some(totals[0].get() + 588 * totals[1].get() + 26_773 * totals[2].get())
                );
            }
        }
    }

    #[test]
    fn test_keyspace_churn_has_a_lifetime_cardinality_bound() {
        let mut counters = counters();
        for tenant in 0..1000 {
            counters.record_new_keyspace(
                Work {
                    tenant,
                    bytes: 100,
                    keys: 2,
                    txn_file: false,
                },
                WorkStage::DryRun,
            );
        }
        assert_eq!(counters.keyspaces.len(), MAX_METRIC_KEYSPACES);
        assert_eq!(
            counters.overflow[0][0][2].get(),
            1000 - MAX_METRIC_KEYSPACES as u64
        );
        assert_eq!(
            counters.family.collect()[0].get_metric().len(),
            (MAX_METRIC_KEYSPACES + 1) * 24
        );
    }
}
