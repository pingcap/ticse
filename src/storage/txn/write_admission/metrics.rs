// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
    time::{Duration, Instant},
};

use kvengine::limiter::store_guard::MemorySample;
use lazy_static::lazy_static;
use parking_lot::{Mutex, RwLock};
use prometheus::{
    Counter, CounterVec, GaugeVec, Histogram, HistogramVec, IntCounter, IntCounterVec,
    core::{Collector, Desc},
    exponential_buckets,
    proto::{Gauge, LabelPair, Metric, MetricFamily, MetricType},
    register_counter_vec, register_gauge_vec, register_histogram, register_histogram_vec,
    register_int_counter, register_int_counter_vec,
};

use super::{
    Observation, Work,
    controller::{
        Controller, Health, LSM_MAX_AGE, Limits, Mode, Pressure, SAMPLE_INTERVAL, Sample, State,
        TenantBlock,
    },
    queue_diagnostics::{QueueState, RequestTrace, ResourceWindow},
};

// A lifetime bound, not an active-keyspace bound: tenant churn must not grow
// Prometheus cardinality forever. Overflow remains visible as an aggregate.
const MAX_METRIC_KEYSPACES: usize = 128;

const MEMORY_SOURCE_NAME: &str = "tikv_storage_write_admission_store_memory_source";
const MEMORY_SOURCE_HELP: &str = "One coherent Store memory source epoch: process-local generation, \
    monotonic sample elapsed seconds, allocated bytes, and current source age seconds";

#[derive(Clone, Copy)]
struct MemorySourceSnapshot {
    origin: Instant,
    at: Instant,
    generation: u64,
    bytes: u64,
}

struct MemorySourceInner {
    desc: Desc,
    snapshot: Mutex<Option<MemorySourceSnapshot>>,
}

/// One Store per process, independent of admission controller lifetimes. A
/// scrape copies the source tuple once; independent Gauge reads cannot provide
/// this guarantee. Local tests must not share synthetic source clocks.
#[derive(Clone)]
struct MemorySourceCollector(Arc<MemorySourceInner>);

impl MemorySourceCollector {
    fn new() -> Self {
        Self(Arc::new(MemorySourceInner {
            desc: Desc::new(
                MEMORY_SOURCE_NAME.to_owned(),
                MEMORY_SOURCE_HELP.to_owned(),
                vec!["kind".to_owned()],
                Default::default(),
            )
            .unwrap(),
            snapshot: Mutex::new(None),
        }))
    }

    /// Keep the original source clock across mode and cost-model resets. A
    /// repeated observation, including an older sampler cache, is not an epoch.
    fn observe(&self, sample: Option<MemorySample>) {
        let Some(sample) = sample else {
            return;
        };
        let mut snapshot = self.0.snapshot.lock();
        if snapshot.is_some_and(|old| sample.at <= old.at) {
            return;
        }
        let (origin, generation) = snapshot.map_or((sample.at, 1), |old| {
            (old.origin, old.generation.saturating_add(1))
        });
        *snapshot = Some(MemorySourceSnapshot {
            origin,
            at: sample.at,
            generation,
            bytes: sample.bytes,
        });
    }

    fn collect_with_clock(&self, now: impl FnOnce() -> Instant) -> Vec<MetricFamily> {
        let snapshot = *self.0.snapshot.lock();
        let Some(snapshot) = snapshot else {
            return Vec::new();
        };
        // No metrics lock is held while reading time or constructing protobufs.
        // In particular, collection never calls a controller or a producer.
        let now = now();
        let mut family = MetricFamily::new();
        family.set_name(MEMORY_SOURCE_NAME.to_owned());
        family.set_help(MEMORY_SOURCE_HELP.to_owned());
        family.set_field_type(MetricType::GAUGE);
        for (kind, value) in [
            ("generation", snapshot.generation as f64),
            (
                "sample_elapsed_seconds",
                snapshot.at.duration_since(snapshot.origin).as_secs_f64(),
            ),
            ("allocated_bytes", snapshot.bytes as f64),
            (
                "source_age_seconds",
                now.saturating_duration_since(snapshot.at).as_secs_f64(),
            ),
        ] {
            let mut label = LabelPair::new();
            label.set_name("kind".to_owned());
            label.set_value(kind.to_owned());
            let mut gauge = Gauge::new();
            gauge.set_value(value);
            let mut metric = Metric::new();
            metric.mut_label().push(label);
            metric.set_gauge(gauge);
            family.mut_metric().push(metric);
        }
        vec![family]
    }
}

impl Collector for MemorySourceCollector {
    fn desc(&self) -> Vec<&Desc> {
        vec![&self.0.desc]
    }

    fn collect(&self) -> Vec<MetricFamily> {
        self.collect_with_clock(Instant::now)
    }
}

lazy_static! {
    static ref MEMORY_SOURCE: MemorySourceCollector = {
        let collector = MemorySourceCollector::new();
        prometheus::register(Box::new(collector.clone())).unwrap();
        collector
    };
}

/// Publish only the accepted source sample, including during mode handoffs.
/// Missing observations leave the existing source epoch aging naturally.
pub fn record_memory_source(sample: Option<MemorySample>) {
    MEMORY_SOURCE.observe(sample);
}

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

struct DispatchCounters {
    family: IntCounterVec,
    keyspaces: BTreeMap<u32, [IntCounter; 2]>,
    overflow: [IntCounter; 2],
}

impl DispatchCounters {
    fn new(family: IntCounterVec) -> Self {
        Self {
            overflow: Self::counters(&family, "overflow"),
            family,
            keyspaces: BTreeMap::new(),
        }
    }

    fn counters(family: &IntCounterVec, tenant: &str) -> [IntCounter; 2] {
        ["queued", "immediate"].map(|source| family.with_label_values(&[tenant, source]))
    }

    fn record_new_keyspace(&mut self, id: u32, immediate: bool) {
        if !self.keyspaces.contains_key(&id) && self.keyspaces.len() < MAX_METRIC_KEYSPACES {
            self.keyspaces
                .insert(id, Self::counters(&self.family, &id.to_string()));
        }
        self.keyspaces.get(&id).unwrap_or(&self.overflow)[usize::from(immediate)].inc();
    }
}

/// Count each measured Auto grant once. A grant is immediate only when its own
/// submission selected it; another submitter selecting an older head is queued.
pub fn record_dispatch(id: u32, immediate: bool) {
    let counters = DISPATCH.read();
    if let Some(tenant) = counters.keyspaces.get(&id) {
        tenant[usize::from(immediate)].inc();
        return;
    }
    if counters.keyspaces.len() >= MAX_METRIC_KEYSPACES {
        counters.overflow[usize::from(immediate)].inc();
        return;
    }
    drop(counters);
    DISPATCH.write().record_new_keyspace(id, immediate);
}

/// Timer rounding and executor delay after the chosen background-loop deadline.
/// This excludes the controller's requested wait, including its 1 ms minimum.
pub fn record_timer_wakeup(lateness: Duration) {
    TIMER_WAKEUP_LATENESS.observe(lateness.as_secs_f64());
}

/// Record the size and largest tenant cohort of one background drain pass.
/// Immediate grants selected by a submitter are deliberately excluded.
pub(in crate::storage::txn) fn record_drain_batch(total: usize, largest_tenant: usize) {
    if total == 0 {
        return;
    }
    DRAIN_BATCH
        .with_label_values(&["total"])
        .observe(total as f64);
    DRAIN_BATCH
        .with_label_values(&["largest_tenant"])
        .observe(largest_tenant as f64);
}

fn command_label(work: Work) -> &'static str {
    use crate::storage::metrics::CommandKind;
    match work.command {
        CommandKind::acquire_pessimistic_lock => "pessimistic_lock",
        CommandKind::prewrite => "prewrite",
        CommandKind::commit => "commit",
        _ => "other",
    }
}

/// One terminal observation for each allowlisted measured request. Seen-state
/// counters may overlap; first-state queue duration is not pure blocked time.
pub fn record_request_trace(
    work: Work,
    request_id: u64,
    trace: &RequestTrace,
    queue_duration: Duration,
    now: Instant,
    outcome: &'static str,
) {
    let tenant = work.tenant.to_string();
    let kind = command_label(work);
    let first = trace.first_block.map_or("none", QueueState::label);
    let seconds = queue_duration.as_secs_f64();
    REQUEST_QUEUE
        .with_label_values(&[&tenant, kind, first, outcome])
        .observe(seconds);
    REQUEST_CREDIT_WAIT
        .with_label_values(&[&tenant, kind, first, outcome])
        .observe(trace.max_credit_wait.as_secs_f64());
    for state in QueueState::ALL {
        if trace.saw(state) {
            REQUEST_STATES
                .with_label_values(&[&tenant, kind, state.label(), outcome])
                .inc();
        }
        if state.blocked() {
            let duration = trace.blocked_duration(state, now);
            if !duration.is_zero() {
                REQUEST_BLOCKED_DURATION
                    .with_label_values(&[&tenant, kind, state.label(), outcome])
                    .observe(duration.as_secs_f64());
            }
        }
    }
    if seconds < 0.001 {
        return;
    }
    let allowed = {
        let mut windows = REQUEST_LOG_WINDOWS.lock();
        let key = (work.tenant, kind);
        if !windows.contains_key(&key) && windows.len() >= tracker::write_path::MAX_KEYSPACES * 4 {
            false
        } else {
            let previous = windows.entry(key).or_insert(None);
            if previous
                .is_none_or(|last| now.saturating_duration_since(last) >= Duration::from_secs(1))
            {
                *previous = Some(now);
                true
            } else {
                false
            }
        }
    };
    REQUEST_LOGS
        .with_label_values(&[&tenant, kind, if allowed { "logged" } else { "limited" }])
        .inc();
    if allowed {
        info!("write admission queued request observation";
            "keyspace_id" => work.tenant, "command" => kind,
            "admission_request_id" => request_id, "outcome" => outcome,
            "queue_seconds" => seconds, "first_block" => first,
            "observed_states" => trace.seen, "checks" => trace.checks,
            "inflight_peak_at_checks" => trace.inflight_peak,
            "last_inflight_bytes" => trace.latest.inflight_bytes,
            "last_tenant_inflight" => trace.latest.tenant_inflight,
            "max_credit_wait_seconds" => trace.max_credit_wait.as_secs_f64(),
            "enqueue_snapshot" => ?trace.enqueue, "last_checked_snapshot" => ?trace.latest,
            "last_blocked_snapshot" => ?trace.last_blocked);
    }
}

/// Grant-to-true-completion wall time, published after releasing resources.
pub fn record_permit_hold(work: Work, hold: Duration, started: bool) {
    PERMIT_HOLD
        .with_label_values(&[
            &work.tenant.to_string(),
            command_label(work),
            if started { "started" } else { "unstarted" },
        ])
        .observe(hold.as_secs_f64());
}

#[cfg(test)]
/// Inspect one permit cohort without collecting unrelated process metrics.
pub fn permit_hold_samples(work: Work, started: bool) -> u64 {
    PERMIT_HOLD
        .with_label_values(&[
            &work.tenant.to_string(),
            command_label(work),
            if started { "started" } else { "unstarted" },
        ])
        .get_sample_count()
}

/// Preserve every producer window in histograms even when scrapes are slower.
pub fn record_resource_window(window: ResourceWindow, limits: Limits, now: Instant) {
    RESOURCE_WINDOW_DURATION.observe(
        now.saturating_duration_since(window.started_at)
            .as_secs_f64(),
    );
    for (resource, count, bytes) in [
        ("inflight", window.inflight_count, window.inflight_bytes),
        ("pending", window.pending_count, window.pending_bytes),
    ] {
        RESOURCE_WINDOW_COMMANDS
            .with_label_values(&[resource])
            .observe(count as f64);
        RESOURCE_WINDOW_BYTES
            .with_label_values(&[resource])
            .observe(bytes as f64);
        for (quantity, value) in [("commands", count), ("bytes", bytes)] {
            RESOURCE_WINDOW_PEAK
                .with_label_values(&[resource, quantity])
                .set(value as f64);
            let lifetime = RESOURCE_LIFETIME_PEAK.with_label_values(&[resource, quantity]);
            lifetime.set(lifetime.get().max(value as f64));
        }
    }
    if window.inflight_count >= limits.inflight_count {
        RESOURCE_SATURATED_WINDOWS
            .with_label_values(&["inflight_count"])
            .inc();
    }
    if window.inflight_bytes >= limits.inflight_bytes {
        RESOURCE_SATURATED_WINDOWS
            .with_label_values(&["inflight_bytes"])
            .inc();
    }
}

type LaneCounters = [[Counter; 3]; 2];

// Gauge families must have the same lifetime cardinality bound as the
// cumulative grant counters. The overflow series sums current tenants rather
// than reporting whichever tenant happened to be visited last.
#[derive(Default)]
struct TenantMetricIds(BTreeSet<u32>);

impl TenantMetricIds {
    fn label(&mut self, id: u32) -> String {
        if self.0.contains(&id) || self.0.len() < MAX_METRIC_KEYSPACES {
            self.0.insert(id);
            id.to_string()
        } else {
            "overflow".to_owned()
        }
    }
}

fn tenant_metric_label(id: u32) -> String {
    TENANT_METRIC_IDS.write().label(id)
}

fn add_tenant_gauge(values: &mut TenantGaugeValues, id: u32, entries: &[(&'static str, f64)]) {
    let label = tenant_metric_label(id);
    for &(kind, value) in entries {
        *values.entry((label.clone(), kind)).or_default() += value;
    }
}

type TenantGaugeValues = BTreeMap<(String, &'static str), f64>;

#[derive(Default)]
struct TenantGaugeSeries {
    published: BTreeSet<(String, &'static str)>,
}

impl TenantGaugeSeries {
    // Retire absent keyspaces and kinds. Keep each overflow kind present at zero
    // after its first observation, so a departing overflow tenant cannot leave
    // the previous aggregate behind.
    fn advance(&mut self, values: &mut TenantGaugeValues) -> Vec<(String, &'static str)> {
        let kinds: BTreeSet<_> = self
            .published
            .iter()
            .chain(values.keys())
            .map(|(_, kind)| *kind)
            .collect();
        for kind in kinds {
            values.entry(("overflow".to_owned(), kind)).or_default();
        }
        let current: BTreeSet<_> = values.keys().cloned().collect();
        let retired = self.published.difference(&current).cloned().collect();
        self.published = current;
        retired
    }
}

fn publish_tenant_gauges(
    family: &GaugeVec,
    series: &RwLock<TenantGaugeSeries>,
    mut values: TenantGaugeValues,
) {
    let mut series = series.write();
    for (label, kind) in series.advance(&mut values) {
        let _ = family.remove_label_values(&[&label, kind]);
    }
    for ((label, kind), value) in values {
        family.with_label_values(&[&label, kind]).set(value);
    }
}

struct GrantCounters {
    keyspaces: BTreeMap<u32, LaneCounters>,
    overflow: LaneCounters,
    family: CounterVec,
}

impl GrantCounters {
    fn labels(family: &CounterVec, id: &str) -> LaneCounters {
        ["granted", "refunded_before_start"].map(|stage| {
            ["guarantee", "elastic", "probe"]
                .map(|lane| family.with_label_values(&[id, stage, lane]))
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
    // A probe is outside the normal Store bucket and must never be charged to
    // either normal lane. Ordinary commands may split across guarantee and
    // elastic, so all three sources are accounted independently.
    debug_assert!(charge.probe == 0.0 || (charge.guarantee == 0.0 && charge.elastic == 0.0));
    let counters = LANE_COST.read();
    let record = |lane: &LaneCounters| {
        let lane = &lane[usize::from(refund)];
        lane[0].inc_by(charge.guarantee);
        lane[1].inc_by(charge.elastic);
        lane[2].inc_by(charge.probe);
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
    static ref TENANT_METRIC_IDS: RwLock<TenantMetricIds> = RwLock::new(TenantMetricIds::default());
    static ref TENANT_CEILING_SERIES: RwLock<TenantGaugeSeries> = RwLock::new(TenantGaugeSeries::default());
    static ref TENANT_BUDGET_SERIES: RwLock<TenantGaugeSeries> = RwLock::new(TenantGaugeSeries::default());
    static ref TENANT_BLOCK_SERIES: RwLock<TenantGaugeSeries> = RwLock::new(TenantGaugeSeries::default());
    static ref LANE_COST: RwLock<GrantCounters> = RwLock::new(GrantCounters::new());
    static ref IO_FEEDBACK: GaugeVec = register_gauge_vec!(
        "tikv_storage_write_admission_raft_io_feedback", "Completed trailing-second physical IO histograms and live outstanding-work snapshots; latency seconds, bytes encoded; missing percentiles are NaN", &["kind"]
    ).unwrap();
    static ref IO_SIZE_CLASS: GaugeVec = register_gauge_vec!(
        "tikv_storage_write_admission_raft_io_size_class", "Physical persist latency seconds and sample count by bounded encoded-byte size class", &["class", "kind"]
    ).unwrap();
    static ref IO_BUDGET: GaugeVec = register_gauge_vec!(
        "tikv_storage_write_admission_io_budget", "One finite Store cost rate R, its tenant partitions, tokens, Raft IO feedback and stall recovery diagnostics; kind determines units and cumulative snapshots are gauges", &["kind"]
    ).unwrap();
    static ref IO_REASON: GaugeVec = register_gauge_vec!(
        "tikv_storage_write_admission_io_reason", "Most recent Raft IO diagnostic event (one-hot); use io_budget decision_health for current pressure", &["reason"]
    ).unwrap();
    static ref RECOVERY: GaugeVec = register_gauge_vec!(
        "tikv_storage_write_admission_recovery",
        "LSM-guarded upward probe validation; cost rates, ratios, seconds and cumulative event gauges by kind",
        &["kind"]
    ).unwrap();
    static ref RECOVERY_BLOCK: GaugeVec = register_gauge_vec!(
        "tikv_storage_write_admission_recovery_blocked",
        "Current upward recovery gate, one-hot bounded reason",
        &["reason"]
    ).unwrap();
    static ref DYNAMIC_FEEDBACK: GaugeVec = register_gauge_vec!(
        "tikv_storage_write_admission_dynamic_feedback", "Unified Store rate feedback: active cut cause and domain health (unknown=-1, healthy=0, hold=0.5, pressured=1)", &["domain", "kind"]
    ).unwrap();
    static ref TENANT_BUDGET: GaugeVec = register_gauge_vec!(
        "tikv_storage_write_admission_tenant_budget", "Equal requested/effective tenant guarantee, elastic rate, credit, shortfall and resources; first 128 keyspaces plus summed overflow", &["keyspace_id", "kind"]
    ).unwrap();
    static ref TENANT_BLOCK: GaugeVec = register_gauge_vec!(
        "tikv_storage_write_admission_tenant_block", "Tenant head block reason (one-hot per keyspace, count for overflow); full waiting duration remains in admission_wait", &["keyspace_id", "reason"]
    ).unwrap();
    static ref WORK: RwLock<WorkCounters> = RwLock::new(WorkCounters::new(
        register_int_counter_vec!(
            "tikv_storage_write_admission_work_total",
            "Independent post-TxnFile pre-latch B/K/N; first 128 keyspaces per process plus overflow; off/bypass excluded",
            &["keyspace", "path", "stage", "quantity"]
        ).unwrap()
    ));
    static ref DISPATCH: RwLock<DispatchCounters> = RwLock::new(DispatchCounters::new(
        register_int_counter_vec!(
            "tikv_storage_write_admission_dispatch_total",
            "Measured Auto grants selected within their own submit (immediate) or later (queued); first 128 keyspaces plus overflow",
            &["keyspace_id", "source"]
        ).unwrap()
    ));
    static ref TIMER_WAKEUP_LATENESS: Histogram = register_histogram!(
        "tikv_storage_write_admission_timer_wakeup_lateness_seconds",
        "Background timer resumption after its chosen deadline, only with detailed diagnostics and pending work; excludes the requested wait",
        vec![0.0, 0.00001, 0.00005, 0.0001, 0.00025, 0.0005, 0.001, 0.002, 0.004, 0.008, 0.016, 0.032, 0.1]
    ).unwrap();
    static ref REQUEST_QUEUE: HistogramVec = register_histogram_vec!(
        "tikv_storage_write_admission_request_queue_seconds",
        "Whole request queue residence by first observed blocked checkpoint; not pure time in that cause; write-path allowlist and detailed diagnostics only",
        &["keyspace_id", "type", "first_block", "outcome"],
        vec![0.00001,0.00005,0.0001,0.00025,0.0005,0.001,0.002,0.004,0.006,0.008,0.01,0.02,0.05,0.1,0.5,1.0,5.0]
    ).unwrap();
    static ref REQUEST_CREDIT_WAIT: HistogramVec = register_histogram_vec!(
        "tikv_storage_write_admission_request_max_credit_wait_seconds",
        "Largest existing credit-timer estimate seen by each terminal request; not its actual wait or a new policy; write-path allowlist only",
        &["keyspace_id", "type", "first_block", "outcome"],
        vec![0.0,0.00001,0.00005,0.0001,0.00025,0.0005,0.001,0.002,0.004,0.006,0.008,0.01,0.02,0.05,0.1,1.0]
    ).unwrap();
    static ref REQUEST_STATES: IntCounterVec = register_int_counter_vec!(
        "tikv_storage_write_admission_request_observed_states_total",
        "Terminal requests checked in each state at least once; states overlap, not polling visits or blocked durations; write-path allowlist only",
        &["keyspace_id", "type", "state", "outcome"]
    ).unwrap();
    static ref REQUEST_BLOCKED_DURATION: HistogramVec = register_histogram_vec!(
        "tikv_storage_write_admission_request_blocked_duration_seconds",
        "Per-request time attributed to each blocked state between controller checkpoints; one request may publish multiple states but attributed intervals are disjoint; write-path allowlist only",
        &["keyspace_id", "type", "state", "outcome"],
        vec![0.00001,0.00005,0.0001,0.00025,0.0005,0.001,0.002,0.004,0.006,0.008,0.01,0.02,0.05,0.1,0.5,1.0,5.0]
    ).unwrap();
    static ref DRAIN_BATCH: HistogramVec = register_histogram_vec!(
        "tikv_storage_write_admission_drain_batch_commands",
        "Auto permits dispatched by one background-loop drain pass, total and largest single-tenant cohort; detailed diagnostics only",
        &["scope"],
        vec![1.0,2.0,4.0,8.0,16.0,32.0,64.0]
    ).unwrap();
    static ref PERMIT_HOLD: HistogramVec = register_histogram_vec!(
        "tikv_storage_write_admission_permit_hold_seconds",
        "Grant to true completion including latches and async waits, after pipelined early responses; write-path allowlist only",
        &["keyspace_id", "type", "execution"],
        vec![0.00005,0.0001,0.00025,0.0005,0.001,0.002,0.004,0.006,0.008,0.01,0.02,0.05,0.1,0.5,1.0,5.0,30.0]
    ).unwrap();
    static ref REQUEST_LOGS: IntCounterVec = register_int_counter_vec!(
        "tikv_storage_write_admission_request_logs_total",
        "Slow request checkpoint logs sampled at most once per keyspace/type/second, with explicit limited count",
        &["keyspace_id", "type", "result"]
    ).unwrap();
    static ref REQUEST_LOG_WINDOWS: Mutex<BTreeMap<(u32, &'static str), Option<Instant>>> = Mutex::new(BTreeMap::new());
    static ref RESOURCE_WINDOW_COMMANDS: HistogramVec = register_histogram_vec!(
        "tikv_storage_write_admission_resource_window_max_commands",
        "Producer-tracked peak commands in every diagnostic sampler window; scrapes retain all completed windows",
        &["resource"],
        vec![0.0,1.0,2.0,4.0,8.0,16.0,32.0,64.0,128.0,256.0,512.0,1024.0,2048.0,4096.0,8192.0,16384.0]
    ).unwrap();
    static ref RESOURCE_WINDOW_BYTES: HistogramVec = register_histogram_vec!(
        "tikv_storage_write_admission_resource_window_max_bytes",
        "Producer-tracked peak estimated command bytes in every diagnostic sampler window; not memtable or RSS",
        &["resource"], exponential_buckets(1024.0,2.0,22).unwrap()
    ).unwrap();
    static ref RESOURCE_WINDOW_DURATION: Histogram = register_histogram!(
        "tikv_storage_write_admission_resource_window_duration_seconds",
        "Actual completed diagnostic peak window duration; normally about 100ms, not refreshed by scrapes",
        vec![0.01,0.05,0.1,0.125,0.25,0.5,1.0,5.0]
    ).unwrap();
    static ref RESOURCE_WINDOW_PEAK: GaugeVec = register_gauge_vec!(
        "tikv_storage_write_admission_resource_window_peak",
        "Exact last completed diagnostic window peak; slower scrapes can skip windows, use window histograms too",
        &["resource", "quantity"]
    ).unwrap();
    static ref RESOURCE_LIFETIME_PEAK: GaugeVec = register_gauge_vec!(
        "tikv_storage_write_admission_resource_lifetime_peak",
        "Exact maximum over completed measured windows in this process; disabling diagnostics does not clear it",
        &["resource", "quantity"]
    ).unwrap();
    static ref RESOURCE_SATURATED_WINDOWS: IntCounterVec = register_int_counter_vec!(
        "tikv_storage_write_admission_resource_saturated_windows_total",
        "Completed diagnostic windows whose producer high watermark reached the configured hard resource limit; not blocked requests or duration",
        &["resource"]
    ).unwrap();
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
    static ref STORE_FLOW: IntCounterVec = register_int_counter_vec!(
        "tikv_storage_write_admission_store_flow_total",
        "Request-lifetime Store flow ownership; skip is not a byte charge",
        &["action", "quantity"]
    ).unwrap();
    static ref MEMORY: GaugeVec = register_gauge_vec!(
        "tikv_storage_write_admission_store_memory",
        "Allocation observations, independent safety guard and memory rate candidates",
        &["kind"]
    ).unwrap();
    static ref MEMORY_GUARD_STATE: GaugeVec = register_gauge_vec!(
        "tikv_storage_write_admission_memory_guard_state",
        "Bounded current and last-entry memory guard reasons",
        &["phase", "reason"]
    ).unwrap();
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

/// Record the actual downstream ownership branch, not the instantaneous mode.
pub fn record_store_flow(action: &str, bytes: usize) {
    STORE_FLOW.with_label_values(&[action, "commands"]).inc();
    STORE_FLOW
        .with_label_values(&[action, "bytes"])
        .inc_by(bytes as u64);
}

pub fn record<T>(c: &Controller<T>, p: Pressure, now: Instant, detailed: bool) {
    record_with_memory_source(c, p, now, detailed, &MEMORY_SOURCE);
}

fn record_with_memory_source<T>(
    c: &Controller<T>,
    p: Pressure,
    now: Instant,
    detailed: bool,
    memory_source: &MemorySourceCollector,
) {
    let memory = &c.memory;
    let guard = &memory.guard;
    memory_source.observe(guard.sample);
    for (name, value) in [
        (
            "enabled",
            f64::from(guard.enabled() && c.io_budget.is_some()),
        ),
        (
            "feedback_enabled",
            f64::from(memory.active() && c.io_budget.is_some()),
        ),
        (
            "allocated_bytes",
            guard.sample.map_or(f64::NAN, |s| s.bytes as f64),
        ),
        (
            "soft_limit_bytes",
            guard.sample.map_or(f64::NAN, |s| s.soft as f64),
        ),
        (
            "hard_limit_bytes",
            guard.sample.map_or(f64::NAN, |s| s.hard as f64),
        ),
        (
            "source_age_seconds",
            guard.sample.map_or(f64::NAN, |s| {
                now.saturating_duration_since(s.at).as_secs_f64()
            }),
        ),
        (
            "process_memory_ratio",
            guard.sample.map_or(f64::NAN, |s| s.process_memory_ratio),
        ),
        ("process_emergency_ratio", guard.process_emergency_ratio),
        (
            "flush_completed",
            guard.sample.map_or(0.0, |s| s.flush_completed as f64),
        ),
        (
            "reclaimed_bytes",
            guard.sample.map_or(0.0, |s| s.reclaimed_bytes as f64),
        ),
        ("recovery_stalled", f64::from(guard.recovery_stalled(now))),
        (
            "recovery_progress_age_seconds",
            guard.recovery_age(now).as_secs_f64(),
        ),
        ("safe_for_seconds", guard.safe_for(now).as_secs_f64()),
        ("elastic_protected", f64::from(guard.protecting)),
        ("guard_paused_seconds", guard.paused_seconds(now)),
        ("guard_entry_allocated_bytes", guard.entry_bytes as f64),
        ("guard_entry_projected_bytes", guard.entry_projected),
        ("guard_entry_growth_bytes_per_second", guard.entry_growth),
        ("guard_entry_process_ratio", guard.entry_process_ratio),
        (
            "smooth_target_cost_per_second",
            memory.target_rate.unwrap_or(f64::NAN),
        ),
        ("growth_bytes_per_second", guard.growth),
        ("source_generation", memory.samples as f64),
        ("guarantee_shrink_risk", f64::from(memory.guarantee_risk)),
        (
            "exploration_memory_safe",
            f64::from(memory.exploration_safe(now)),
        ),
        ("regulated_history", f64::from(memory.regulated)),
        ("recovery_ready", f64::from(memory.recovery_ready(now))),
        ("projected_bytes", guard.projected(now)),
        (
            "paused",
            f64::from(c.mode == Mode::Auto && c.io_budget.is_some() && guard.blocked(now)),
        ),
        ("guard_entries", guard.entries as f64),
        ("guard_exits", guard.exits as f64),
        (
            "grant_cost_per_second",
            memory.grant_rate.unwrap_or(f64::NAN),
        ),
        ("rate_cuts", memory.cuts as f64),
        ("rate_probes", memory.probes as f64),
        ("probe_rollbacks", memory.rollbacks as f64),
        (
            "recovery_delay_seconds",
            memory.recovery_delay.as_secs_f64(),
        ),
    ] {
        MEMORY.with_label_values(&[name]).set(value);
    }
    for (phase, current) in [("current", guard.reason), ("entry", guard.entry_reason)] {
        for reason in [
            "initial",
            "stale_memory",
            "process_memory_stalled",
            "process_memory_exhausted",
            "protect_guarantee",
            "guarantee_reopened",
            "elastic_reopened",
        ] {
            MEMORY_GUARD_STATE
                .with_label_values(&[phase, reason])
                .set(f64::from(reason == current));
        }
    }
    let reserved = c.reserved_head_status(now);
    let mut ceiling_values = BTreeMap::new();
    for (keyspace_id, rate, burst, tokens) in c.tenant_ceiling_status() {
        add_tenant_gauge(
            &mut ceiling_values,
            keyspace_id,
            &[("rate", rate), ("burst", burst), ("tokens", tokens)],
        );
    }
    publish_tenant_gauges(&TENANT_CEILING, &TENANT_CEILING_SERIES, ceiling_values);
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
        "cost_model_change",
        "initial_rate",
        "idle",
        "unknown_pressure",
        "wal",
        "apply",
        "lsm",
        "raft_io",
        "guarantee_only",
        "safety_recovery",
        "budget_precision",
        "healthy",
        "healthy_probe",
        "healthy_fast_probe",
    ] {
        STATE
            .with_label_values(&["reason", reason])
            .set(if c.reason == reason { 1.0 } else { 0.0 });
    }
    let resource_limits = c.resource_limits();
    for (name, value) in [
        ("rate", c.rate.unwrap_or(0.0)),
        (
            "inflight_count_limit",
            resource_limits.inflight_count as f64,
        ),
        (
            "inflight_bytes_limit",
            resource_limits.inflight_bytes as f64,
        ),
        ("pending_bytes_limit", resource_limits.pending_bytes as f64),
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
        publish_tenant_gauges(
            &TENANT_BUDGET,
            &TENANT_BUDGET_SERIES,
            TenantGaugeValues::new(),
        );
        publish_tenant_gauges(
            &TENANT_BLOCK,
            &TENANT_BLOCK_SERIES,
            TenantGaugeValues::new(),
        );
        return;
    };
    let rate = c.rate.expect("dynamic admission has a finite Store rate");
    let active = budget.active_count() as f64;
    let guarantee_pool = budget.guaranteed_rate();
    let elastic_pool = (rate - guarantee_pool).max(0.0);
    for (kind, value) in [
        ("store_rate", rate),
        ("active_keyspaces", active),
        (
            "requested_guarantee_pool_rate",
            active * budget.config.guarantee_rate,
        ),
        ("guarantee_pool_rate", guarantee_pool),
        (
            "per_keyspace_guarantee_rate",
            if active > 0.0 {
                guarantee_pool / active
            } else {
                0.0
            },
        ),
        ("elastic_pool_rate", elastic_pool),
        ("effective_elastic_rate", budget.effective_rate),
        ("total_tokens", budget.total_tokens()),
        ("elastic_tokens", budget.store_tokens()),
        ("probe_debt", budget.probe_debt()),
        ("protected_debt", budget.protected_debt()),
        ("protected_debt_limit", budget.protected_debt_limit()),
        ("store_total_debt", budget.store_total_debt()),
        (
            "protected_debt_grants",
            budget.protected_debt_grants() as f64,
        ),
        ("protected_debt_granted_cost", budget.protected_debt_cost()),
        ("probe_outstanding", f64::from(budget.probe_outstanding())),
        ("changes", budget.changes as f64),
        ("capacity_shortfall", budget.shortfall),
        ("relief_ineffective", budget.relief_ineffective as f64),
    ] {
        IO_BUDGET.with_label_values(&[kind]).set(value);
    }
    for reason in [
        "seed",
        "live_stall",
        "insufficient_samples",
        "stale",
        "ineffective_relief",
        "service_floor",
        "stall_restart_probe",
        "stall_recovery",
    ] {
        IO_REASON
            .with_label_values(&[reason])
            .set(if budget.reason == reason { 1.0 } else { 0.0 });
    }
    for (kind, value) in c.recovery.status(now) {
        RECOVERY.with_label_values(&[kind]).set(value);
    }
    let (point, epoch, valid) = c.recovery_history_status();
    for (kind, value) in [
        ("historical_rate", point.unwrap_or(f64::NAN)),
        ("historical_epoch", epoch as f64),
        ("historical_valid", f64::from(valid)),
    ] {
        RECOVERY.with_label_values(&[kind]).set(value);
    }
    for block in super::recovery::Block::ALL {
        RECOVERY_BLOCK
            .with_label_values(&[block.label()])
            .set(f64::from(c.recovery.blocked == block));
    }
    let (causes, health) = c.dynamic_feedback_status();
    for (domain, bit, state) in [
        ("raft_io", 1, health[0]),
        ("apply", 2, health[1]),
        ("lsm", 4, health[2]),
    ] {
        DYNAMIC_FEEDBACK
            .with_label_values(&[domain, "active_cut_cause"])
            .set(f64::from(causes & bit != 0));
        DYNAMIC_FEEDBACK
            .with_label_values(&[domain, "health"])
            .set(match state {
                Health::Unknown => -1.0,
                Health::Healthy => 0.0,
                Health::Hold => 0.5,
                Health::Pressured => 1.0,
            });
    }
    for (kind, value) in budget.feedback_status(now) {
        IO_BUDGET.with_label_values(&[kind]).set(value);
    }
    let mut tenant_values = BTreeMap::new();
    for tenant in budget.tenant_status() {
        add_tenant_gauge(
            &mut tenant_values,
            tenant.tenant,
            &[
                ("requested_guarantee_rate", tenant.nominal),
                ("effective_guarantee_rate", tenant.guaranteed),
                ("elastic_borrow_rate_limit", tenant.elastic),
                ("guarantee_tokens", tenant.guarantee_tokens),
                ("guarantee_debt", tenant.guarantee_debt),
                ("guarantee_debt_limit", tenant.guarantee_debt_limit),
                ("elastic_tokens", tenant.elastic_tokens),
                ("burst_cost", tenant.burst),
                (
                    "guarantee_shortfall",
                    (tenant.nominal - tenant.guaranteed).max(0.0),
                ),
                ("granted_guarantee_cost", tenant.grants[0]),
                ("granted_elastic_cost", tenant.grants[1]),
                ("refunded_guarantee_cost", tenant.refunds[0]),
                ("refunded_elastic_cost", tenant.refunds[1]),
                ("protected_debt_grants", tenant.protected_debt_grants as f64),
                ("protected_debt_granted_cost", tenant.protected_debt_cost),
            ],
        );
    }
    let mut block_values = BTreeMap::new();
    for tenant in c.tenant_resources() {
        add_tenant_gauge(
            &mut tenant_values,
            tenant.tenant,
            &[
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
            ],
        );
        let id = tenant_metric_label(tenant.tenant);
        for reason in TenantBlock::ALL {
            *block_values
                .entry((id.clone(), reason.label()))
                .or_insert(0.0) += f64::from(reason == tenant.block);
        }
    }
    publish_tenant_gauges(&TENANT_BUDGET, &TENANT_BUDGET_SERIES, tenant_values);
    publish_tenant_gauges(&TENANT_BLOCK, &TENANT_BLOCK_SERIES, block_values);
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
    use std::{sync::mpsc, thread};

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

    fn memory_sample(at: Instant, bytes: u64) -> MemorySample {
        MemorySample {
            at,
            bytes,
            soft: 600,
            hard: 1000,
            enabled: false,
            flush_completed: 0,
            reclaimed_bytes: 0,
            process_memory_ratio: 0.0,
        }
    }

    fn memory_source_values(families: Vec<MetricFamily>) -> BTreeMap<String, f64> {
        assert_eq!(families.len(), 1);
        let family = &families[0];
        assert_eq!(family.get_name(), MEMORY_SOURCE_NAME);
        assert_eq!(family.get_field_type(), MetricType::GAUGE);
        assert_eq!(family.get_metric().len(), 4);
        family
            .get_metric()
            .iter()
            .map(|metric| {
                assert_eq!(metric.get_label().len(), 1);
                assert_eq!(metric.get_label()[0].get_name(), "kind");
                (
                    metric.get_label()[0].get_value().to_owned(),
                    metric.get_gauge().get_value(),
                )
            })
            .collect()
    }

    #[test]
    fn test_memory_source_elapsed_uses_source_time_and_scrapes_only_age_it() {
        let collector = MemorySourceCollector::new();
        assert!(collector.collect().is_empty());
        let at = Instant::now();
        collector.observe(Some(memory_sample(at, 100)));
        let first = memory_source_values(collector.collect_with_clock(|| at));
        assert_eq!(first["generation"], 1.0);
        assert_eq!(first["sample_elapsed_seconds"], 0.0);
        assert_eq!(first["allocated_bytes"], 100.0);

        for seconds in [5, 10_000] {
            let old = memory_source_values(
                collector.collect_with_clock(|| at + Duration::from_secs(seconds)),
            );
            assert_eq!(old["generation"], first["generation"]);
            assert_eq!(
                old["sample_elapsed_seconds"],
                first["sample_elapsed_seconds"]
            );
            assert_eq!(old["allocated_bytes"], first["allocated_bytes"]);
            assert_eq!(old["source_age_seconds"], seconds as f64);
        }

        collector.observe(Some(memory_sample(at + Duration::from_secs(3), 400)));
        let next =
            memory_source_values(collector.collect_with_clock(|| at + Duration::from_secs(50_000)));
        assert_eq!(next["generation"], 2.0);
        assert_eq!(
            next["sample_elapsed_seconds"] - first["sample_elapsed_seconds"],
            3.0
        );
        assert_eq!(next["source_age_seconds"], 49_997.0);
        assert_eq!(
            (next["allocated_bytes"] - first["allocated_bytes"])
                / (next["sample_elapsed_seconds"] - first["sample_elapsed_seconds"]),
            100.0
        );
    }

    #[test]
    fn test_memory_source_ignores_missing_repeated_and_reordered_samples() {
        let collector = MemorySourceCollector::new();
        let at = Instant::now();
        collector.observe(Some(memory_sample(at, 100)));
        collector.observe(None);
        collector.observe(Some(memory_sample(at, 999)));
        collector.observe(Some(memory_sample(at - Duration::from_secs(1), 999)));
        let unchanged =
            memory_source_values(collector.collect_with_clock(|| at + Duration::from_secs(4)));
        assert_eq!(unchanged["generation"], 1.0);
        assert_eq!(unchanged["allocated_bytes"], 100.0);
        assert_eq!(unchanged["source_age_seconds"], 4.0);

        // Reclamation is a new observation even when the allocation decreases.
        collector.observe(Some(memory_sample(at + Duration::from_secs(2), 50)));
        collector.observe(Some(memory_sample(at + Duration::from_secs(1), 999)));
        let next =
            memory_source_values(collector.collect_with_clock(|| at + Duration::from_secs(4)));
        assert_eq!(next["generation"], 2.0);
        assert_eq!(next["sample_elapsed_seconds"], 2.0);
        assert_eq!(next["allocated_bytes"], 50.0);
        assert_eq!(next["source_age_seconds"], 2.0);
    }

    #[test]
    fn test_memory_source_collect_keeps_one_epoch_during_concurrent_publication() {
        let collector = MemorySourceCollector::new();
        let at = Instant::now();
        collector.observe(Some(memory_sample(at, 111)));
        let writer = collector.clone();
        let (publish, begin) = mpsc::channel();
        let (published, done) = mpsc::channel();
        let writer = thread::spawn(move || {
            begin.recv_timeout(Duration::from_secs(5)).unwrap();
            writer.observe(Some(memory_sample(at + Duration::from_secs(2), 222)));
            published.send(()).unwrap();
        });
        let old = memory_source_values(collector.collect_with_clock(|| {
            // The collector has copied and unlocked its tuple before asking
            // for time. Publish a complete new epoch before rendering the old.
            publish.send(()).unwrap();
            done.recv_timeout(Duration::from_secs(5)).unwrap();
            at + Duration::from_secs(10)
        }));
        writer.join().unwrap();
        assert_eq!(old["generation"], 1.0);
        assert_eq!(old["sample_elapsed_seconds"], 0.0);
        assert_eq!(old["allocated_bytes"], 111.0);
        assert_eq!(old["source_age_seconds"], 10.0);
        let new =
            memory_source_values(collector.collect_with_clock(|| at + Duration::from_secs(10)));
        assert_eq!(new["generation"], 2.0);
        assert_eq!(new["sample_elapsed_seconds"], 2.0);
        assert_eq!(new["allocated_bytes"], 222.0);
        assert_eq!(new["source_age_seconds"], 8.0);
    }

    #[test]
    fn test_memory_source_registered_clone_exports_the_shared_snapshot() {
        let collector = MemorySourceCollector::new();
        let registry = prometheus::Registry::new();
        registry.register(Box::new(collector.clone())).unwrap();
        assert!(registry.gather().is_empty());
        let at = Instant::now() - Duration::from_secs(3);
        collector.observe(Some(memory_sample(at, 100)));
        collector.observe(Some(memory_sample(at + Duration::from_secs(1), 200)));
        let values = memory_source_values(registry.gather());
        assert_eq!(values["generation"], 2.0);
        assert_eq!(values["sample_elapsed_seconds"], 1.0);
        assert_eq!(values["allocated_bytes"], 200.0);
        assert!(values["source_age_seconds"] >= 2.0);
    }

    #[test]
    fn test_memory_source_survives_modes_cost_resets_and_disabled_diagnostics() {
        let collector = MemorySourceCollector::new();
        let at = Instant::now();
        let mut controller = Controller::<()>::new(
            super::super::controller::Limits {
                pending_bytes: 100_000,
                tenant_pending_bytes: 30_000,
                inflight_bytes: 50_000,
                inflight_count: 8,
            },
            at,
        );
        let pressure = super::super::Sampler::new().sample_at(None, at).pressure;
        controller
            .memory
            .observe(Some(memory_sample(at, 100)), false, at);
        for mode in [Mode::Off, Mode::Auto, Mode::DryRun, Mode::Off] {
            controller.set_mode(mode, at);
            record_with_memory_source(&controller, pressure, at, false, &collector);
            let values = memory_source_values(collector.collect_with_clock(|| at));
            assert_eq!(values["generation"], 1.0);
            assert_eq!(values["sample_elapsed_seconds"], 0.0);
            assert_eq!(values["allocated_bytes"], 100.0);
        }

        let mut model = controller.cost_model;
        model.key_cost += 1;
        controller.set_cost_model(model, at).unwrap();
        assert_eq!(controller.memory.samples, 0);
        record_with_memory_source(&controller, pressure, at, false, &collector);
        let unchanged = memory_source_values(collector.collect_with_clock(|| at));
        assert_eq!(unchanged["generation"], 1.0);
        assert_eq!(unchanged["sample_elapsed_seconds"], 0.0);

        let next = at + Duration::from_secs(6);
        controller
            .memory
            .observe(Some(memory_sample(next, 700)), false, next);
        record_with_memory_source(&controller, pressure, next, false, &collector);
        let values = memory_source_values(collector.collect_with_clock(|| next));
        assert_eq!(values["generation"], 2.0);
        assert_eq!(values["sample_elapsed_seconds"], 6.0);
        assert_eq!(values["allocated_bytes"], 700.0);
    }

    #[test]
    fn test_tenant_gauge_labels_bound_lifetime_cardinality() {
        let mut ids = TenantMetricIds::default();
        for id in 0..MAX_METRIC_KEYSPACES as u32 {
            assert_eq!(ids.label(id), id.to_string());
        }
        assert_eq!(ids.label(MAX_METRIC_KEYSPACES as u32), "overflow");
        assert_eq!(ids.label(u32::MAX), "overflow");
        assert_eq!(ids.label(0), "0");
        assert_eq!(ids.0.len(), MAX_METRIC_KEYSPACES);
    }

    #[test]
    fn test_tenant_gauge_series_retires_departed_tenants_and_zeros_overflow() {
        let mut series = TenantGaugeSeries::default();
        let mut first = TenantGaugeValues::from([
            (("1".to_owned(), "pending"), 3.0),
            (("overflow".to_owned(), "pending"), 5.0),
        ]);
        assert!(series.advance(&mut first).is_empty());

        let mut second = TenantGaugeValues::from([(("2".to_owned(), "pending"), 7.0)]);
        assert_eq!(
            series.advance(&mut second),
            vec![("1".to_owned(), "pending")]
        );
        assert_eq!(second.get(&("overflow".to_owned(), "pending")), Some(&0.0));

        let mut empty = TenantGaugeValues::new();
        assert_eq!(
            series.advance(&mut empty),
            vec![("2".to_owned(), "pending")]
        );
        assert_eq!(empty.get(&("overflow".to_owned(), "pending")), Some(&0.0));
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
            command: crate::storage::metrics::CommandKind::prewrite,
        };
        let file = Work {
            tenant: 7,
            bytes: 65536,
            keys: 0,
            txn_file: true,
            command: crate::storage::metrics::CommandKind::prewrite,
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
                    command: crate::storage::metrics::CommandKind::prewrite,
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

    #[test]
    fn test_dispatch_counters_separate_sources_with_bounded_keyspace_churn() {
        let family = IntCounterVec::new(
            Opts::new("test_dispatch", "test"),
            &["keyspace_id", "source"],
        )
        .unwrap();
        let mut counters = DispatchCounters::new(family);
        for tenant in 0..1000 {
            counters.record_new_keyspace(tenant, true);
            counters.record_new_keyspace(tenant, false);
        }
        assert_eq!(counters.keyspaces.len(), MAX_METRIC_KEYSPACES);
        for tenant in counters.keyspaces.values() {
            assert_eq!(tenant[0].get(), 1);
            assert_eq!(tenant[1].get(), 1);
        }
        for counter in &counters.overflow {
            assert_eq!(counter.get(), 1000 - MAX_METRIC_KEYSPACES as u64);
        }
        assert_eq!(
            counters.family.collect()[0].get_metric().len(),
            (MAX_METRIC_KEYSPACES + 1) * 2
        );
    }
}
