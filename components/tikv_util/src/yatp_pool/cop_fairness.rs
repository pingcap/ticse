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

//! Per-pool Cop admission and execution-cost history. Request IDs live only in
//! YATP metadata within this process. They are never part of the wire protocol.

use std::{
    cell::RefCell,
    collections::{HashMap, VecDeque},
    sync::{
        Arc, Weak,
        atomic::{AtomicBool, AtomicI64, AtomicU8, AtomicU64, Ordering},
    },
    time::{Duration, Instant},
};

use dashmap::DashMap;
use parking_lot::Mutex;
use prometheus::{
    Histogram, HistogramVec, IntCounter, IntCounterVec, IntGauge, IntGaugeVec,
    register_histogram_vec, register_int_counter_vec, register_int_gauge_vec,
};
use serde::{Deserialize, Serialize};

use crate::config::{ReadableDuration, ReadableSize};

lazy_static::lazy_static! {
    static ref EVENTS: IntCounterVec = register_int_counter_vec!(
        "tikv_cop_fairness_events_total",
        "Cop admission and classification events",
        &["pool", "class", "event"]
    ).unwrap();
    static ref HELD: IntGaugeVec = register_int_gauge_vec!(
        "tikv_cop_fairness_reserved",
        "Resources held by Cop requests in each class",
        &["pool", "class", "resource"]
    ).unwrap();
    static ref CPU: IntCounterVec = register_int_counter_vec!(
        "tikv_cop_fairness_cpu_microseconds_total",
        "Thread CPU microseconds used by Cop requests",
        &["pool", "class"]
    ).unwrap();
    static ref QUEUE_WAIT: HistogramVec = register_histogram_vec!(
        "tikv_cop_fairness_wait_seconds",
        "Time from admission to execution",
        &["pool", "class"],
        prometheus::exponential_buckets(0.00001, 4.0, 12).unwrap()
    ).unwrap();
    static ref HEAVY_SHARE: HistogramVec = register_histogram_vec!(
        "tikv_cop_fairness_heavy_share",
        "Effective heavy CPU weight for active tenant control windows",
        &["pool"],
        vec![0.25, 0.30, 0.35, 0.40, 0.45, 0.50, 0.55, 0.60, 0.65, 0.75, 0.87]
    ).unwrap();
}

struct ClassMetrics {
    cpu: IntCounter,
    wait: Histogram,
    held: [IntGauge; 4],
    accepted: IntCounter,
    completed: IntCounter,
    migrated: IntCounter,
}
impl ClassMetrics {
    fn new(pool: &str, class: &str) -> Self {
        let event = |name| EVENTS.with_label_values(&[pool, class, name]);
        Self {
            cpu: CPU.with_label_values(&[pool, class]),
            wait: QUEUE_WAIT.with_label_values(&[pool, class]),
            held: ["waiting", "executing", "bytes", "inflight"]
                .map(|kind| HELD.with_label_values(&[pool, class, kind])),
            accepted: event("accepted"),
            completed: event("completed"),
            migrated: event("migrated"),
        }
    }
    fn adjust(&self, delta: Usage, sign: i64) {
        for (g, n) in
            self.held
                .iter()
                .zip([delta.waiting, delta.executing, delta.bytes, delta.inflight])
        {
            if n > 0 {
                g.add(sign * n.min(i64::MAX as u64) as i64);
            }
        }
    }
}

/// Rollout mode for one physical execution pool.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "kebab-case")]
pub enum CopFairnessMode {
    #[default]
    Off,
    Observe,
    Enforce,
}

/// Restart-only thresholds, per-keyspace resource ceilings and history bounds.
#[derive(Clone, Copy, Debug, PartialEq, Deserialize, Serialize)]
#[serde(default, rename_all = "kebab-case")]
pub struct CopFairnessConfig {
    pub mode: CopFairnessMode,
    pub cpu_threshold: ReadableDuration,
    pub scan_bytes_threshold: ReadableSize,
    pub scan_keys_threshold: u64,
    pub normal_wait_target: ReadableDuration,
    pub initial_heavy_cpu_percent: u8,
    pub min_heavy_cpu_percent: u8,
    pub max_keyspaces: usize,
    pub max_digests_per_keyspace: usize,
    pub max_waiting: usize,
    pub max_executing: usize,
    pub max_bytes: ReadableSize,
}

impl Default for CopFairnessConfig {
    fn default() -> Self {
        Self {
            mode: CopFairnessMode::Off,
            cpu_threshold: ReadableDuration::millis(10),
            scan_bytes_threshold: ReadableSize::mb(4),
            scan_keys_threshold: 10_000,
            normal_wait_target: ReadableDuration::millis(10),
            initial_heavy_cpu_percent: 65,
            min_heavy_cpu_percent: 25,
            max_keyspaces: 256,
            max_digests_per_keyspace: 128,
            max_waiting: 128,
            max_executing: 16,
            max_bytes: ReadableSize::gb(1),
        }
    }
}

impl CopFairnessConfig {
    /// Returns whether thresholds and independent reservations are
    /// representable.
    pub fn is_valid(&self) -> bool {
        self.cpu_threshold.0.as_micros() > 0
            && self.scan_bytes_threshold.0 > 0
            && self.scan_keys_threshold > 0
            && !self.normal_wait_target.0.is_zero()
            && (1..=87).contains(&self.initial_heavy_cpu_percent)
            && (1..=self.initial_heavy_cpu_percent).contains(&self.min_heavy_cpu_percent)
            && self.max_keyspaces > 0
            && self.max_digests_per_keyspace > 0
            && self.max_waiting >= 3
            && self.max_executing >= 3
            && self.max_bytes.0 >= 8
    }
}

/// Stable SQL fingerprint supplied by TiDB.
pub type SqlDigest = [u8; 32];

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[repr(u8)]
pub(super) enum Class {
    Normal,
    Probe,
    Heavy,
}

impl Class {
    pub(super) fn index(self) -> usize {
        self as usize
    }
    fn name(self) -> &'static str {
        ["normal", "probe", "heavy"][self.index()]
    }
    fn from_index(value: u8) -> Self {
        match value {
            0 => Self::Normal,
            2 => Self::Heavy,
            _ => Self::Probe,
        }
    }
}

#[derive(Clone, Copy, Eq, PartialEq, Hash, Debug)]
enum SampleId {
    Statement(u64, u64),
    Request(u64),
}

#[derive(Default)]
struct Cost {
    cpu_us: u64,
    bytes: u64,
    keys: u64,
}

impl Cost {
    fn crosses(&self, c: &CopFairnessConfig, multiplier: u64) -> bool {
        self.cpu_us >= (c.cpu_threshold.0.as_micros() as u64).saturating_mul(multiplier)
            || self.bytes >= c.scan_bytes_threshold.0.saturating_mul(multiplier)
            || self.keys >= c.scan_keys_threshold.saturating_mul(multiplier)
    }
    fn cool(&self, c: &CopFairnessConfig) -> bool {
        self.cpu_us.saturating_mul(2) < c.cpu_threshold.0.as_micros() as u64
            && self.bytes.saturating_mul(2) < c.scan_bytes_threshold.0
            && self.keys.saturating_mul(2) < c.scan_keys_threshold
    }
}

#[derive(Default)]
struct Sample {
    cost: Cost,
    crossed: bool,
    extreme: bool,
    finished: bool,
    holders: usize,
}

/// Samples for the same statement share scan work and can cast only one vote.
/// Keep the most recent five plus all live executions; the latter are bounded
/// by admission. A completed sample can receive delayed Region fragments.
struct History {
    samples: HashMap<SampleId, Sample>,
    recent: VecDeque<SampleId>,
    last_hot: Option<u64>,
    consecutive_hot: bool,
    last_window: Option<u64>,
    window_all_cool: bool,
    window_completed: bool,
    cool_windows: u8,
    probe_completions: u8,
    confirmed: bool,
}

impl Default for History {
    fn default() -> Self {
        Self {
            samples: HashMap::new(),
            recent: VecDeque::new(),
            last_hot: None,
            consecutive_hot: false,
            last_window: None,
            window_all_cool: true,
            window_completed: false,
            cool_windows: 0,
            probe_completions: 0,
            confirmed: false,
        }
    }
}

impl History {
    fn register(&mut self, id: SampleId) {
        self.samples.entry(id).or_default().holders += 1;
    }

    fn remember(&mut self, id: SampleId) {
        if self.recent.contains(&id) {
            return;
        }
        self.recent.push_back(id);
        if self.recent.len() > 5 {
            let old = self.recent.pop_front().unwrap();
            if self.samples[&old].holders == 0 {
                self.samples.remove(&old);
            }
        }
    }

    fn advance(&mut self, now: u64, digest: &Digest) {
        if self.last_window == Some(now) {
            return;
        }
        if self.window_completed && self.window_all_cool {
            self.cool_windows = self.cool_windows.saturating_add(1);
            if self.cool_windows >= 5
                && digest.class() == Class::Heavy
                && !self.samples.values().any(|s| s.holders > 0 && s.crossed)
            {
                digest.set_class(Class::Probe);
                self.confirmed = false;
                self.probe_completions = 0;
                self.cool_windows = 0;
                self.consecutive_hot = false;
                self.last_hot = None;
            }
        } else if !self.window_all_cool {
            self.cool_windows = 0;
        }
        self.last_window = Some(now);
        self.window_completed = false;
        self.window_all_cool = true;
    }

    fn observe(
        &mut self,
        digest: &Digest,
        id: SampleId,
        delta: Cost,
        complete: bool,
        config: &CopFairnessConfig,
        now: u64,
    ) -> bool {
        self.advance(now, digest);
        let sample = self.samples.get_mut(&id).unwrap();
        sample.cost.cpu_us = sample.cost.cpu_us.saturating_add(delta.cpu_us);
        sample.cost.bytes = sample.cost.bytes.saturating_add(delta.bytes);
        sample.cost.keys = sample.cost.keys.saturating_add(delta.keys);
        let crossed = sample.cost.crosses(config, 1);
        let extreme = sample.cost.crosses(config, 4);
        let first_cross = crossed && !sample.crossed;
        let first_extreme = extreme && !sample.extreme;
        let finished = complete && !sample.finished && sample.holders == 1;
        let cool = sample.cost.cool(config);
        sample.crossed |= crossed;
        sample.extreme |= extreme;
        sample.finished |= finished;
        if !cool {
            self.window_all_cool = false;
        }
        if complete {
            self.window_completed = true;
        }
        if first_cross || finished {
            self.remember(id);
        }
        if first_cross {
            self.probe_completions = 0;
            if self.last_hot != Some(now) {
                self.consecutive_hot =
                    self.last_hot == now.checked_sub(1) && self.last_hot.is_some();
                self.last_hot = Some(now);
            }
        }
        let confirmed = first_cross
            && self.consecutive_hot
            && self
                .recent
                .iter()
                .filter(|key| self.samples[key].crossed)
                .count()
                >= 3;
        if first_extreme || confirmed {
            self.confirmed |= confirmed;
            digest.set_class(Class::Heavy);
            self.cool_windows = 0;
        } else if finished && !crossed && digest.class() == Class::Probe {
            self.probe_completions += 1;
            if self.probe_completions >= 3 {
                digest.set_class(Class::Normal);
            }
        }
        crossed
    }

    fn release(&mut self, id: SampleId) {
        let s = self.samples.get_mut(&id).unwrap();
        s.holders -= 1;
        if s.holders == 0 && !self.recent.contains(&id) {
            self.samples.remove(&id);
        }
    }
}

#[derive(Default)]
struct LastActivity(AtomicU64);
impl LastActivity {
    fn touch(&self, window: u64) {
        self.0.fetch_max(window, Ordering::Relaxed);
    }
    fn expired(&self, window: u64) -> bool {
        let last = self.0.load(Ordering::Relaxed);
        last != 0 && window.saturating_sub(last) >= HISTORY_TTL.as_secs()
    }
}

pub(super) struct Digest {
    pub(super) slot: u64,
    class: AtomicU8,
    last_activity: LastActivity,
    pub(super) service: [Arc<AtomicI64>; 3],
    history: Mutex<History>,
}
impl Digest {
    fn new(slot: u64) -> Self {
        Self {
            slot,
            class: AtomicU8::new(Class::Probe as u8),
            last_activity: Default::default(),
            service: Default::default(),
            history: Mutex::new(History::default()),
        }
    }
    pub(super) fn class(&self) -> Class {
        Class::from_index(self.class.load(Ordering::Relaxed))
    }
    fn set_class(&self, class: Class) {
        self.class.store(class as u8, Ordering::Relaxed);
    }
}

#[derive(Clone, Copy, Default, Debug)]
struct Usage {
    waiting: u64,
    executing: u64,
    bytes: u64,
    inflight: u64,
}

impl Usage {
    fn add(&mut self, delta: Self) {
        self.inflight += delta.inflight;
        self.waiting += delta.waiting;
        self.executing += delta.executing;
        self.bytes += delta.bytes;
    }
    fn sub(&mut self, delta: Self) {
        self.inflight -= delta.inflight;
        self.waiting -= delta.waiting;
        self.executing -= delta.executing;
        self.bytes -= delta.bytes;
    }
}

struct Tenant {
    digests: Mutex<HashMap<SqlDigest, Arc<Digest>>>,
    last_activity: LastActivity,
    usage: Mutex<[Usage; 3]>,
    pending: Mutex<ExecutionQueue>,
    live: AtomicU64,
    last_digest_sweep: AtomicU64,
}

impl Tenant {
    fn new() -> Self {
        Self {
            digests: Mutex::new(HashMap::new()),
            last_activity: Default::default(),
            usage: Mutex::default(),
            pending: Mutex::default(),
            live: AtomicU64::new(0),
            last_digest_sweep: AtomicU64::new(0),
        }
    }

    fn fits(usage: &[Usage; 3], class: Class, cap: Usage, delta: Usage) -> bool {
        let fits = |limit: u64, used: [u64; 3], add: u64, memory: bool| {
            if add == 0 {
                return true;
            }
            if limit <= 2 {
                let total = used.iter().copied().sum::<u64>();
                let shared = limit.saturating_sub(1).max(1);
                let occupied = if class == Class::Normal {
                    used[0]
                } else {
                    used[1] + used[2]
                };
                return total.saturating_add(add) <= limit
                    && occupied.saturating_add(add) <= shared;
            }
            let probe = (limit / 8).max(1);
            let normal = if memory {
                (limit / 8 * 3).max(1)
            } else {
                (limit / 4).max(1)
            };
            let heavy = limit.saturating_sub(normal + probe);
            let class_max = match class {
                Class::Normal => limit.saturating_sub(probe).saturating_sub(used[2]),
                Class::Probe => probe,
                Class::Heavy => heavy,
            };
            used[class.index()].saturating_add(add) <= class_max
                && used.iter().fold(add, |total, n| total.saturating_add(*n)) <= limit
        };
        fits(
            cap.inflight,
            usage.map(|s| s.inflight),
            delta.inflight,
            false,
        ) && fits(cap.waiting, usage.map(|s| s.waiting), delta.waiting, false)
            && fits(
                cap.executing,
                usage.map(|s| s.executing),
                delta.executing,
                false,
            )
            && fits(cap.bytes, usage.map(|s| s.bytes), delta.bytes, true)
    }
}

struct Waiter {
    id: u64,
    request: Arc<CopRequest>,
    grant: tokio::sync::oneshot::Sender<CopExecution>,
}

#[derive(Default)]
struct ExecutionQueue {
    waiters: VecDeque<Waiter>,
    next_class: usize,
}

impl Tenant {
    /// Select a class with capacity, then rotate that digest behind its peers.
    /// A blocked class cannot stall dispatch to a class with a reservation.
    fn dispatch(&self) {
        loop {
            let grant = {
                let mut queue = self.pending.lock();
                if queue.waiters.is_empty() {
                    return;
                }
                let used = *self.usage.lock();
                let delta = Usage {
                    executing: 1,
                    ..Default::default()
                };
                let index = (0..3)
                    .map(|offset| (queue.next_class + offset) % 3)
                    .find_map(|class| {
                        queue.waiters.iter().position(|w| {
                            let group = w.request.class();
                            group.index() == class
                                && Tenant::fits(&used, group, w.request.cap, delta)
                        })
                    });
                let Some(index) = index else {
                    return;
                };
                let waiter = queue.waiters.remove(index).unwrap();
                let Some(slot) = waiter.request.reserve_execution() else {
                    queue.waiters.push_back(waiter);
                    continue;
                };
                let class = waiter.request.class();
                let digest = waiter.request.digest_slot();
                queue.next_class = (class.index() + 1) % 3;
                // Stable partition preserves arrival order within each digest.
                let mut siblings = VecDeque::new();
                for _ in 0..queue.waiters.len() {
                    let next = queue.waiters.pop_front().unwrap();
                    if next.request.class() == class && next.request.digest_slot() == digest {
                        siblings.push_back(next);
                    } else {
                        queue.waiters.push_back(next);
                    }
                }
                queue.waiters.append(&mut siblings);
                (waiter.grant, slot)
            };
            let _ = grant.0.send(grant.1);
        }
    }
}

/// Remove a queued request on timeout, disconnect or shutdown.
struct WaitRegistration<'a>(&'a Tenant, u64);
impl Drop for WaitRegistration<'_> {
    fn drop(&mut self) {
        self.0.pending.lock().waiters.retain(|w| w.id != self.1);
    }
}

/// Cost history and outstanding requests for one independently configured pool.
pub struct CopFairness {
    pub(super) config: CopFairnessConfig,
    epoch: Instant,
    pool: String,
    last_tenant_sweep: AtomicU64,
    metrics: [ClassMetrics; 3],
    next_id: AtomicU64,
    tenants: Mutex<HashMap<u32, Arc<Tenant>>>,
    overflow: Arc<Tenant>,
    requests: DashMap<u64, Weak<CopRequest>>,
    prefixes: Arc<tokio::sync::Semaphore>,
}

const HISTORY_TTL: Duration = Duration::from_secs(120);

impl CopFairness {
    fn window(&self) -> u64 {
        self.epoch.elapsed().as_secs().saturating_add(1)
    }

    fn event(&self, class: Class, reason: &str) {
        EVENTS
            .with_label_values(&[&self.pool, class.name(), reason])
            .inc();
    }

    pub(super) fn new(config: CopFairnessConfig, pool: &str) -> Self {
        Self {
            config,
            pool: pool.to_owned(),
            last_tenant_sweep: AtomicU64::new(0),
            metrics: [Class::Normal, Class::Probe, Class::Heavy]
                .map(|c| ClassMetrics::new(pool, c.name())),
            epoch: Instant::now(),
            next_id: AtomicU64::new(2),
            tenants: Mutex::default(),
            overflow: Arc::new(Tenant::new()),
            requests: DashMap::new(),
            prefixes: Arc::new(tokio::sync::Semaphore::new(
                config.max_waiting.min(tokio::sync::Semaphore::MAX_PERMITS),
            )),
        }
    }

    /// Reserves ingress capacity before a request can consume a pool slot.
    /// `statement` is (start_ts, task_id) only when both identify an execution.
    pub fn admit(
        self: &Arc<Self>,
        keyspace: u32,
        digest: Option<SqlDigest>,
        statement: Option<(u64, u64)>,
        bytes: u64,
        limits: CopLimits,
    ) -> Option<Arc<CopRequest>> {
        let now = Instant::now();
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let window = self.window();
        let tenant = {
            let mut tenants = self.tenants.lock();
            if !tenants.contains_key(&keyspace)
                && tenants.len() >= self.config.max_keyspaces
                && self.last_tenant_sweep.swap(window, Ordering::Relaxed) != window
            {
                tenants.retain(|_, t| Arc::strong_count(t) > 1 || !t.last_activity.expired(window));
            }
            if tenants.len() < self.config.max_keyspaces || tenants.contains_key(&keyspace) {
                let t = tenants
                    .entry(keyspace)
                    .or_insert_with(|| Arc::new(Tenant::new()));
                t.last_activity.touch(window);
                Arc::clone(t)
            } else {
                Arc::clone(&self.overflow)
            }
        };
        let tagged = digest.is_some();
        let digest = digest
            .filter(|_| !Arc::ptr_eq(&tenant, &self.overflow))
            .and_then(|key| {
                let mut entries = tenant.digests.lock();
                if !entries.contains_key(&key)
                    && entries.len() >= self.config.max_digests_per_keyspace
                    && tenant.last_digest_sweep.swap(window, Ordering::Relaxed) != window
                {
                    entries.retain(|_, d| {
                        Arc::strong_count(d) > 1 || !d.last_activity.expired(window)
                    });
                }
                if entries.len() >= self.config.max_digests_per_keyspace
                    && !entries.contains_key(&key)
                {
                    return None;
                }
                let d = entries
                    .entry(key)
                    .or_insert_with(|| Arc::new(Digest::new(id)));
                if d.last_activity.expired(window) && Arc::strong_count(d) == 1 {
                    *d = Arc::new(Digest::new(id));
                }
                d.last_activity.touch(window);
                Some(Arc::clone(d))
            });
        if digest.is_none() {
            self.event(
                Class::Probe,
                if tagged {
                    "history_overflow"
                } else {
                    "missing_digest"
                },
            );
        }
        let sample = statement.map_or(SampleId::Request(id), |(ts, task)| {
            SampleId::Statement(ts, task)
        });
        let class = digest.as_ref().map_or(Class::Probe, |d| d.class());
        let cap = Usage {
            inflight: limits.inflight,
            waiting: (self.config.max_waiting as u64).min(limits.waiting),
            executing: (self.config.max_executing as u64).min(limits.executing),
            bytes: self.config.max_bytes.0.min(limits.bytes),
        };
        let held = Usage {
            inflight: 1,
            waiting: 1,
            executing: 0,
            bytes,
        };
        {
            let mut used = tenant.usage.lock();
            if self.config.mode == CopFairnessMode::Enforce
                && !Tenant::fits(&used, class, cap, held)
            {
                self.event(class, "ingress_full");
                return None;
            }
            if !self.enforcing()
                && tenant.live.load(Ordering::Relaxed)
                    >= self
                        .config
                        .max_waiting
                        .saturating_add(self.config.max_executing) as u64
            {
                self.event(class, "observation_skipped");
                return None;
            }
            tenant.live.fetch_add(1, Ordering::Relaxed);
            used[class.index()].add(held);
            self.metrics[class.index()].adjust(held, 1);
            self.metrics[class.index()].accepted.inc();
        }
        if let Some(d) = &digest {
            d.history.lock().register(sample);
        }
        let request = Arc::new(CopRequest {
            id,
            controller: Arc::clone(self),
            tenant,
            digest,
            sample,
            cap,
            admitted: now,
            settled: AtomicBool::new(false),
            reservation: Mutex::new((class, held)),
            crossed: AtomicBool::new(false),
            completed: AtomicBool::new(false),
            scan_bytes: AtomicU64::new(0),
            scan_keys: AtomicU64::new(0),
        });
        self.requests.insert(id, Arc::downgrade(&request));
        Some(request)
    }

    /// Limits simultaneous anonymous prefixes until the V1 identity is
    /// available.
    pub fn try_prefix(&self) -> Option<tokio::sync::OwnedSemaphorePermit> {
        self.prefixes
            .clone()
            .try_acquire_owned()
            .map_err(|_| self.event(Class::Probe, "prefix_full"))
            .ok()
    }

    pub(super) fn share_metric(&self) -> Histogram {
        HEAVY_SHARE.with_label_values(&[&self.pool])
    }

    /// Whether the controller should enforce class admission and CPU weights.
    pub fn enforcing(&self) -> bool {
        self.config.mode == CopFairnessMode::Enforce
    }

    pub(super) fn lookup(&self, id: u64) -> Option<Arc<CopRequest>> {
        self.requests.get(&id)?.upgrade()
    }
}

/// Limits imposed by the pool and the endpoint that owns the request.
#[derive(Clone, Copy)]
pub struct CopLimits {
    pub inflight: u64,
    pub waiting: u64,
    pub executing: u64,
    pub bytes: u64,
}

/// One physically admitted Cop fragment. Its real owner holds the last Arc.
pub struct CopRequest {
    id: u64,
    controller: Arc<CopFairness>,
    tenant: Arc<Tenant>,
    pub(super) digest: Option<Arc<Digest>>,
    sample: SampleId,
    cap: Usage,
    admitted: Instant,
    settled: AtomicBool,
    reservation: Mutex<(Class, Usage)>,
    crossed: AtomicBool,
    completed: AtomicBool,
    scan_bytes: AtomicU64,
    scan_keys: AtomicU64,
}

impl CopRequest {
    fn digest_slot(&self) -> u64 {
        self.digest.as_ref().map_or(0, |d| d.slot)
    }
    pub(super) fn forced_heavy(&self) -> bool {
        self.crossed.load(Ordering::Relaxed)
    }
    /// Process-local ID carried by a YATP task across polls.
    pub fn id(&self) -> u64 {
        self.id
    }
    pub(super) fn class(&self) -> Class {
        self.digest.as_ref().map_or(Class::Probe, |d| {
            if self.crossed.load(Ordering::Relaxed) {
                Class::Heavy
            } else {
                d.class()
            }
        })
    }
    fn update(&self, cost: Cost, complete: bool) {
        if let Some(d) = &self.digest {
            let mut history = d.history.lock();
            let old = d.class();
            let confirmed = history.confirmed;
            let hot = history.observe(
                d,
                self.sample,
                cost,
                complete,
                &self.controller.config,
                self.controller.epoch.elapsed().as_secs(),
            );
            let class = d.class();
            if old != class {
                self.controller.event(class, "digest_transition");
            }
            if !confirmed && history.confirmed {
                self.controller.event(class, "heavy_confirmed");
            }
            if hot {
                self.crossed.store(true, Ordering::Relaxed);
            }
        }
        if self.migrate() {
            self.tenant.dispatch();
        }
    }
    fn migrate(&self) -> bool {
        let class = self.class();
        let mut owned = self.reservation.lock();
        if class != owned.0 {
            let mut used = self.tenant.usage.lock();
            self.controller.metrics[owned.0.index()].adjust(owned.1, -1);
            self.controller.metrics[class.index()].adjust(owned.1, 1);
            self.controller.metrics[class.index()].migrated.inc();
            used[owned.0.index()].sub(owned.1);
            used[class.index()].add(owned.1);
            owned.0 = class;
            return true;
        }
        false
    }
    /// Charge actual thread CPU measured during this physical poll.
    pub fn observe_cpu(&self, elapsed: Duration) {
        let us = elapsed.as_micros().min(u128::from(u64::MAX)) as u64;
        self.controller.metrics[self.class().index()].cpu.inc_by(us);
        self.update(
            Cost {
                cpu_us: us,
                ..Cost::default()
            },
            false,
        );
    }
    /// Charge the scanner's physical deltas. Related Region attempts share a
    /// vote.
    pub fn observe_scan(&self, bytes: u64, keys: u64) {
        if bytes == 0 && keys == 0 {
            return;
        }
        self.scan_bytes.fetch_add(bytes, Ordering::Relaxed);
        self.scan_keys.fetch_add(keys, Ordering::Relaxed);
        self.update(
            Cost {
                bytes,
                keys,
                ..Cost::default()
            },
            false,
        );
    }
    /// Reconcile aggregate terminal statistics with deltas already charged by
    /// scanners.
    pub fn finish_scan(&self, bytes: u64, keys: u64) {
        self.observe_scan(
            bytes.saturating_sub(self.scan_bytes.load(Ordering::Relaxed)),
            keys.saturating_sub(self.scan_keys.load(Ordering::Relaxed)),
        );
    }
    /// A successful sample is eligible for promotion after its last poll.
    pub fn complete(&self) {
        self.completed.store(true, Ordering::Relaxed);
    }

    /// Check a StoreBatch envelope before it expands its Region futures. Each
    /// child still acquires its own reservation immediately before submission.
    pub fn can_expand(&self, children: usize) -> bool {
        let delta = Usage {
            waiting: children as u64,
            inflight: children as u64,
            ..Default::default()
        };
        let class = self.class();
        let fits = Tenant::fits(&self.tenant.usage.lock(), class, self.cap, delta);
        if !fits {
            self.controller.event(class, "batch_full");
        }
        fits
    }

    /// Finish sampling after the final measured poll. Response buffers can live
    /// longer and retain only their byte charge.
    pub fn end_execution(&self) {
        if self.settled.swap(true, Ordering::Relaxed) {
            return;
        }
        if self.completed.load(Ordering::Relaxed) {
            self.update(Cost::default(), true);
            self.controller.metrics[self.class().index()]
                .completed
                .inc();
        }
        if let Some(d) = &self.digest {
            d.history.lock().release(self.sample);
        }
        let mut held = self.reservation.lock();
        let delta = Usage {
            waiting: std::mem::take(&mut held.1.waiting),
            inflight: std::mem::take(&mut held.1.inflight),
            ..Usage::default()
        };
        self.tenant.usage.lock()[held.0.index()].sub(delta);
        self.controller.metrics[held.0.index()].adjust(delta, -1);
    }

    /// Release the waiting slot when the executor has accepted the request.
    pub fn leave_queue(&self) {
        let mut owned = self.reservation.lock();
        let waiting = std::mem::take(&mut owned.1.waiting);
        self.tenant.usage.lock()[owned.0.index()].waiting -= waiting;
        self.controller.metrics[owned.0.index()].held[0].sub(waiting as i64);
    }

    /// Create a byte reservation owned by the underlying buffer.
    pub fn memory(self: &Arc<Self>) -> CopMemory {
        CopMemory {
            request: self.clone(),
            bytes: 0,
        }
    }

    /// Reserve execution only after routing has selected this physical
    /// executor.
    pub fn start(self: &Arc<Self>) -> Option<CopExecution> {
        let slot = self.reserve_execution();
        if slot.is_none() {
            self.controller.event(self.class(), "execution_full");
        }
        slot
    }

    /// Wait without occupying a worker thread or a process-wide execution
    /// permit. The caller owns the deadline and cancellation future.
    pub async fn wait_to_start(self: &Arc<Self>) -> CopExecution {
        let (id, receiver) = {
            let mut queue = self.tenant.pending.lock();
            if queue.waiters.is_empty() {
                if let Some(slot) = self.reserve_execution() {
                    return slot;
                }
            }
            let (grant, receiver) = tokio::sync::oneshot::channel();
            let id = self.controller.next_id.fetch_add(1, Ordering::Relaxed);
            queue.waiters.push_back(Waiter {
                id,
                request: self.clone(),
                grant,
            });
            (id, receiver)
        };
        let _registration = WaitRegistration(&self.tenant, id);
        self.tenant.dispatch();
        receiver
            .await
            .expect("registered admission retains its sender")
    }

    fn reserve_execution(self: &Arc<Self>) -> Option<CopExecution> {
        self.migrate();
        let mut owned = self.reservation.lock();
        let mut used = self.tenant.usage.lock();
        let delta = Usage {
            executing: 1,
            ..Usage::default()
        };
        if self.controller.config.mode == CopFairnessMode::Enforce
            && !Tenant::fits(&used, owned.0, self.cap, delta)
        {
            return None;
        }
        used[owned.0.index()].add(delta);
        owned.1.add(delta);
        self.controller.metrics[owned.0.index()].adjust(delta, 1);
        self.controller.metrics[owned.0.index()]
            .wait
            .observe(self.admitted.elapsed().as_secs_f64());
        Some(CopExecution(Arc::clone(self)))
    }
    /// Bind scan checkpoints and fallback admission to this poll's request.
    pub fn enter<R>(request: Option<&Arc<Self>>, f: impl FnOnce() -> R) -> R {
        let Some(request) = request else {
            return f();
        };
        CURRENT.with(|slot| {
            let previous = slot.replace(Some(Arc::clone(request)));
            defer!({
                slot.replace(previous);
            });
            f()
        })
    }
    /// Access the request only while its future is being actively polled.
    pub fn current() -> Option<Arc<Self>> {
        CURRENT.with(|r| r.borrow().clone())
    }
}

thread_local! {
    static CURRENT: RefCell<Option<Arc<CopRequest>>> = const { RefCell::new(None) };
}

impl Drop for CopRequest {
    fn drop(&mut self) {
        self.end_execution();
        let (class, usage) = *self.reservation.get_mut();
        self.tenant.usage.lock()[class.index()].sub(usage);
        self.controller.metrics[class.index()].adjust(usage, -1);
        let window = self.controller.window();
        self.tenant.last_activity.touch(window);
        if let Some(d) = &self.digest {
            d.last_activity.touch(window);
        }
        self.tenant.live.fetch_sub(1, Ordering::Relaxed);
        self.controller.requests.remove(&self.id);
    }
}

/// A byte reservation follows its buffer, independently of request execution.
pub struct CopMemory {
    request: Arc<CopRequest>,
    bytes: u64,
}

impl std::fmt::Debug for CopMemory {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CopMemory")
            .field("bytes", &self.bytes)
            .finish()
    }
}

impl CopMemory {
    /// Failed growth leaves existing reservations intact.
    pub fn resize(&mut self, bytes: u64) -> bool {
        if self.bytes == bytes {
            return true;
        }
        self.request.migrate();
        let mut own = self.request.reservation.lock();
        let mut used = self.request.tenant.usage.lock();
        if bytes > self.bytes {
            let more = Usage {
                bytes: bytes - self.bytes,
                ..Usage::default()
            };
            if self.request.controller.enforcing()
                && !Tenant::fits(&used, own.0, self.request.cap, more)
            {
                self.request.controller.event(own.0, "memory_full");
                return false;
            }
            self.request.controller.metrics[own.0.index()].adjust(more, 1);
            used[own.0.index()].add(more);
            own.1.add(more);
        } else {
            let less = Usage {
                bytes: self.bytes - bytes,
                ..Usage::default()
            };
            self.request.controller.metrics[own.0.index()].adjust(less, -1);
            used[own.0.index()].sub(less);
            own.1.sub(less);
        }
        self.bytes = bytes;
        true
    }
}
impl Drop for CopMemory {
    fn drop(&mut self) {
        self.resize(0);
    }
}

/// Running-slot reservation, released on completion, cancellation or failure.
pub struct CopExecution(Arc<CopRequest>);

impl Drop for CopExecution {
    fn drop(&mut self) {
        let mut owned = self.0.reservation.lock();
        let delta = Usage {
            executing: 1,
            ..Usage::default()
        };
        self.0.tenant.usage.lock()[owned.0.index()].sub(delta);
        self.0.controller.metrics[owned.0.index()].adjust(delta, -1);
        owned.1.sub(delta);
        drop(owned);
        self.0.tenant.dispatch();
    }
}

#[cfg(test)]
mod tests {
    use futures::{FutureExt, poll};

    use super::*;

    pub(super) fn controller(name: &str) -> Arc<CopFairness> {
        Arc::new(CopFairness::new(
            CopFairnessConfig {
                mode: CopFairnessMode::Enforce,
                ..Default::default()
            },
            name,
        ))
    }
    fn limits() -> CopLimits {
        CopLimits {
            inflight: 1024,
            waiting: 128,
            executing: 16,
            bytes: 1024,
        }
    }
    fn request(c: &Arc<CopFairness>, digest: u8) -> Arc<CopRequest> {
        c.admit(1, Some([digest; 32]), None, 0, limits()).unwrap()
    }

    #[test]
    fn test_cop_fairness_votes_and_recovers_with_independent_samples() {
        let d = Digest::new(2);
        let mut h = History::default();
        let config = CopFairnessConfig::default();
        let mut run = |statement: u64, window: u64, keys: u64| {
            let id = SampleId::Statement(20, statement);
            h.register(id);
            h.observe(
                &d,
                id,
                Cost {
                    keys,
                    ..Default::default()
                },
                true,
                &config,
                window,
            );
            h.release(id);
            d.class()
        };
        assert_eq!(run(1, 0, 10_000), Class::Probe);
        assert_eq!(run(1, 1, 200), Class::Probe);
        assert_eq!(run(2, 1, 10_000), Class::Probe);
        assert_eq!(run(3, 1, 10_000), Class::Heavy);
        for n in 2..7 {
            assert_eq!(run(10 + n, n, 100), Class::Heavy);
        }
        assert_eq!(run(30, 30, 20), Class::Probe);
        assert_eq!(run(31, 30, 10), Class::Probe);
        assert_eq!(run(32, 30, 10), Class::Normal);
        assert_eq!(run(33, 30, 40_000), Class::Heavy);
    }

    #[test]
    fn test_cop_fairness_one_budget_for_ten_and_one_hundred_heavy_digests() {
        for digests in [10, 100] {
            let c = controller("group-envelope");
            for d in 0..digests {
                request(&c, d).observe_scan(16 * 1024 * 1024, 0);
            }
            for _ in 0..3 {
                request(&c, 210).complete();
            }
            let mut running = Vec::new();
            for i in 0..10 {
                let r = request(&c, i % digests);
                assert_eq!(r.class(), Class::Heavy);
                let slot = r.start().unwrap();
                r.leave_queue();
                running.push(slot);
            }
            assert!(request(&c, digests - 1).start().is_none());
            let mut waiting = Vec::new();
            for i in 0..80 {
                waiting.push(request(&c, i % digests));
            }
            assert!(c.admit(1, Some([1; 32]), None, 0, limits()).is_none());
            let mut heavy_bytes = waiting[0].memory();
            assert!(heavy_bytes.resize(512));
            assert!(!heavy_bytes.resize(513));
            let normal = request(&c, 210);
            assert_eq!(normal.class(), Class::Normal);
            let mut normal_bytes = normal.memory();
            assert!(normal_bytes.resize(384));
            let mut normal_slots = Vec::new();
            for _ in 0..4 {
                normal_slots.push(request(&c, 210).start().unwrap());
            }
            let probe = c.admit(1, None, None, 0, limits()).unwrap();
            let mut probe_bytes = probe.memory();
            assert!(probe_bytes.resize(128));
            let probe_slots = [probe.start().unwrap(), probe.start().unwrap()];
            assert!(!probe_bytes.resize(129));
            drop((
                normal_slots,
                probe_slots,
                waiting,
                running,
                normal_bytes,
                heavy_bytes,
                probe_bytes,
                normal,
                probe,
            ));
            assert!(c.requests.is_empty());
            assert!(c.tenants.lock()[&1].usage.lock().iter().all(|u| u.executing
                + u.waiting
                + u.bytes
                + u.inflight
                == 0));
        }
    }

    #[test]
    fn test_cop_fairness_idle_ttl_starts_after_last_live_owner() {
        let mut pool = CopFairness::new(
            CopFairnessConfig {
                mode: CopFairnessMode::Enforce,
                ..Default::default()
            },
            "idle-ttl",
        );
        pool.epoch -= 2 * HISTORY_TTL;
        let c = Arc::new(pool);
        let r = request(&c, 1);
        r.observe_scan(0, 40_000);
        r.digest
            .as_ref()
            .unwrap()
            .last_activity
            .0
            .store(1, Ordering::Relaxed);
        assert_eq!(request(&c, 1).class(), Class::Heavy);
        r.digest
            .as_ref()
            .unwrap()
            .last_activity
            .0
            .store(1, Ordering::Relaxed);
        drop(r);
        assert_eq!(request(&c, 1).class(), Class::Heavy);
        c.tenants.lock()[&1].digests.lock()[&[1; 32]]
            .last_activity
            .0
            .store(1, Ordering::Relaxed);
        assert_eq!(request(&c, 1).class(), Class::Probe);
    }

    #[test]
    fn test_cop_fairness_normal_borrow_preserves_probe_reservation() {
        let cap = Usage {
            executing: 16,
            ..Default::default()
        };
        let slot = Usage {
            executing: 1,
            ..Default::default()
        };
        let used = [
            Usage {
                executing: 10,
                ..Default::default()
            },
            slot,
            Usage {
                executing: 4,
                ..Default::default()
            },
        ];
        assert!(!Tenant::fits(&used, Class::Normal, cap, slot));
        assert!(Tenant::fits(&used, Class::Probe, cap, slot));
    }

    #[test]
    fn test_cop_fairness_unknown_overflow_and_execution_deduplication() {
        let c = Arc::new(CopFairness::new(
            CopFairnessConfig {
                max_digests_per_keyspace: 1,
                max_keyspaces: 1,
                mode: CopFairnessMode::Enforce,
                ..Default::default()
            },
            "overflow",
        ));
        let a = c
            .admit(1, Some([1; 32]), Some((7, 42)), 0, limits())
            .unwrap();
        let b = c
            .admit(1, Some([1; 32]), Some((7, 42)), 0, limits())
            .unwrap();
        a.observe_scan(0, 5000);
        b.observe_scan(0, 5000);
        assert!(b.forced_heavy());
        b.finish_scan(0, 5000);
        assert_eq!(b.digest.as_ref().unwrap().history.lock().recent.len(), 1);
        for (key, digest) in [(1, Some([2; 32])), (2, Some([2; 32])), (3, None)] {
            let r = c.admit(key, digest, None, 0, limits()).unwrap();
            r.observe_cpu(Duration::from_secs(2));
            assert_eq!(r.class(), Class::Probe);
            assert!(r.digest.is_none());
        }
        assert_eq!(c.tenants.lock().len(), 1);
        assert_eq!(a.tenant.digests.lock().len(), 1);
    }

    #[tokio::test]
    async fn test_cop_fairness_waiter_rotation_and_cancellation() {
        let c = controller("waiter-rotation");
        let a = request(&c, 1);
        let b = request(&c, 2);
        let tickets = [a.start().unwrap(), b.start().unwrap()];
        let mut first = Box::pin(a.wait_to_start());
        let mut second = Box::pin(a.wait_to_start());
        let mut third = Box::pin(b.wait_to_start());
        assert!(poll!(&mut first).is_pending());
        assert!(poll!(&mut second).is_pending());
        assert!(poll!(&mut third).is_pending());
        drop(tickets);
        let first = first.now_or_never().unwrap();
        assert!(poll!(&mut second).is_pending());
        let third = third.now_or_never().unwrap();
        drop(second);
        assert!(a.tenant.pending.lock().waiters.is_empty());
        drop((first, third));
        assert_eq!(a.tenant.usage.lock()[Class::Probe.index()].executing, 0);
    }
}
