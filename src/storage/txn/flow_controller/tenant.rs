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

//! Tenant-aware Store flow control and request-owned accounting.
//!
//! The legacy limiter remains the pressure-curve authority. A mode change
//! drains the previous ledger before accepting charges on the next one.

use std::{
    collections::HashMap,
    sync::{
        Arc, OnceLock,
        atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
    },
    time::{Duration, Instant},
};

use futures::{compat::Future01CompatExt, future::select};
use kvengine::limiter::StoreLimiter;
use lazy_static::lazy_static;
use parking_lot::{Mutex, MutexGuard};
use prometheus::{
    GaugeVec, Histogram, HistogramVec, IntCounter, IntCounterVec, exponential_buckets,
    register_gauge_vec, register_histogram_vec, register_int_counter_vec,
};
use strum::{AsRefStr, EnumCount, EnumIter, IntoEnumIterator};
use tikv_util::{
    deadline::{Deadline, timeout_at},
    time::Instant as TiInstant,
    timer::GLOBAL_TIMER_HANDLE,
};
use tokio::sync::{Notify, oneshot};

use super::{
    WriteOutcome,
    tenant_policy::{
        EXIT_STATES, Grant, MAX_KEYSPACES, Policy, Pressure, QueueFull, Snapshot,
        pending_bytes_fit, pending_requests_fit,
    },
};

lazy_static! {
    static ref STATE: GaugeVec = register_gauge_vec!(
        "tikv_tenant_store_limiter_state",
        "Tenant Store limiter state in native units",
        &["field"]
    )
    .unwrap();
    static ref BYTES: IntCounterVec = register_int_counter_vec!(
        "tikv_tenant_store_limiter_bytes_total",
        "Prepared write bytes; grants are not completion throughput",
        &["event", "keyspace"]
    )
    .unwrap();
    static ref WAIT: HistogramVec = register_histogram_vec!(
        "tikv_tenant_store_limiter_wait_seconds",
        "Store flow-control wait, excluding Region limiter wait",
        &["path", "keyspace"],
        exponential_buckets(0.000_001, 2.0, 25).unwrap()
    )
    .unwrap();
    static ref ACQUIRE_DURATION: HistogramVec = register_histogram_vec!(
        "tikv_tenant_store_limiter_acquire_seconds",
        "Store permission acquisition including Region eligibility and mode handoff, for all outcomes",
        &["outcome", "keyspace"],
        exponential_buckets(0.000_001, 2.0, 27).unwrap()
    )
    .unwrap();
    static ref EVENTS: IntCounterVec = register_int_counter_vec!(
        "tikv_tenant_store_limiter_events_total",
        "Control transitions and accounting outcomes",
        &["event"]
    )
    .unwrap();
    static ref TENANTS: GaugeVec = register_gauge_vec!(
        "tikv_tenant_store_limiter_keyspace_state",
        "Automatically tracked tenant byte statistics; classification uses all tenants",
        &["keyspace", "field"]
    )
    .unwrap();
    static ref EXIT_STATE: GaugeVec = register_gauge_vec!(
        "tikv_tenant_store_limiter_exit_state",
        "Current exit state for an automatically tracked tenant; absent policy tenants have all states zero",
        &["keyspace", "state"]
    )
    .unwrap();
    static ref REASON: GaugeVec = register_gauge_vec!(
        "tikv_tenant_store_limiter_pressure",
        "Current control reason (write-bytes attribution proxy)",
        &["reason"]
    )
    .unwrap();
}

// Bound live Prometheus series independently of the policy's tenant ledger.
// Requests pin their entry across Region waits, mode handoffs and engine IO.
const MAX_METRIC_TENANTS: usize = 128;
const METRIC_IDLE_TTL: Duration = Duration::from_secs(300);
const METRIC_SWEEP_INTERVAL: Duration = Duration::from_secs(30);

#[derive(Clone, Copy, AsRefStr, EnumCount, EnumIter)]
#[strum(serialize_all = "snake_case")]
enum ByteEvent {
    Offered,
    Granted,
    Completed,
    Refunded,
    Retained,
    LegacyReserved,
    LegacyRefunded,
    Undetermined,
    Unknown,
}

#[derive(Clone, Copy, AsRefStr, EnumCount, EnumIter)]
#[strum(serialize_all = "snake_case")]
enum WaitPath {
    Legacy,
    Limited,
    Bypass,
}

impl WaitPath {
    fn managed(limited: bool) -> Self {
        if limited { Self::Limited } else { Self::Bypass }
    }
}

#[derive(Clone, Copy, AsRefStr, EnumCount, EnumIter)]
#[strum(serialize_all = "snake_case")]
enum AcquireOutcome {
    Granted,
    Deadline,
    Full,
    Cancelled,
}

/// Each request pins its original cohort with an Arc, including while queued.
/// Lazy children keep unused paths and outcomes out of Prometheus.
struct TenantMetrics {
    label: String,
    bytes: [OnceLock<IntCounter>; ByteEvent::COUNT],
    waits: [OnceLock<Histogram>; WaitPath::COUNT],
    acquisitions: [OnceLock<Histogram>; AcquireOutcome::COUNT],
    created: Instant,
    last_release_ns: AtomicU64,
    unresolved: AtomicBool,
}

impl TenantMetrics {
    fn new(label: String, now: Instant) -> Self {
        Self {
            label,
            bytes: Default::default(),
            waits: Default::default(),
            acquisitions: Default::default(),
            created: now,
            last_release_ns: AtomicU64::new(0),
            unresolved: AtomicBool::new(false),
        }
    }

    fn record(&self, event: ByteEvent, bytes: usize) {
        self.bytes[event as usize]
            .get_or_init(|| BYTES.with_label_values(&[event.as_ref(), &self.label]))
            .inc_by(bytes as u64);
    }

    fn record_wait(&self, path: WaitPath, duration: Duration) {
        self.waits[path as usize]
            .get_or_init(|| WAIT.with_label_values(&[path.as_ref(), &self.label]))
            .observe(duration.as_secs_f64());
    }

    fn record_acquire(&self, outcome: AcquireOutcome, duration: Duration) {
        self.acquisitions[outcome as usize]
            .get_or_init(|| ACQUIRE_DURATION.with_label_values(&[outcome.as_ref(), &self.label]))
            .observe(duration.as_secs_f64());
    }

    fn released_at(&self, now: Instant) {
        // Concurrent completions can sample the clock in a different order.
        let nanos = now.saturating_duration_since(self.created).as_nanos() as u64;
        self.last_release_ns.fetch_max(nanos, Ordering::Relaxed);
    }
}

lazy_static! {
    static ref OTHER_METRICS: Arc<TenantMetrics> =
        Arc::new(TenantMetrics::new("other".to_owned(), Instant::now()));
}

struct MetricRegistry {
    tenants: HashMap<u32, Arc<TenantMetrics>>,
    last_sweep: Instant,
}

impl MetricRegistry {
    fn new(now: Instant) -> Self {
        Self {
            tenants: HashMap::new(),
            last_sweep: now,
        }
    }

    fn acquire(&mut self, keyspace: u32, now: Instant) -> Arc<TenantMetrics> {
        self.sweep(now);
        if let Some(metrics) = self.tenants.get(&keyspace) {
            return metrics.clone();
        }
        if self.tenants.len() >= MAX_METRIC_TENANTS {
            return OTHER_METRICS.clone();
        }
        let metrics = Arc::new(TenantMetrics::new(keyspace.to_string(), now));
        self.tenants.insert(keyspace, metrics.clone());
        metrics
    }

    fn sweep(&mut self, now: Instant) {
        if now.saturating_duration_since(self.last_sweep) < METRIC_SWEEP_INTERVAL {
            return;
        }
        self.last_sweep = now;
        self.tenants.retain(|_, tenant| {
            // Exclusive access ensures that queued grants, receipts and cancelled
            // acquisitions have finished updating their cached children.
            let Some(tenant) = Arc::get_mut(tenant) else {
                return true;
            };
            let last_release =
                tenant.created + Duration::from_nanos(*tenant.last_release_ns.get_mut());
            if *tenant.unresolved.get_mut()
                || now.saturating_duration_since(last_release) < METRIC_IDLE_TTL
            {
                return true;
            }
            let label = tenant.label.as_str();
            for event in ByteEvent::iter() {
                let _ = BYTES.remove_label_values(&[event.as_ref(), label]);
            }
            for path in WaitPath::iter() {
                let _ = WAIT.remove_label_values(&[path.as_ref(), label]);
            }
            for outcome in AcquireOutcome::iter() {
                let _ = ACQUIRE_DURATION.remove_label_values(&[outcome.as_ref(), label]);
            }
            for field in [
                "limited",
                "pending_bytes",
                "pending_requests",
                "oldest_pending_age_seconds",
                "inflight_bytes",
                "inflight_requests",
                "offered_rate_bytes",
                "granted_rate_bytes",
                "residency_seconds",
                "last_wait_age_seconds",
            ] {
                let _ = TENANTS.remove_label_values(&[label, field]);
            }
            for state in EXIT_STATES {
                let _ = EXIT_STATE.remove_label_values(&[label, state]);
            }
            false
        });
    }
}

/// Waiting stops at the original request deadline or a bounded-queue limit.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TenantWaitError {
    Deadline,
    Full,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Mode {
    Legacy,
    Observe,
    Enforce,
}

impl Mode {
    fn parse(value: &str) -> Result<Self, String> {
        match value {
            "legacy" => Ok(Self::Legacy),
            "observe" => Ok(Self::Observe),
            "enforce" => Ok(Self::Enforce),
            _ => Err("tenant-aware-mode must be legacy, observe, or enforce".to_owned()),
        }
    }
}

struct Waiting {
    metrics: Arc<TenantMetrics>,
    notify: Option<oneshot::Sender<()>>,
    grant: Option<Grant>,
}

struct State {
    policy: Policy,
    desired: Mode,
    managed: bool,
    awaiting_pressure: bool,
    waiting: HashMap<u64, Waiting>,
    transition_bytes: usize,
    transition_count: usize,
    transition_by_tenant: HashMap<u32, usize>,
    last_metrics: Instant,
    last_reason: &'static str,
    next_keyspace_capacity_warning: Instant,
    metadata_capacity_rejected: IntCounter,
}

impl State {
    /// Waiters on both sides of a mode change retain prepared writes.
    fn fits_with_handoff(&self, keyspace: u32, bytes: usize, is_cleanup: bool) -> bool {
        self.policy.fits_with_handoff(
            keyspace,
            bytes,
            is_cleanup,
            self.transition_count,
            self.transition_bytes,
            self.transition_by_tenant
                .get(&keyspace)
                .copied()
                .unwrap_or(0),
        )
    }

    /// Count the final admission rejection once. Reserve the next warning under
    /// the Store lock, then release the lock before logging.
    fn queue_full_error(
        mut state: MutexGuard<'_, Self>,
        cause: QueueFull,
        keyspace: u32,
        now: Instant,
    ) -> TenantWaitError {
        if cause == QueueFull::Keyspaces {
            state.metadata_capacity_rejected.inc();
            if now >= state.next_keyspace_capacity_warning {
                state.next_keyspace_capacity_warning = now + Duration::from_secs(60);
                drop(state);
                warn!("tenant Store admission rejected a write because all keyspace slots are in use";
                    "keyspace_limit" => MAX_KEYSPACES,
                    "rejected_keyspace" => keyspace);
            }
        }
        TenantWaitError::Full
    }

    fn target_managed(&self) -> bool {
        self.desired == Mode::Enforce && !self.awaiting_pressure
    }
}

/// One controller per scheduler/Store; asynchronous waits release its state
/// mutex.
pub struct TenantStoreLimiter {
    store: Arc<StoreLimiter>,
    state: Mutex<State>,
    // High bits select routing. The low bits count outstanding
    // Legacy owners from both routes, including submitted writes without a
    // terminal event. Closing the gate and registering have one atomic order.
    legacy_gate: AtomicUsize,
    changed: Notify,
    work: Notify,
    max_pending_bytes: usize,
    // Lock order is state -> metrics; metric operations never lock state.
    metrics: Mutex<MetricRegistry>,
    // A fixed mapping preserves source sample identity and intervals across
    // the engine and policy clocks. It is not used for request deadlines.
    pressure_clock_origin: (TiInstant, Instant),
}

// Nonzero flags disable fast registration. Only an Enforce handoff needs
// notification when the last Legacy receipt retires.
const LEGACY_SLOW: usize = 1 << (usize::BITS - 2);
const LEGACY_HANDOFF: usize = LEGACY_SLOW << 1;
const LEGACY_COUNT_MASK: usize = LEGACY_SLOW - 1;

impl TenantStoreLimiter {
    fn legacy_active(&self) -> usize {
        self.legacy_gate.load(Ordering::Acquire) & LEGACY_COUNT_MASK
    }

    // Only the holder of the state lock changes the gate. Preserve owners
    // across mode reversals and reopen only after Managed has drained.
    fn set_legacy_gate(&self, state: &State) {
        let flags = match (state.desired, state.managed) {
            (Mode::Legacy, false) => 0,
            (Mode::Enforce, false) => LEGACY_HANDOFF,
            _ => LEGACY_SLOW,
        };
        let _ = self
            .legacy_gate
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |gate| {
                Some(flags | (gate & LEGACY_COUNT_MASK))
            });
    }

    /// Creates bounded bookkeeping while leaving the default legacy path
    /// intact.
    pub fn new(
        store: Arc<StoreLimiter>,
        mode: &str,
        burst: Duration,
        max_pending_bytes: usize,
    ) -> Arc<Self> {
        let now = Instant::now();
        let pressure_clock_origin = (TiInstant::now(), now);
        let max_pending_bytes = if max_pending_bytes == 0 {
            1 << 30
        } else {
            max_pending_bytes
        };
        let mode = Mode::parse(mode).expect("validated tenant-aware mode");
        let policy = Policy::new(burst, max_pending_bytes, now);
        Self::publish_burst_window(&policy);
        STATE
            .with_label_values(&["keyspace_capacity"])
            .set(MAX_KEYSPACES as f64);
        Arc::new(Self {
            store,
            legacy_gate: AtomicUsize::new(if mode == Mode::Legacy { 0 } else { LEGACY_SLOW }),
            state: Mutex::new(State {
                policy,
                desired: mode,
                managed: mode == Mode::Enforce,
                awaiting_pressure: false,
                waiting: HashMap::new(),
                transition_bytes: 0,
                transition_count: 0,
                transition_by_tenant: HashMap::new(),
                last_metrics: now,
                last_reason: "normal",
                next_keyspace_capacity_warning: now,
                metadata_capacity_rejected: EVENTS
                    .with_label_values(&["metadata_capacity_rejected"]),
            }),
            changed: Notify::new(),
            work: Notify::new(),
            max_pending_bytes,
            metrics: Mutex::new(MetricRegistry::new(now)),
            pressure_clock_origin,
        })
    }

    /// Publishes intent. New requests wait during ledger handoff; old receipts
    /// retain their original accounting owner through completion/cancellation.
    pub fn set_mode(&self, mode: &str) -> Result<(), String> {
        self.update_config(Some(mode), None)
    }

    /// Prevalidates and applies mode and burst intent under one state lock.
    /// It never grants work or resets byte ownership.
    pub fn update_config(&self, mode: Option<&str>, burst: Option<Duration>) -> Result<(), String> {
        let mode = mode.map(Mode::parse).transpose()?;
        if burst.is_some_and(|v| !(Duration::from_millis(1)..=Duration::from_secs(1)).contains(&v))
        {
            return Err("tenant-aware-burst-window must be between 1ms and 1s".to_owned());
        }
        let (mode_changed, burst_changed) = {
            let mut state = self.state.lock();
            let managed = state.managed;
            let now = Instant::now();
            let burst_changed = burst.is_some_and(|burst| {
                state
                    .policy
                    .update_burst_window(burst, now, self.pressure(), managed)
            });
            if burst_changed {
                Self::publish_burst_window(&state.policy);
            }
            let mode_changed = mode.is_some_and(|mode| state.desired != mode);
            if let Some(mode) = mode {
                if mode_changed {
                    state.awaiting_pressure = !state.managed && mode != Mode::Legacy;
                }
                state.desired = mode;
                self.set_legacy_gate(&state);
                STATE
                    .with_label_values(&["transition"])
                    .set(f64::from(state.managed != (mode == Mode::Enforce)));
            }
            (mode_changed, burst_changed)
        };
        if mode.is_some() {
            EVENTS.with_label_values(&["mode_requested"]).inc();
        }
        if burst_changed {
            EVENTS.with_label_values(&["burst_window_updated"]).inc();
        }
        if mode_changed || burst_changed {
            self.work.notify_one();
        }
        if mode_changed {
            self.changed.notify_waiters();
        }
        Ok(())
    }

    /// Effective Policy window, including updates made while Legacy is idle.
    #[cfg(test)]
    pub fn burst_window(&self) -> Duration {
        self.state.lock().policy.burst_window()
    }

    fn publish_burst_window(policy: &Policy) {
        STATE
            .with_label_values(&["burst_window_seconds"])
            .set(policy.burst_window().as_secs_f64());
        STATE
            .with_label_values(&["bucket_capacity_bytes"])
            .set(policy.capacity());
    }

    /// Requested policy; the transition gauge reports an unfinished handoff.
    pub fn mode(&self) -> &'static str {
        match self.state.lock().desired {
            Mode::Legacy => "legacy",
            Mode::Observe => "observe",
            Mode::Enforce => "enforce",
        }
    }

    /// Legacy-only Stores need no additional memtable scan.
    pub fn needs_pressure_refresh(&self) -> bool {
        let state = self.state.lock();
        state.desired != Mode::Legacy || state.managed
    }

    /// Whether this Store can admit writes through the managed or handoff
    /// queue.
    pub fn uses_pending_queue(&self) -> bool {
        if self.legacy_gate.load(Ordering::Acquire) < LEGACY_SLOW {
            return false;
        }
        let state = self.state.lock();
        state.managed || state.target_managed()
    }

    /// Returns the number of requests queued for managed admission.
    #[cfg(test)]
    pub fn pending_requests(&self) -> usize {
        self.state.lock().policy.snapshot().pending_requests
    }

    fn pressure(&self) -> Pressure {
        match self.store.pressure_snapshot() {
            Some(p) => {
                let (source_origin, policy_origin) = self.pressure_clock_origin;
                let observed_at = if p.observed_at >= source_origin {
                    policy_origin.checked_add(p.observed_at.duration_since(source_origin))
                } else {
                    policy_origin.checked_sub(source_origin.duration_since(p.observed_at))
                };
                Pressure {
                    usage: p.usage,
                    soft: p.soft_limit,
                    hard: p.hard_limit,
                    min_rate: p.min_speed_limit as f64,
                    rate: p.speed_limit,
                    observed_at: observed_at.unwrap_or(policy_origin),
                    // An unrepresentable timestamp cannot establish freshness.
                    age: observed_at.map_or(Duration::MAX, |_| p.observed_at.saturating_elapsed()),
                    process_pressure: p.process_memory_pressure,
                }
            }
            None => Pressure {
                usage: 0,
                soft: 1,
                hard: self.store.resource_max_limit(),
                min_rate: super::CLOUD_MIN_THROTTLE_SPEED as f64,
                rate: f64::INFINITY,
                observed_at: Instant::now(),
                age: Duration::MAX,
                process_pressure: false,
            },
        }
    }

    fn drive(&self, state: &mut State, now: Instant) {
        // The default policy keeps only request ownership for online handoff;
        // it does not classify tenants or scan pressure on the request path.
        let preparing_enforce = !state.managed && state.desired == Mode::Enforce;
        let needs_fresh_pressure = state.awaiting_pressure || preparing_enforce;
        let pressure = (state.managed || state.desired != Mode::Legacy)
            .then(|| self.pressure())
            .filter(|pressure| !needs_fresh_pressure || pressure.is_fresh());
        let Some(pressure) = pressure else {
            // The sample can expire while the old Legacy ledger is draining.
            // Reopen its admission until a fresh sample can restart handoff.
            if preparing_enforce && !state.awaiting_pressure {
                state.awaiting_pressure = true;
                self.changed.notify_waiters();
            }
            return;
        };
        // A stale Legacy sample must not trigger an emergency hold just
        // because an online update is waiting on the asynchronous sampler.
        state.awaiting_pressure = false;
        let grants = state.policy.tick(now, pressure, state.managed);
        for grant in grants {
            // This is the service decision, before the request's next poll.
            // Completion and scheduler wake latency must not shift grant rates.
            if let Some(waiting) = state.waiting.get_mut(&grant.id) {
                waiting.metrics.record(ByteEvent::Granted, grant.bytes);
                waiting.grant = Some(grant);
                if let Some(sender) = waiting.notify.take() {
                    let _ = sender.send(());
                }
            } else {
                OTHER_METRICS.record(ByteEvent::Granted, grant.bytes);
                OTHER_METRICS.record(ByteEvent::Refunded, grant.bytes);
                state.policy.refund(grant, now);
            }
        }
        let target = state.target_managed();
        if target != state.managed
            && self.legacy_active() == 0
            && state.policy.drained()
            && (state.managed || self.store.pending_delay().is_zero())
        {
            state.managed = target;
            self.set_legacy_gate(state);
            STATE.with_label_values(&["managed"]).set(f64::from(target));
            STATE.with_label_values(&["transition"]).set(0.0);
            EVENTS.with_label_values(&["mode_applied"]).inc();
            self.changed.notify_waiters();
        }
        if now.duration_since(state.last_metrics) >= Duration::from_millis(100) {
            state.last_metrics = now;
            let snapshot = state.policy.snapshot();
            if state.last_reason != snapshot.reason {
                EVENTS.with_label_values(&[snapshot.reason]).inc();
                REASON.with_label_values(&[state.last_reason]).set(0.0);
                state.last_reason = snapshot.reason;
            }
            REASON.with_label_values(&[snapshot.reason]).set(1.0);
            // Rates and queue measurements are published by the policy snapshot.
            STATE
                .with_label_values(&["managed"])
                .set(f64::from(state.managed));
            STATE
                .with_label_values(&["transition"])
                .set(f64::from(target != state.managed));
            STATE
                .with_label_values(&["legacy_active"])
                .set(self.legacy_active() as f64);
            STATE
                .with_label_values(&["transition_bytes"])
                .set(state.transition_bytes as f64);
            STATE
                .with_label_values(&["memtable_bytes"])
                .set(pressure.usage as f64);
            STATE
                .with_label_values(&["signal_age_seconds"])
                .set(pressure.age.as_secs_f64());
            STATE
                .with_label_values(&["soft_bytes"])
                .set(pressure.soft as f64);
            STATE
                .with_label_values(&["hard_bytes"])
                .set(pressure.hard as f64);
            STATE.with_label_values(&["write_bytes_proxy"]).set(1.0);
            Self::publish_burst_window(&state.policy);
            self.publish_policy(snapshot);
            let mut metrics = self.metrics.lock();
            metrics.sweep(now);
            for (keyspace, metric_tenant) in &metrics.tenants {
                let label = metric_tenant.label.as_str();
                let tenant = state.policy.tenant_snapshot(*keyspace, now);
                for (field, value) in [
                    (
                        "limited",
                        tenant.as_ref().map_or(0.0, |t| f64::from(t.limited)),
                    ),
                    (
                        "pending_bytes",
                        tenant.as_ref().map_or(0.0, |t| t.pending_bytes as f64),
                    ),
                    (
                        "pending_requests",
                        tenant.as_ref().map_or(0.0, |t| t.pending_requests as f64),
                    ),
                    (
                        "oldest_pending_age_seconds",
                        tenant
                            .as_ref()
                            .map_or(0.0, |t| t.oldest_pending_age_seconds),
                    ),
                    (
                        "inflight_bytes",
                        tenant.as_ref().map_or(0.0, |t| t.inflight_bytes as f64),
                    ),
                    (
                        "inflight_requests",
                        tenant.as_ref().map_or(0.0, |t| t.inflight_requests as f64),
                    ),
                    (
                        "offered_rate_bytes",
                        tenant.as_ref().map_or(0.0, |t| t.offered_rate),
                    ),
                    (
                        "granted_rate_bytes",
                        tenant.as_ref().map_or(0.0, |t| t.granted_rate),
                    ),
                    (
                        "residency_seconds",
                        tenant.as_ref().map_or(0.0, |t| t.residency_seconds),
                    ),
                    (
                        "last_wait_age_seconds",
                        tenant.as_ref().map_or(0.0, |t| t.last_wait_age_seconds),
                    ),
                ] {
                    TENANTS.with_label_values(&[label, field]).set(value);
                }
                // Refresh every bounded label, including absent tenants, so
                // transitions and metadata reclamation cannot leave stale ones.
                for exit_state in EXIT_STATES {
                    EXIT_STATE
                        .with_label_values(&[label, exit_state])
                        .set(f64::from(
                            tenant.as_ref().is_some_and(|t| t.exit_state == *exit_state),
                        ));
                }
            }
        }
    }

    /// Re-evaluates pressure and wakes only requests selected by the byte
    /// queue.
    pub fn tick(&self) {
        // Legacy returns early from drive, but its idle metric labels must
        // still be reclaimed. Read each clock under its owning lock.
        self.metrics.lock().sweep(Instant::now());
        let mut state = self.state.lock();
        self.drive(&mut state, Instant::now());
    }

    fn publish_policy(&self, snapshot: Snapshot) {
        for (field, value) in [
            ("total_rate_bytes", snapshot.total_rate),
            ("bypass_rate_bytes", snapshot.bypass_rate),
            ("limited_rate_bytes", snapshot.limited_rate),
            ("balance_bytes", snapshot.balance),
            ("pending_bytes", snapshot.pending_bytes as f64),
            ("pending_requests", snapshot.pending_requests as f64),
            ("inflight_bytes", snapshot.inflight_bytes as f64),
            ("inflight_requests", snapshot.inflight_requests as f64),
            ("tracked_keyspaces", snapshot.keyspaces as f64),
            ("limited_keyspaces", snapshot.limited_keyspaces as f64),
            ("joins", snapshot.joins as f64),
            ("exits", snapshot.exits as f64),
            ("trial_failures", snapshot.trial_failures as f64),
            ("source_rate_bytes", snapshot.source_rate),
            ("growth_rate_bytes_per_second", snapshot.growth_rate),
            ("growth_rate_limit_bytes", snapshot.growth_rate_limit),
            ("growth_cuts", snapshot.growth_cuts as f64),
            ("global_fallback", f64::from(snapshot.global_fallback)),
            ("emergency_active", f64::from(snapshot.emergency_active)),
            ("fallback_hold_seconds", snapshot.fallback_hold_seconds),
            ("exit_trials", snapshot.exit_trials as f64),
        ] {
            STATE.with_label_values(&[field]).set(value);
        }
    }

    /// Token service runs independently of the slower classification window.
    pub async fn wait_for_tick(&self) {
        let interval = {
            let state = self.state.lock();
            if !state.managed && state.desired == Mode::Legacy {
                Duration::from_millis(100)
            } else {
                state.policy.next_wakeup(Instant::now())
            }
        };
        let work = self.work.notified();
        let timer = GLOBAL_TIMER_HANDLE
            .delay(Instant::now() + interval)
            .compat();
        futures::pin_mut!(work, timer);
        let _ = select(work, timer).await;
    }

    #[cfg(test)]
    pub async fn acquire(
        self: &Arc<Self>,
        keyspace: u32,
        bytes: usize,
        region_ready: Instant,
        deadline: TiInstant,
    ) -> Result<StorePermit, TenantWaitError> {
        self.acquire_with_cleanup(|| keyspace, bytes, region_ready, deadline, false)
            .await
    }

    #[cfg(test)]
    /// Acquires one Store charge. Cleanup can use reserved queue capacity.
    /// Legacy waits overlap, while managed requests wait for Region eligibility
    /// before acquiring Store tokens.
    pub(super) async fn acquire_with_cleanup(
        self: &Arc<Self>,
        keyspace: impl FnOnce() -> u32,
        bytes: usize,
        region_ready: Instant,
        deadline: TiInstant,
        is_cleanup: bool,
    ) -> Result<StorePermit, TenantWaitError> {
        let legacy = self.try_register_fast_legacy();
        let keyspace = if legacy.is_some() { 0 } else { keyspace() };
        self.acquire_registered(legacy, keyspace, bytes, region_ready, deadline, is_cleanup)
            .await
    }

    /// Pins stable Legacy across sizing and Region charging. Dropping the
    /// uncharged receipt also releases the registration.
    pub(super) fn try_register_fast_legacy(self: &Arc<Self>) -> Option<StorePermit> {
        self.legacy_gate
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |gate| {
                (gate < LEGACY_COUNT_MASK).then(|| gate + 1)
            })
            .ok()?;
        Some(StorePermit {
            controller: self.clone(),
            bytes: 0,
            owner: Some(Owner::FastLegacy),
            submitted: false,
            waited: false,
            metrics: None,
        })
    }

    pub(super) async fn acquire_registered(
        self: &Arc<Self>,
        legacy: Option<StorePermit>,
        keyspace: u32,
        bytes: usize,
        region_ready: Instant,
        deadline: TiInstant,
        is_cleanup: bool,
    ) -> Result<StorePermit, TenantWaitError> {
        if let Some(mut permit) = legacy {
            let delay = self.store.consume(0, bytes);
            permit.bytes = bytes;
            permit.waited = !delay.is_zero();
            let ready = (Instant::now() + delay).max(region_ready);
            check_legacy_ready_time(ready, deadline)?;
            wait_until(ready, deadline).await?;
            return Ok(permit);
        }
        let metrics = self.metrics.lock().acquire(keyspace, Instant::now());
        let mut observation = AcquireObservation {
            metrics: &metrics,
            started: Instant::now(),
            outcome: AcquireOutcome::Cancelled,
        };
        let result = self
            .acquire_inner(
                keyspace,
                bytes,
                region_ready,
                deadline,
                is_cleanup,
                &metrics,
            )
            .await;
        observation.outcome = match &result {
            Ok(_) => AcquireOutcome::Granted,
            Err(TenantWaitError::Deadline) => AcquireOutcome::Deadline,
            Err(TenantWaitError::Full) => AcquireOutcome::Full,
        };
        result
    }

    async fn acquire_inner(
        self: &Arc<Self>,
        keyspace: u32,
        bytes: usize,
        region_ready: Instant,
        deadline: TiInstant,
        is_cleanup: bool,
        metrics: &Arc<TenantMetrics>,
    ) -> Result<StorePermit, TenantWaitError> {
        let mut transition = None;
        let mut waited_transition = false;
        loop {
            let changed = self.changed.notified();
            futures::pin_mut!(changed);
            changed.as_mut().enable();
            let decision = {
                let mut state = self.state.lock();
                self.drive(&mut state, Instant::now());
                if state.managed != state.target_managed() {
                    if transition.is_none() {
                        if !pending_requests_fit(state.transition_count, 4096, is_cleanup)
                            || !state.fits_with_handoff(keyspace, bytes, is_cleanup)
                        {
                            return Err(TenantWaitError::Full);
                        }
                        state.transition_count += 1;
                        state.transition_bytes += bytes;
                        if bytes != 0 {
                            *state.transition_by_tenant.entry(keyspace).or_default() += bytes;
                        }
                        transition = Some(TransitionGuard {
                            controller: self.clone(),
                            keyspace,
                            bytes,
                        });
                    }
                    None
                } else if !state.managed {
                    self.legacy_gate.fetch_add(1, Ordering::AcqRel);
                    if state.desired != Mode::Legacy {
                        state.policy.record_offered(keyspace, bytes, Instant::now());
                    }
                    let delay = self.store.consume(0, bytes);
                    Some(Err(delay))
                } else {
                    Some(Ok(()))
                }
            };
            match decision {
                None => {
                    self.work.notify_one();
                    waited_transition = true;
                    timeout_at(Deadline::new(deadline), changed)
                        .await
                        .map_err(|_| TenantWaitError::Deadline)?;
                }
                Some(Err(delay)) => {
                    drop(transition.take());
                    let permit = StorePermit {
                        controller: self.clone(),
                        bytes,
                        owner: Some(Owner::Legacy),
                        submitted: false,
                        waited: waited_transition || !delay.is_zero(),
                        metrics: Some(metrics.clone()),
                    };
                    metrics.record(ByteEvent::Offered, bytes);
                    metrics.record(ByteEvent::LegacyReserved, bytes);
                    let start = Instant::now();
                    let ready = (start + delay).max(region_ready);
                    check_legacy_ready_time(ready, deadline)?;
                    wait_until(ready, deadline).await?;
                    {
                        let mut state = self.state.lock();
                        if state.desired != Mode::Legacy {
                            state
                                .policy
                                .record_observed(keyspace, bytes, Instant::now());
                        }
                    }
                    metrics.record(ByteEvent::Granted, bytes);
                    metrics.record_wait(WaitPath::Legacy, delay.min(start.elapsed()));
                    return Ok(permit);
                }
                Some(Ok(())) => {
                    drop(transition.take());
                    wait_until(region_ready, deadline).await?;
                    // A mode may change during the Region wait. Re-enter the
                    // handoff check before touching the managed ledger.
                    let (id, receiver, guard, queued, now) = {
                        let mut state = self.state.lock();
                        if !state.managed || !state.target_managed() {
                            continue;
                        }
                        let now = Instant::now();
                        metrics.record(ByteEvent::Offered, bytes);
                        if !pending_bytes_fit(bytes, 0, 0, self.max_pending_bytes, is_cleanup) {
                            state.policy.record_offered(keyspace, bytes, now);
                            self.drive(&mut state, now);
                            if TiInstant::now_coarse() >= deadline {
                                return Err(TenantWaitError::Deadline);
                            }
                            // Waiters waking from a completed handoff still own
                            // their place even before entering the managed queue.
                            if state.transition_count != 0 {
                                return Err(TenantWaitError::Full);
                            }
                            let grant = match state
                                .policy
                                .try_grant_oversized(keyspace, bytes, now, is_cleanup)
                            {
                                Ok(grant) => grant,
                                Err(cause) => {
                                    return Err(State::queue_full_error(
                                        state, cause, keyspace, now,
                                    ));
                                }
                            };
                            metrics.record(ByteEvent::Granted, bytes);
                            metrics.record_wait(WaitPath::managed(grant.limited), Duration::ZERO);
                            return Ok(StorePermit {
                                controller: self.clone(),
                                bytes,
                                owner: Some(Owner::Managed(grant)),
                                submitted: false,
                                waited: waited_transition,
                                metrics: Some(metrics.clone()),
                            });
                        }
                        // Other handoff futures can still hold capacity after
                        // the mode changes, until they repoll or are cancelled.
                        if state.transition_count != 0
                            && !state.fits_with_handoff(keyspace, bytes, is_cleanup)
                        {
                            state.policy.record_offered(keyspace, bytes, now);
                            return Err(TenantWaitError::Full);
                        }
                        let id = match state
                            .policy
                            .enqueue_with_cleanup(keyspace, bytes, now, is_cleanup)
                        {
                            Ok(id) => id,
                            Err(cause) => {
                                return Err(State::queue_full_error(state, cause, keyspace, now));
                            }
                        };
                        let (sender, receiver) = oneshot::channel();
                        state.waiting.insert(
                            id,
                            Waiting {
                                metrics: metrics.clone(),
                                notify: Some(sender),
                                grant: None,
                            },
                        );
                        let guard = PendingGuard {
                            controller: self.clone(),
                            id,
                        };
                        self.drive(&mut state, now);
                        let queued = state.waiting.get(&id).unwrap().grant.is_none();
                        (id, receiver, guard, queued, now)
                    };
                    self.work.notify_one();
                    timeout_at(Deadline::new(deadline), receiver)
                        .await
                        .map_err(|_| TenantWaitError::Deadline)?
                        .map_err(|_| TenantWaitError::Deadline)?;
                    if TiInstant::now_coarse() >= deadline {
                        return Err(TenantWaitError::Deadline);
                    }
                    let grant = self
                        .state
                        .lock()
                        .waiting
                        .remove(&id)
                        .and_then(|w| w.grant)
                        .expect("selected request owns its receipt");
                    drop(guard);
                    metrics.record_wait(WaitPath::managed(grant.limited), now.elapsed());
                    return Ok(StorePermit {
                        controller: self.clone(),
                        bytes,
                        owner: Some(Owner::Managed(grant)),
                        submitted: false,
                        waited: waited_transition || queued,
                        metrics: Some(metrics.clone()),
                    });
                }
            }
        }
    }

    fn cancel(&self, id: u64) {
        let mut state = self.state.lock();
        if let Some(waiting) = state.waiting.remove(&id) {
            if let Some(grant) = waiting.grant {
                waiting.metrics.record(ByteEvent::Refunded, grant.bytes);
                state.policy.refund(grant, Instant::now());
            } else {
                state.policy.cancel_pending(id, Instant::now());
            }
            EVENTS.with_label_values(&["pending_cancelled"]).inc();
            self.work.notify_one();
        }
    }
}

// Successful waits alone censor requests that time out or whose future is
// dropped. Observe acquisition once at every exit without changing WAIT's
// existing successful Store-only measurement or the request's accounting owner.
struct AcquireObservation<'a> {
    metrics: &'a TenantMetrics,
    started: Instant,
    outcome: AcquireOutcome,
}

impl Drop for AcquireObservation<'_> {
    fn drop(&mut self) {
        let now = Instant::now();
        self.metrics
            .record_acquire(self.outcome, now.duration_since(self.started));
        // Successful acquisitions transfer the pin to the receipt.
        if !matches!(self.outcome, AcquireOutcome::Granted) {
            self.metrics.released_at(now);
        }
    }
}

struct PendingGuard {
    controller: Arc<TenantStoreLimiter>,
    id: u64,
}
impl Drop for PendingGuard {
    fn drop(&mut self) {
        self.controller.cancel(self.id);
    }
}

struct TransitionGuard {
    controller: Arc<TenantStoreLimiter>,
    keyspace: u32,
    bytes: usize,
}
impl Drop for TransitionGuard {
    fn drop(&mut self) {
        let mut state = self.controller.state.lock();
        state.transition_count -= 1;
        state.transition_bytes -= self.bytes;
        if self.bytes != 0 {
            let tenant = state.transition_by_tenant.get_mut(&self.keyspace).unwrap();
            *tenant -= self.bytes;
            if *tenant == 0 {
                state.transition_by_tenant.remove(&self.keyspace);
            }
        }
    }
}

enum Owner {
    FastLegacy,
    Legacy,
    Managed(Grant),
}

/// Request-owned charge. Drop refunds only work known not to have been
/// submitted.
pub struct StorePermit {
    controller: Arc<TenantStoreLimiter>,
    bytes: usize,
    owner: Option<Owner>,
    submitted: bool,
    waited: bool,
    metrics: Option<Arc<TenantMetrics>>,
}

impl StorePermit {
    /// Whether this request actually queued for Store flow control.
    pub fn did_wait(&self) -> bool {
        self.waited
    }

    /// Cancellation after this point retains managed bytes conservatively.
    pub fn mark_submitted(&mut self) {
        self.submitted = true;
    }

    /// Retires this receipt. An undetermined result retains its full charge.
    /// A known failure refunds the legacy charge or an unsubmitted managed
    /// grant.
    pub fn finish(&mut self, outcome: WriteOutcome) {
        self.release(outcome);
    }

    fn release(&mut self, outcome: WriteOutcome) {
        let Some(owner) = self.owner.take() else {
            return;
        };
        let failed = outcome == WriteOutcome::Failed;
        let legacy = !matches!(owner, Owner::Managed(_));
        let refunded = match owner {
            Owner::Legacy | Owner::FastLegacy => {
                if failed {
                    self.controller.store.unconsume(0, self.bytes);
                }
                // Publish any refund before the final owner permits a handoff.
                let previous = self.controller.legacy_gate.fetch_sub(1, Ordering::AcqRel);
                if previous == LEGACY_HANDOFF + 1 {
                    self.controller.work.notify_one();
                }
                failed
            }
            Owner::Managed(grant) => {
                let mut state = self.controller.state.lock();
                let refunded = failed && !self.submitted;
                if refunded {
                    state.policy.refund(grant, Instant::now());
                } else {
                    state.policy.complete(grant, Instant::now());
                }
                if refunded || state.managed != state.target_managed() {
                    self.controller.work.notify_one();
                }
                refunded
            }
        };
        let event = match outcome {
            WriteOutcome::Succeeded => ByteEvent::Completed,
            WriteOutcome::Failed if refunded && legacy => ByteEvent::LegacyRefunded,
            WriteOutcome::Failed if refunded => ByteEvent::Refunded,
            WriteOutcome::Failed => ByteEvent::Retained,
            WriteOutcome::Undetermined => {
                EVENTS.with_label_values(&["undetermined_completion"]).inc();
                ByteEvent::Undetermined
            }
        };
        if let Some(metrics) = self.metrics.take() {
            metrics.record(event, self.bytes);
            metrics.released_at(Instant::now());
        }
    }
}

impl Drop for StorePermit {
    fn drop(&mut self) {
        if !self.submitted {
            self.release(WriteOutcome::Failed);
        } else if self.owner.is_some() {
            // No terminal engine event was handled. Just as the
            // scheduler retains its latch in this case, keep the old ledger's
            // outstanding count so a handoff cannot mistake it for drained.
            // Process restart is the recovery boundary for this poisoned write.
            // The receipt remains outstanding until restart. Keep its metric
            // entry pinned too, without retaining the controller Arc.
            if let Some(metrics) = &self.metrics {
                metrics.record(ByteEvent::Unknown, self.bytes);
                metrics.unresolved.store(true, Ordering::Relaxed);
            }
            EVENTS.with_label_values(&["unknown_completion"]).inc();
        }
    }
}

/// Legacy reservations have a fixed ready time. Release an impossible
/// reservation before the scheduler waits out the command deadline.
pub(super) fn check_legacy_ready_time(
    ready: Instant,
    deadline: TiInstant,
) -> Result<(), TenantWaitError> {
    if ready > Instant::now() && ready >= Deadline::new(deadline).to_std_instant() {
        return Err(TenantWaitError::Deadline);
    }
    Ok(())
}

/// Runtime-independent wait retaining the original command deadline.
pub async fn wait_until(ready: Instant, deadline: TiInstant) -> Result<(), TenantWaitError> {
    if TiInstant::now_coarse() >= deadline {
        return Err(TenantWaitError::Deadline);
    }
    if ready > Instant::now() {
        timeout_at(
            Deadline::new(deadline),
            GLOBAL_TIMER_HANDLE.delay(ready).compat(),
        )
        .await
        .map_err(|_| TenantWaitError::Deadline)?
        .expect("global timer unexpectedly failed");
    }
    if TiInstant::now_coarse() >= deadline {
        Err(TenantWaitError::Deadline)
    } else {
        Ok(())
    }
}

#[cfg(test)]
#[path = "tenant_tests.rs"]
mod tests;

#[cfg(test)]
mod pressure_clock_tests {
    use kvengine::{ShardTag, limiter::LimiterOptions};

    use super::*;

    fn controller() -> Arc<TenantStoreLimiter> {
        let store = Arc::new(StoreLimiter::new(LimiterOptions {
            enable: true,
            soft_limit: 100,
            hard_limit: 200,
            min_speed_limit: 10,
            max_speed_limit: 100,
        }));
        TenantStoreLimiter::new(store, "enforce", Duration::from_millis(20), 1 << 20)
    }

    #[test]
    fn test_repeated_pressure_reads_preserve_sample_identity() {
        let controller = controller();
        let source_at = TiInstant::now();
        controller
            .store
            .update_store_usage_at(&ShardTag::default(), 150, source_at, || None);
        let first = controller.pressure();
        for _ in 0..100 {
            let repeated = controller.pressure();
            assert_eq!(repeated.observed_at, first.observed_at);
            assert!(repeated.age >= first.age);
        }
    }

    #[test]
    fn test_pressure_mapping_preserves_intervals_across_clock_origin() {
        let controller = controller();
        let (source_origin, policy_origin) = controller.pressure_clock_origin;
        let early_at = source_origin - Duration::from_secs(2);
        controller
            .store
            .update_store_usage_at(&ShardTag::default(), 120, early_at, || None);
        let early = controller.pressure();
        assert_eq!(early.observed_at, policy_origin - Duration::from_secs(2));
        assert!(early.age >= Duration::from_secs(2));

        let later_at = TiInstant::now();
        controller
            .store
            .update_store_usage_at(&ShardTag::default(), 150, later_at, || None);
        let later = controller.pressure();
        assert_eq!(
            later.observed_at.duration_since(early.observed_at),
            later_at.duration_since(early_at)
        );
        assert_eq!(
            controller
                .pressure()
                .observed_at
                .duration_since(early.observed_at),
            later_at.duration_since(early_at)
        );
    }
}
