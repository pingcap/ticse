// Copyright 2026 PingCAP, Inc.

//! Tenant-aware Store flow control and request-owned accounting.
//!
//! The legacy limiter remains the pressure-curve authority. A mode change
//! drains the previous ledger before accepting charges on the next one.

use std::{
    collections::HashMap,
    sync::Arc,
    time::{Duration, Instant},
};

use futures::{compat::Future01CompatExt, future::select};
use kvengine::limiter::StoreLimiter;
use lazy_static::lazy_static;
use parking_lot::Mutex;
use prometheus::{
    GaugeVec, HistogramVec, IntCounterVec, exponential_buckets, register_gauge_vec,
    register_histogram_vec, register_int_counter_vec,
};
use rfengine::{RaftIoBatchObserver, WalPressureObserver};
use tikv_util::{
    deadline::{Deadline, timeout_at},
    time::Instant as TiInstant,
    timer::GLOBAL_TIMER_HANDLE,
};
use tokio::sync::{Notify, oneshot};

use super::{
    backend_ready,
    raft_io_batch_shadow::Shadow as RaftIoBatchShadow,
    tenant_policy::{EXIT_STATES, Grant, Policy, Pressure, Snapshot},
};
use crate::storage::config::{
    TENANT_RAFT_IO_DEFAULT_HIGH_JITTER_MULTIPLIER, TENANT_RAFT_IO_DEFAULT_MIN_ANCHOR_RATE_RATIO,
    validate_tenant_raft_io_tuning,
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
        "Allowlisted tenant byte statistics; classification uses all tenants",
        &["keyspace", "field"]
    )
    .unwrap();
    static ref EXIT_STATE: GaugeVec = register_gauge_vec!(
        "tikv_tenant_store_limiter_exit_state",
        "Current exit state for an allowlisted tracked tenant; absent tenants have all states zero",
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
    notify: Option<oneshot::Sender<()>>,
    grant: Option<Grant>,
}

struct State {
    policy: Policy,
    wal_pressure_source: Option<WalPressureObserver>,
    raft_io_batch_shadow: Option<Box<RaftIoBatchShadow>>,
    raft_io_high_jitter_multiplier: f64,
    raft_io_min_anchor_rate_ratio: f64,
    desired: Mode,
    managed: bool,
    legacy_active: usize,
    waiting: HashMap<u64, Waiting>,
    transition_bytes: usize,
    transition_count: usize,
    transition_by_tenant: HashMap<u32, usize>,
    last_metrics: Instant,
    last_reason: &'static str,
    backend_target: Duration,
    last_backend_sample: Option<Instant>,
}

/// Online update to the physical Raft IO feedback controller.
#[derive(Clone, Copy, Default)]
pub struct RaftIoControlUpdate {
    pub enabled: Option<bool>,
    pub high_jitter_multiplier: Option<f64>,
    pub min_anchor_rate_ratio: Option<f64>,
}

/// One controller per scheduler/Store; asynchronous waits release its state
/// mutex.
pub struct TenantStoreLimiter {
    store: Arc<StoreLimiter>,
    state: Mutex<State>,
    changed: Notify,
    work: Notify,
    max_pending_bytes: usize,
    metric_keyspaces: Vec<(u32, String)>,
    // A fixed mapping preserves source sample identity and intervals across
    // the engine and policy clocks. It is not used for request deadlines.
    pressure_clock_origin: (TiInstant, Instant),
    backend_observer: Arc<backend_ready::Observer>,
}

impl TenantStoreLimiter {
    /// Creates bounded bookkeeping while leaving the default legacy path
    /// intact.
    pub fn new(
        store: Arc<StoreLimiter>,
        mode: &str,
        burst: Duration,
        max_pending_bytes: usize,
        metrics_keyspaces: &[u32],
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
            .with_label_values(&["wal_rate_control_enabled"])
            .set(1.0);
        STATE
            .with_label_values(&["backend_recovery_wal_gate_blocked"])
            .set(0.0);
        Arc::new(Self {
            store,
            state: Mutex::new(State {
                policy,
                wal_pressure_source: None,
                raft_io_batch_shadow: None,
                raft_io_high_jitter_multiplier: TENANT_RAFT_IO_DEFAULT_HIGH_JITTER_MULTIPLIER,
                raft_io_min_anchor_rate_ratio: TENANT_RAFT_IO_DEFAULT_MIN_ANCHOR_RATE_RATIO,
                desired: mode,
                managed: mode == Mode::Enforce,
                legacy_active: 0,
                waiting: HashMap::new(),
                transition_bytes: 0,
                transition_count: 0,
                transition_by_tenant: HashMap::new(),
                last_metrics: now,
                last_reason: "normal",
                backend_target: backend_ready::DEFAULT_TARGET,
                last_backend_sample: None,
            }),
            changed: Notify::new(),
            work: Notify::new(),
            max_pending_bytes,
            metric_keyspaces: metrics_keyspaces
                .iter()
                .map(|id| (*id, id.to_string()))
                .collect(),
            pressure_clock_origin,
            backend_observer: backend_ready::Observer::new(backend_ready::DEFAULT_TARGET, now),
        })
    }

    fn label(&self, keyspace: u32) -> &str {
        self.metric_keyspaces
            .iter()
            .find(|(id, _)| *id == keyspace)
            .map_or("other", |(_, label)| label)
    }

    fn record(&self, event: &str, keyspace: u32, bytes: usize) {
        BYTES
            .with_label_values(&[event, self.label(keyspace)])
            .inc_by(bytes as u64);
    }

    /// Binds this Store's WAL observation before serving requests. The source
    /// cannot be replaced online and retains no engine resources. Without a
    /// source, the policy preserves its memory-only behavior.
    pub fn bind_wal_pressure_source(&self, source: WalPressureObserver) -> Result<(), String> {
        let mut state = self.state.lock();
        if state.wal_pressure_source.is_some() {
            return Err("Store WAL pressure source is already bound".to_owned());
        }
        state.wal_pressure_source = Some(source);
        drop(state);
        self.work.notify_one();
        Ok(())
    }

    /// Binds this Store's observer before the IO worker and request service
    /// start.
    pub fn bind_raft_io_batch_source(&self, source: Arc<RaftIoBatchObserver>) {
        let mut state = self.state.lock();
        assert!(state.raft_io_batch_shadow.is_none());
        let mut shadow = Box::new(RaftIoBatchShadow::new(source));
        shadow.update_tuning(
            Some(state.raft_io_high_jitter_multiplier),
            Some(state.raft_io_min_anchor_rate_ratio),
        );
        state.raft_io_batch_shadow = Some(shadow);
    }

    /// Reports whether the local batch observer is available for online
    /// control.
    pub fn has_raft_io_batch_source(&self) -> bool {
        self.state.lock().raft_io_batch_shadow.is_some()
    }

    #[cfg(test)]
    pub fn latency_rate_control_enabled(&self) -> (bool, bool) {
        let state = self.state.lock();
        (
            state.policy.backend_rate_control_active(),
            state.policy.raft_io_rate_control_enabled(),
        )
    }

    #[cfg(test)]
    pub fn raft_io_tuning(&self) -> (f64, f64) {
        let state = self.state.lock();
        (
            state.raft_io_high_jitter_multiplier,
            state.raft_io_min_anchor_rate_ratio,
        )
    }

    /// Publishes intent. New requests wait during ledger handoff; old receipts
    /// retain their original accounting owner through completion/cancellation.
    pub fn set_mode(&self, mode: &str) -> Result<(), String> {
        self.update_config(Some(mode), None, None, None, None, None)
    }

    /// Prevalidates and applies mode, burst, latency target and feedback
    /// intent under one state lock. It never grants work, runs feedback or
    /// resets byte ownership.
    pub fn update_config(
        &self,
        mode: Option<&str>,
        burst: Option<Duration>,
        backend_target: Option<Duration>,
        wal_rate_control: Option<bool>,
        backend_ready_rate_control: Option<bool>,
        raft_io: Option<RaftIoControlUpdate>,
    ) -> Result<(), String> {
        let mode = mode.map(Mode::parse).transpose()?;
        let raft_io = raft_io.unwrap_or_default();
        validate_tenant_raft_io_tuning(
            raft_io.high_jitter_multiplier,
            raft_io.min_anchor_rate_ratio,
        )?;
        if burst.is_some_and(|v| !(Duration::from_millis(1)..=Duration::from_secs(1)).contains(&v))
        {
            return Err("tenant-aware-burst-window must be between 1ms and 1s".to_owned());
        }
        if backend_target
            .is_some_and(|v| !(Duration::from_millis(1)..=Duration::from_secs(1)).contains(&v))
        {
            return Err(
                "tenant-aware-backend-ready-latency-target must be between 1ms and 1s".to_owned(),
            );
        }
        let (mode_changed, burst_changed, target_changed, wal_changed, latency_changed) = {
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
            let wal_changed = wal_rate_control.is_some_and(|enabled| {
                state
                    .policy
                    .update_wal_rate_control(enabled, now, self.pressure(), managed)
            });
            let mode_changed = mode.is_some_and(|mode| state.desired != mode);
            let raft_io_changed = raft_io
                .enabled
                .is_some_and(|enabled| enabled != state.policy.raft_io_rate_control_enabled());
            let backend_was_active = state.policy.backend_rate_control_active();
            let latency_changed = (backend_ready_rate_control.is_some()
                || raft_io.enabled.is_some())
                && state.policy.update_latency_rate_control(
                    backend_ready_rate_control,
                    raft_io.enabled,
                    now,
                    self.pressure(),
                    managed,
                );
            let backend_changed = backend_was_active != state.policy.backend_rate_control_active();
            let target_changed =
                backend_target.is_some_and(|target| state.backend_target != target);
            if let Some(target) = backend_target {
                state.backend_target = target;
                STATE
                    .with_label_values(&["backend_target_seconds"])
                    .set(target.as_secs_f64());
            }
            if mode_changed || target_changed || wal_changed || backend_changed {
                let target = state.backend_target;
                self.backend_observer.reset(target);
                state.policy.reset_backend_evidence(target, now);
                state.last_backend_sample = None;
            }
            if mode_changed || raft_io_changed {
                if let Some(shadow) = &mut state.raft_io_batch_shadow {
                    shadow.reset_decisions();
                }
                state.policy.set_raft_io_rate_limit(f64::INFINITY);
            }
            if let Some(multiplier) = raft_io.high_jitter_multiplier {
                state.raft_io_high_jitter_multiplier = multiplier;
            }
            if let Some(ratio) = raft_io.min_anchor_rate_ratio {
                state.raft_io_min_anchor_rate_ratio = ratio;
            }
            if let Some(shadow) = &mut state.raft_io_batch_shadow {
                shadow.update_tuning(
                    raft_io.high_jitter_multiplier,
                    raft_io.min_anchor_rate_ratio,
                );
            }
            if wal_changed || latency_changed {
                self.publish_policy(state.policy.snapshot());
            }
            if let Some(mode) = mode {
                state.desired = mode;
                STATE
                    .with_label_values(&["transition"])
                    .set(f64::from(state.managed != (mode == Mode::Enforce)));
            }
            (
                mode_changed,
                burst_changed,
                target_changed,
                wal_changed,
                latency_changed,
            )
        };
        if mode.is_some() {
            EVENTS.with_label_values(&["mode_requested"]).inc();
        }
        if burst_changed {
            EVENTS.with_label_values(&["burst_window_updated"]).inc();
        }
        if target_changed {
            EVENTS.with_label_values(&["backend_target_updated"]).inc();
        }
        if wal_changed {
            EVENTS
                .with_label_values(&["wal_rate_control_updated"])
                .inc();
        }
        if latency_changed {
            EVENTS
                .with_label_values(&["latency_rate_control_updated"])
                .inc();
        }
        if mode_changed || burst_changed || target_changed || wal_changed || latency_changed {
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

    /// Effective online target; the final callback's elapsed time also includes
    /// quorum, apply and CDC, rather than only local persistence.
    #[cfg(test)]
    pub fn backend_ready_target(&self) -> Duration {
        self.state.lock().backend_target
    }

    /// Effective WAL rate feedback intent, including idle Legacy updates.
    #[cfg(test)]
    pub fn wal_rate_control_enabled(&self) -> bool {
        self.state.lock().policy.snapshot().wal_rate_control_enabled
    }

    /// Starts observation after flow-control waits. The returned guard retains
    /// only the publisher, not this limiter, its policy or an engine.
    pub fn backend_ready_probe(&self, bytes: usize) -> backend_ready::Probe {
        self.backend_observer.begin(bytes, Instant::now())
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
        // Callback diagnostics are live even in Legacy. Their independent short
        // mutex never enters this policy lock in the reverse direction.
        if state
            .last_backend_sample
            .is_none_or(|last| now.saturating_duration_since(last) >= Duration::from_millis(100))
        {
            let sample = self.backend_observer.snapshot(now);
            state.policy.set_backend_observation(sample);
            state.last_backend_sample = Some(now);
            for (field, value) in [
                ("backend_target_seconds", state.backend_target.as_secs_f64()),
                (
                    "backend_control_active",
                    f64::from(
                        (state.managed || state.desired != Mode::Legacy)
                            && state.policy.backend_rate_control_active(),
                    ),
                ),
                ("backend_samples", sample.successes as f64),
                ("backend_slow_samples", sample.slow as f64),
                ("backend_sample_buckets", sample.sample_buckets as f64),
                ("backend_slow_buckets", sample.slow_buckets as f64),
                ("backend_observation_unknown", sample.unknown as f64),
                ("backend_probe_pending", sample.pending as f64),
                (
                    "backend_probe_oldest_seconds",
                    sample.oldest_pending_age.as_secs_f64(),
                ),
                (
                    "backend_success_age_seconds",
                    sample.success_age.as_secs_f64(),
                ),
            ] {
                STATE.with_label_values(&[field]).set(value);
            }
        }
        // The default policy keeps only request ownership for online handoff;
        // it does not classify tenants or scan pressure on the request path.
        if !state.managed && state.desired == Mode::Legacy {
            if let Some(shadow) = &mut state.raft_io_batch_shadow {
                shadow.sample(now, None, || unreachable!("legacy mode has no evidence"));
            }
            return;
        }
        let wal_pressure = state
            .wal_pressure_source
            .as_ref()
            .map(|source| source.snapshot());
        state.policy.set_wal_pressure(wal_pressure);
        let pressure = self.pressure();
        let grants = state.policy.tick(now, pressure, state.managed);
        for grant in grants {
            // This is the service decision, before the request's next poll.
            // Completion and scheduler wake latency must not shift grant rates.
            self.record("granted", grant.keyspace, grant.bytes);
            if let Some(waiting) = state.waiting.get_mut(&grant.id) {
                waiting.grant = Some(grant);
                if let Some(sender) = waiting.notify.take() {
                    let _ = sender.send(());
                }
            } else {
                self.record("refunded", grant.keyspace, grant.bytes);
                state.policy.refund(grant, now);
            }
        }
        let target = state.desired == Mode::Enforce;
        if target != state.managed
            && state.legacy_active == 0
            && state.policy.drained()
            && (state.managed || self.store.pending_delay().is_zero())
        {
            state.managed = target;
            STATE.with_label_values(&["managed"]).set(f64::from(target));
            STATE.with_label_values(&["transition"]).set(0.0);
            EVENTS.with_label_values(&["mode_applied"]).inc();
            self.changed.notify_waiters();
        }
        if let Some(shadow) = &mut state.raft_io_batch_shadow {
            let observing = state.managed && target;
            // drive also runs for every request. WAL nonbinding evidence
            // scans tenant demand, so build it only at the sampling cadence.
            if !observing || shadow.sample_due(now) {
                let policy = &state.policy;
                let safety = observing.then(|| policy.raft_io_shadow_safety(now, pressure));
                shadow.sample(now, safety, || {
                    policy.raft_io_shadow_load(now, pressure.min_rate)
                });
                if observing && policy.raft_io_rate_control_enabled() {
                    state.policy.set_raft_io_rate_limit(shadow.cap());
                }
            }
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
                .set(state.legacy_active as f64);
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
            for (keyspace, label) in &self.metric_keyspaces {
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
        self.drive(&mut self.state.lock(), Instant::now());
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
            // Missing sources publish zero epoch fields and an infinite cap.
            // A present source with an infinite cap has no active WAL limit.
            (
                "wal_source_available",
                f64::from(snapshot.wal_source_available),
            ),
            ("wal_current_epoch", snapshot.wal_current_epoch as f64),
            ("wal_compacted_epoch", snapshot.wal_compacted_epoch as f64),
            ("wal_ring_len", snapshot.wal_ring_len as f64),
            ("wal_reuse_headroom", snapshot.wal_reuse_headroom as f64),
            (
                "wal_rate_control_enabled",
                f64::from(snapshot.wal_rate_control_enabled),
            ),
            ("wal_rate_limit_bytes", snapshot.wal_rate_limit),
            ("wal_relief_pending", f64::from(snapshot.wal_relief_pending)),
            ("wal_relief_age_seconds", snapshot.wal_relief_age_seconds),
            ("wal_seed_short_rate_bytes", snapshot.wal_seed_short_rate),
            ("wal_seed_long_rate_bytes", snapshot.wal_seed_long_rate),
            ("wal_seed_rate_bytes", snapshot.wal_seed_rate),
            (
                "backend_recovery_wal_gate_blocked",
                f64::from(snapshot.backend_recovery_wal_gate_blocked),
            ),
            ("wal_cuts", snapshot.wal_cuts as f64),
            ("wal_recoveries", snapshot.wal_recoveries as f64),
            ("wal_probe_recoveries", snapshot.wal_probe_recoveries as f64),
            (
                "wal_probe_validation_pending",
                f64::from(snapshot.wal_probe_epoch.is_some()),
            ),
            (
                "wal_probe_epoch",
                snapshot.wal_probe_epoch.unwrap_or(0) as f64,
            ),
            (
                "wal_nonbinding_releases",
                snapshot.wal_nonbinding_releases as f64,
            ),
            ("wal_rate_binding", f64::from(snapshot.wal_rate_binding)),
            (
                "wal_recovery_demand_rate_bytes",
                snapshot.wal_recovery_demand_rate,
            ),
            (
                "wal_recovery_has_demand",
                f64::from(snapshot.wal_recovery_has_demand),
            ),
            (
                "wal_recovery_blocked_by_other_cap",
                f64::from(snapshot.wal_recovery_blocked_by_other_cap),
            ),
            ("wal_steady_rotations", snapshot.wal_steady_rotations as f64),
            (
                "wal_headroom_two_cuts",
                snapshot.wal_headroom_two_cuts as f64,
            ),
            (
                "wal_low_headroom_cuts",
                snapshot.wal_low_headroom_cuts as f64,
            ),
            (
                "wal_low_headroom_time_cuts",
                snapshot.wal_low_headroom_time_cuts as f64,
            ),
            ("backend_rate_limit_bytes", snapshot.backend_rate_limit),
            (
                "backend_ready_rate_control_enabled",
                f64::from(snapshot.backend_ready_rate_control_enabled),
            ),
            (
                "raft_io_rate_control_enabled",
                f64::from(snapshot.raft_io_rate_control_enabled),
            ),
            ("raft_io_rate_limit_bytes", snapshot.raft_io_rate_limit),
            (
                "raft_io_rate_binding",
                f64::from(snapshot.raft_io_rate_binding),
            ),
            (
                "backend_rate_binding",
                f64::from(
                    snapshot.backend_rate_limit.is_finite()
                        && snapshot.backend_rate_limit <= snapshot.total_rate,
                ),
            ),
            ("backend_cuts", snapshot.backend_cuts as f64),
            ("backend_probes", snapshot.backend_probes as f64),
            ("backend_rollbacks", snapshot.backend_rollbacks as f64),
            (
                "backend_recovery_probe_age_seconds",
                snapshot.backend_probe_age_seconds,
            ),
            (
                "backend_recovery_probe_cooldown_seconds",
                snapshot.backend_probe_cooldown_seconds,
            ),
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

    /// Acquires one Store charge. Region eligibility is supplied separately so
    /// legacy waits overlap as before, while managed requests never prepay
    /// Store tokens before their Region delay has elapsed.
    pub async fn acquire(
        self: &Arc<Self>,
        keyspace: u32,
        bytes: usize,
        region_ready: Instant,
        deadline: TiInstant,
    ) -> Result<StorePermit, TenantWaitError> {
        let mut observation = AcquireObservation {
            keyspace: self.label(keyspace),
            started: Instant::now(),
            outcome: "cancelled",
        };
        let result = self
            .acquire_inner(keyspace, bytes, region_ready, deadline)
            .await;
        observation.outcome = match &result {
            Ok(_) => "granted",
            Err(TenantWaitError::Deadline) => "deadline",
            Err(TenantWaitError::Full) => "full",
        };
        result
    }

    async fn acquire_inner(
        self: &Arc<Self>,
        keyspace: u32,
        bytes: usize,
        region_ready: Instant,
        deadline: TiInstant,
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
                if state.managed != (state.desired == Mode::Enforce) {
                    if transition.is_none() {
                        let tenant_bytes = state
                            .transition_by_tenant
                            .get(&keyspace)
                            .copied()
                            .unwrap_or(0);
                        if state.transition_count >= 4096
                            || (self.max_pending_bytes > 0
                                && (state.transition_bytes.saturating_add(bytes)
                                    > self.max_pending_bytes
                                    || tenant_bytes.saturating_add(bytes)
                                        > self.max_pending_bytes.saturating_mul(3) / 10))
                        {
                            return Err(TenantWaitError::Full);
                        }
                        state.transition_count += 1;
                        state.transition_bytes += bytes;
                        *state.transition_by_tenant.entry(keyspace).or_default() += bytes;
                        transition = Some(TransitionGuard {
                            controller: self.clone(),
                            keyspace,
                            bytes,
                        });
                    }
                    None
                } else if !state.managed {
                    state.legacy_active += 1;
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
                        keyspace,
                        bytes,
                        owner: Some(Owner::Legacy),
                        submitted: false,
                        finished: false,
                        waited: waited_transition || !delay.is_zero(),
                    };
                    self.record("offered", keyspace, bytes);
                    self.record("legacy_reserved", keyspace, bytes);
                    let start = Instant::now();
                    wait_until((start + delay).max(region_ready), deadline).await?;
                    {
                        let mut state = self.state.lock();
                        if state.desired != Mode::Legacy {
                            state
                                .policy
                                .record_observed(keyspace, bytes, Instant::now());
                        }
                    }
                    self.record("granted", keyspace, bytes);
                    WAIT.with_label_values(&["legacy", self.label(keyspace)])
                        .observe(delay.min(start.elapsed()).as_secs_f64());
                    return Ok(permit);
                }
                Some(Ok(())) => {
                    drop(transition.take());
                    wait_until(region_ready, deadline).await?;
                    // A mode may change during the Region wait. Re-enter the
                    // handoff check before touching the managed ledger.
                    let (id, receiver, guard, queued, now) = {
                        let mut state = self.state.lock();
                        if !state.managed || state.desired != Mode::Enforce {
                            continue;
                        }
                        let now = Instant::now();
                        let id = state
                            .policy
                            .enqueue(keyspace, bytes, now)
                            .map_err(|_| TenantWaitError::Full)?;
                        let (sender, receiver) = oneshot::channel();
                        state.waiting.insert(
                            id,
                            Waiting {
                                notify: Some(sender),
                                grant: None,
                            },
                        );
                        let guard = PendingGuard {
                            controller: self.clone(),
                            id,
                        };
                        self.record("offered", keyspace, bytes);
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
                    WAIT.with_label_values(&[
                        if grant.limited { "limited" } else { "bypass" },
                        self.label(keyspace),
                    ])
                    .observe(now.elapsed().as_secs_f64());
                    return Ok(StorePermit {
                        controller: self.clone(),
                        keyspace,
                        bytes,
                        owner: Some(Owner::Managed(grant)),
                        submitted: false,
                        finished: false,
                        waited: waited_transition || queued,
                    });
                }
            }
        }
    }

    fn cancel(&self, id: u64) {
        let mut state = self.state.lock();
        if let Some(waiting) = state.waiting.remove(&id) {
            if let Some(grant) = waiting.grant {
                self.record("refunded", grant.keyspace, grant.bytes);
                state.policy.refund(grant, Instant::now());
            } else {
                state.policy.cancel_pending(id, Instant::now());
            }
            EVENTS.with_label_values(&["pending_cancelled"]).inc();
        }
        self.work.notify_one();
    }
}

// Successful waits alone censor requests that time out or whose future is
// dropped. Observe acquisition once at every exit without changing WAIT's
// existing successful Store-only measurement or the request's accounting owner.
struct AcquireObservation<'a> {
    keyspace: &'a str,
    started: Instant,
    outcome: &'static str,
}

impl Drop for AcquireObservation<'_> {
    fn drop(&mut self) {
        ACQUIRE_DURATION
            .with_label_values(&[self.outcome, self.keyspace])
            .observe(self.started.elapsed().as_secs_f64());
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
        let tenant = state.transition_by_tenant.get_mut(&self.keyspace).unwrap();
        *tenant -= self.bytes;
        if *tenant == 0 {
            state.transition_by_tenant.remove(&self.keyspace);
        }
    }
}

enum Owner {
    Legacy,
    Managed(Grant),
}

/// Request-owned charge. Drop refunds only work known not to have been
/// submitted.
pub struct StorePermit {
    controller: Arc<TenantStoreLimiter>,
    keyspace: u32,
    bytes: usize,
    owner: Option<Owner>,
    submitted: bool,
    finished: bool,
    waited: bool,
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

    /// A failed engine result retains managed charges once submitted; legacy
    /// accounting keeps its existing failed-write refund semantics.
    pub fn finish(&mut self, success: bool) {
        if self.owner.is_none() {
            return;
        }
        self.finished = true;
        self.release(!success, success);
    }

    fn release(&mut self, failed: bool, success: bool) {
        let Some(owner) = self.owner.take() else {
            return;
        };
        let mut state = self.controller.state.lock();
        let legacy = matches!(&owner, Owner::Legacy);
        let refunded = match owner {
            Owner::Legacy => {
                state.legacy_active -= 1;
                if failed {
                    self.controller.store.unconsume(0, self.bytes);
                }
                failed
            }
            Owner::Managed(grant) => {
                if failed && !self.submitted {
                    state.policy.refund(grant, Instant::now());
                    true
                } else {
                    state.policy.complete(grant, Instant::now());
                    false
                }
            }
        };
        self.controller.record(
            if refunded && legacy {
                "legacy_refunded"
            } else if refunded {
                "refunded"
            } else if success {
                "completed"
            } else {
                "retained"
            },
            self.keyspace,
            self.bytes,
        );
        drop(state);
        self.controller.work.notify_one();
        self.controller.changed.notify_waiters();
    }
}

impl Drop for StorePermit {
    fn drop(&mut self) {
        if !self.finished && !self.submitted {
            self.release(true, false);
        } else if !self.finished && self.owner.is_some() {
            // The engine has not established a final result. Just as the
            // scheduler retains its latch in this case, keep the old ledger's
            // outstanding count so a handoff cannot mistake it for drained.
            // Process restart is the recovery boundary for this poisoned write.
            self.controller.record("unknown", self.keyspace, self.bytes);
            EVENTS.with_label_values(&["unknown_completion"]).inc();
        }
    }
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
        TenantStoreLimiter::new(store, "enforce", Duration::from_millis(20), 1 << 20, &[])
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
