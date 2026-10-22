// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Store-local admission before scheduler latches. The controller owns no
//! scheduler references and never executes callbacks while holding its lock.

pub(super) mod budget;
pub(super) mod controller;
pub mod diagnostics;
mod memory;
mod metrics;
mod probe;
mod queue_diagnostics;
mod recovery;

use std::{
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU8, AtomicU64, Ordering},
    },
    time::{Duration, Instant},
};

use parking_lot::Mutex;
use tokio::sync::Notify;

use self::controller::{
    Action as Decision, Controller, Health, Limits, Pressure, Request, Reservation, Sample,
};
pub(super) use self::metrics::record_drain_batch;
pub use self::{
    budget::Config as IoConfig,
    controller::{CostModel, Mode, Rejection, TenantCeilingPolicy},
    metrics::{outcome, record_store_flow, record_timer_wakeup},
};

pub enum Action<T> {
    Run(T, Option<Permit<T>>),
    Reject(T, Rejection),
}

impl<T> Action<T> {
    /// Return the tenant of an admitted Auto request. Off and DryRun requests
    /// have no permit and are intentionally excluded from drain diagnostics.
    pub(super) fn admitted_tenant(&self) -> Option<u32> {
        match self {
            Self::Run(_, Some(permit)) => Some(permit.tenant()),
            Self::Run(_, None) | Self::Reject(..) => None,
        }
    }
}

/// The input to the cost formula at the post-TxnFile, pre-latch boundary.
/// One instance represents one scheduler command, not one SQL transaction.
#[derive(Clone, Copy, Debug)]
pub struct Work {
    pub tenant: u32,
    pub bytes: usize,
    pub keys: usize,
    pub txn_file: bool,
    /// Fixed scheduler command kind; request diagnostics group other commands.
    pub command: crate::storage::metrics::CommandKind,
}

impl Work {
    pub fn cost(self, model: CostModel) -> Option<u64> {
        model.cost(self.bytes, self.keys)
    }
}

struct Measured<T> {
    payload: T,
    // Snapshot at submission: switching diagnostics must not split a request's
    // offered/admitted/canceled counters across different measurement cohorts.
    diagnostic_work: Option<Work>,
    // Identify the submitting call without assuming that its poll selects the
    // request it just enqueued. Unmeasured requests do not consume an ID.
    submission: u64,
    enqueued_at: Option<Instant>,
}

/// Shared state of one scheduler. Pending payloads must not own this scheduler.
pub struct Admission<T> {
    controller: Mutex<Controller<Measured<T>>>,
    diagnostics: Mutex<metrics::Diagnostics>,
    detailed_diagnostics: AtomicBool,
    next_submission: AtomicU64,
    mode: AtomicU8,
    clock_origin: Instant,
    notified_at: AtomicU64,
    pub notify: Notify,
}

impl<T> Admission<T> {
    /// Refresh only the independent memory producer, including before a mode
    /// handoff. Never sample the single-consumer WAL/apply observers here.
    pub fn observe_store_memory(&self, sample: kvengine::limiter::store_guard::MemorySample) {
        let mut controller = self.lock_controller(diagnostics::Operation::Memory);
        let process = tikv_util::sys::memory_usage_over_throttling_level().is_some();
        controller
            .memory
            .observe(Some(sample), process, Instant::now());
        metrics::record_memory_source(controller.memory.guard.sample);
    }
    #[cfg(test)]
    pub fn new(
        limits: Limits,
        mode: Mode,
        detailed_diagnostics: bool,
        cost_model: CostModel,
        tenant_ceilings: &[TenantCeilingPolicy],
    ) -> Arc<Self> {
        Self::new_with_io(
            limits,
            mode,
            detailed_diagnostics,
            cost_model,
            tenant_ceilings,
            None,
            &[],
        )
    }

    pub fn new_with_io(
        limits: Limits,
        mode: Mode,
        detailed_diagnostics: bool,
        cost_model: CostModel,
        tenant_ceilings: &[TenantCeilingPolicy],
        io_config: Option<budget::Config>,
        trace_keyspaces: &[u32],
    ) -> Arc<Self> {
        let mut controller = Controller::new(limits, Instant::now());
        controller.set_trace_keyspaces(trace_keyspaces);
        controller.set_detailed_diagnostics(detailed_diagnostics, Instant::now());
        controller
            .set_cost_model(cost_model, Instant::now())
            .unwrap();
        controller.set_tenant_ceilings(tenant_ceilings, Instant::now());
        if let Some(config) = io_config {
            controller.set_io_budget(config, Instant::now());
        }
        controller.set_mode(mode, Instant::now());
        Arc::new(Self {
            controller: Mutex::new(controller),
            diagnostics: Mutex::new(metrics::Diagnostics::default()),
            detailed_diagnostics: AtomicBool::new(detailed_diagnostics),
            next_submission: AtomicU64::new(0),
            mode: AtomicU8::new(mode as u8),
            clock_origin: Instant::now(),
            notified_at: AtomicU64::new(u64::MAX),
            notify: Notify::new(),
        })
    }

    fn lock_controller(
        &self,
        operation: diagnostics::Operation,
    ) -> diagnostics::Guard<'_, Controller<Measured<T>>> {
        diagnostics::lock(
            &self.controller,
            operation,
            self.detailed_diagnostics_enabled(),
        )
    }

    fn wake(&self) {
        if self.detailed_diagnostics_enabled() {
            let elapsed = self
                .clock_origin
                .elapsed()
                .as_nanos()
                .min((u64::MAX - 1) as u128) as u64;
            let _ = self.notified_at.compare_exchange(
                u64::MAX,
                elapsed,
                Ordering::Relaxed,
                Ordering::Relaxed,
            );
        }
        self.notify.notify_one();
    }

    /// Observe the earliest coalesced notification when the notify branch
    /// resumes.
    pub fn record_notify_wakeup(&self) {
        let notified = self.notified_at.swap(u64::MAX, Ordering::Relaxed);
        if notified != u64::MAX && self.detailed_diagnostics_enabled() {
            let elapsed = self.clock_origin.elapsed().as_secs_f64() - notified as f64 / 1e9;
            diagnostics::record(diagnostics::Phase::Notify, elapsed.max(0.0));
        }
    }

    pub fn is_off(&self) -> bool {
        self.mode.load(Ordering::Acquire) == Mode::Off as u8
    }

    pub fn detailed_diagnostics_enabled(&self) -> bool {
        self.detailed_diagnostics.load(Ordering::Relaxed)
    }

    #[cfg(test)]
    pub fn cost_model(&self) -> CostModel {
        self.lock_controller(diagnostics::Operation::Config)
            .cost_model
    }

    /// Apply one online update atomically with submission. Cost overrides are
    /// only for calibration tests and must pass the controller's drain guard
    /// before either the mode or diagnostics switch is changed.
    pub fn update_config(
        &self,
        mode: Option<Mode>,
        key_cost: Option<u64>,
        request_cost: Option<u64>,
        detailed_diagnostics: Option<bool>,
    ) -> Result<(), &'static str> {
        let mut controller = self.lock_controller(diagnostics::Operation::Config);
        let cost_model = CostModel {
            key_cost: key_cost.unwrap_or(controller.cost_model.key_cost),
            request_cost: request_cost.unwrap_or(controller.cost_model.request_cost),
        };
        controller.set_cost_model(cost_model, Instant::now())?;
        if let Some(mode) = mode {
            controller.set_mode(mode, Instant::now());
        }
        if let Some(enabled) = detailed_diagnostics {
            if self.detailed_diagnostics.swap(enabled, Ordering::Relaxed) != enabled {
                controller.set_detailed_diagnostics(enabled, Instant::now());
                self.diagnostics.lock().pause();
            }
        }
        // Publish the fast-path hint under the same lock. Concurrent updates
        // must not leave Off visible after a newer Auto update has completed.
        self.mode.store(controller.mode as u8, Ordering::Release);
        drop(controller);
        self.wake();
        Ok(())
    }

    /// DryRun never rejects even an invalid estimate. Return false if Auto won
    /// the mode-change race, so the caller proceeds with real queue admission.
    pub fn observe_if_unenforced(&self, work: Work) -> bool {
        let mut controller = self.lock_controller(diagnostics::Operation::Observe);
        if controller.mode == Mode::Auto {
            return false;
        }
        if controller.mode == Mode::DryRun {
            if let Some(cost) = work.cost(controller.cost_model) {
                controller.observe(cost, Instant::now());
                metrics::OBSERVED_COST.inc_by(cost);
                if self.detailed_diagnostics.load(Ordering::Relaxed) {
                    metrics::record_work(work, metrics::WorkStage::DryRun);
                }
            } else {
                metrics::OUTCOMES
                    .with_label_values(&["invalid_estimate"])
                    .inc();
            }
        }
        true
    }

    /// Queues Auto traffic; Off and DryRun return it unchanged. A concurrent
    /// mode switch is resolved under the same lock as queue insertion.
    pub fn submit(
        self: &Arc<Self>,
        work: Work,
        memory: usize,
        deadline: Instant,
        payload: T,
    ) -> Option<Action<T>> {
        let now = Instant::now();
        let mut controller = self.lock_controller(diagnostics::Operation::Submit);
        let diagnostic_work = self
            .detailed_diagnostics
            .load(Ordering::Relaxed)
            .then_some(work);
        let mut decision = None;
        let mut submission = None;
        let action = match controller.mode {
            Mode::Off => Some(Action::Run(payload, None)),
            Mode::DryRun => {
                if let Some(cost) = work.cost(controller.cost_model) {
                    controller.observe(cost, now);
                    metrics::OBSERVED_COST.inc_by(cost);
                    if let Some(work) = diagnostic_work {
                        metrics::record_work(work, metrics::WorkStage::DryRun);
                    }
                } else {
                    metrics::OUTCOMES
                        .with_label_values(&["invalid_estimate"])
                        .inc();
                }
                Some(Action::Run(payload, None))
            }
            Mode::Auto => {
                let Some(cost) = work.cost(controller.cost_model) else {
                    return Some(Action::Reject(payload, Rejection::Memory));
                };
                if let Some(work) = diagnostic_work {
                    metrics::record_work(work, metrics::WorkStage::Offered);
                }
                let request = Request {
                    tenant: work.tenant,
                    cost,
                    memory: memory.saturating_add(
                        std::mem::size_of::<Measured<T>>() - std::mem::size_of::<T>(),
                    ),
                    deadline,
                };
                controller.memory_pressure = !(controller.io_budget.is_some()
                    && controller.memory.guard.enabled())
                    && tikv_util::sys::memory_usage_over_throttling_level().is_some();
                let measured = Measured {
                    payload,
                    enqueued_at: diagnostic_work.map(|_| Instant::now()),
                    diagnostic_work,
                    submission: diagnostic_work
                        .map_or(0, |_| self.next_submission.fetch_add(1, Ordering::Relaxed)),
                };
                submission = diagnostic_work.map(|_| measured.submission);
                match controller.enqueue(request, measured, now) {
                    Ok(()) => {
                        decision = controller.poll(now);
                        None
                    }
                    Err((measured, reason)) => Some(Action::Reject(measured.payload, reason)),
                }
            }
        };
        drop(controller);
        let action = action.or_else(|| decision.map(|decision| self.wrap(decision, submission)));
        self.wake();
        action
    }

    fn wrap(
        self: &Arc<Self>,
        decision: Decision<Measured<T>>,
        submission: Option<u64>,
    ) -> Action<T> {
        match decision {
            Decision::Run(measured, reservation) => {
                let granted_at = measured.enqueued_at.map(|_| Instant::now());
                metrics::ADMITTED_COST.inc_by(reservation.cost);
                if let Some(charge) = reservation.io_charge() {
                    metrics::record_lane_cost(reservation.tenant(), charge, false);
                }
                if let Some(work) = measured.diagnostic_work {
                    metrics::record_work(work, metrics::WorkStage::Admitted);
                    metrics::record_dispatch(work.tenant, submission == Some(measured.submission));
                    if let Some(trace) = &reservation.trace {
                        metrics::record_request_trace(
                            work,
                            measured.submission,
                            trace,
                            granted_at
                                .unwrap()
                                .duration_since(measured.enqueued_at.unwrap()),
                            granted_at.unwrap(),
                            "granted",
                        );
                    }
                }
                Action::Run(
                    measured.payload,
                    Some(Permit {
                        admission: self.clone(),
                        reservation: Some(reservation),
                        diagnostic_work: measured.diagnostic_work,
                        started: false,
                        queue_duration: measured
                            .enqueued_at
                            .zip(granted_at)
                            .map(|(a, b)| b.duration_since(a)),
                        granted_at,
                    }),
                )
            }
            Decision::Reject(measured, reason, trace) => {
                if let (Some(work), Some(trace)) = (measured.diagnostic_work, trace) {
                    metrics::record_request_trace(
                        work,
                        measured.submission,
                        &trace,
                        measured.enqueued_at.unwrap().elapsed(),
                        Instant::now(),
                        "rejected",
                    );
                }
                Action::Reject(measured.payload, reason)
            }
        }
    }

    pub fn poll(self: &Arc<Self>) -> Option<Action<T>> {
        let decision = {
            let mut controller = self.lock_controller(diagnostics::Operation::Poll);
            controller.memory_pressure = !(controller.io_budget.is_some()
                && controller.memory.guard.enabled())
                && tikv_util::sys::memory_usage_over_throttling_level().is_some();
            controller.poll(Instant::now())
        };
        decision.map(|decision| self.wrap(decision, None))
    }

    pub fn update_pressure(&self, observation: Observation) {
        let mut controller = self.lock_controller(diagnostics::Operation::Pressure);
        let now = Instant::now();
        let before = (controller.state, controller.rate);
        let process = tikv_util::sys::memory_usage_over_throttling_level().is_some();
        controller
            .memory
            .observe(observation.store_memory, process, now);
        // Only combined Store protection replaces the legacy process gate.
        // Disabling its enforcement must not silently remove that safeguard.
        controller.memory_pressure =
            !(controller.io_budget.is_some() && controller.memory.guard.enabled()) && process;
        let mut pressure = observation.pressure;
        pressure.store_lsm_ratio = observation.store_lsm_ratio;
        if controller.io_budget.is_some() {
            pressure.lsm.health = match observation.store_lsm_ratio {
                Some(ratio) if ratio >= 1.0 => Health::Pressured,
                Some(ratio) if ratio.is_finite() && ratio >= 0.0 => Health::Healthy,
                _ => Health::Unknown,
            };
        }
        if controller.io_budget.is_some() && controller.memory.active() {
            let guard = &controller.memory.guard;
            let sample = guard.sample.unwrap();
            pressure.store_lsm_ratio = Some(sample.bytes as f64 / sample.soft as f64);
            pressure.lsm.at = sample.at;
            pressure.lsm.generation = controller.memory.samples;
            pressure.lsm.health = if !guard.fresh(now) {
                Health::Unknown
            } else if guard.projected(now) >= sample.soft as f64 {
                Health::Pressured
            } else {
                Health::Healthy
            };
        }
        let detailed = self.detailed_diagnostics_enabled();
        let feedback_started = detailed.then(Instant::now);
        controller.update_feedback(pressure, observation.io, now);
        let feedback_elapsed = feedback_started.map(|started| started.elapsed());
        let metrics_started = detailed.then(Instant::now);
        controller.track_budget_backlog(now);
        metrics::record(&controller, pressure, now, detailed);
        metrics::record_io(&controller, observation.io, pressure.store_lsm_ratio, now);
        if detailed {
            self.diagnostics.lock().record(
                &controller,
                Observation {
                    pressure,
                    lsm_ratio: if controller.memory.active() && controller.io_budget.is_some() {
                        pressure.store_lsm_ratio
                    } else {
                        observation.lsm_ratio
                    },
                    store_lsm_ratio: pressure.store_lsm_ratio,
                    ..observation
                },
                before,
                now,
            );
        }
        let metrics_elapsed = metrics_started.map(|started| started.elapsed());
        let resource_window = controller.take_resource_window(now);
        let resource_limits = controller.resource_limits();
        drop(controller);
        if let Some(window) = resource_window {
            metrics::record_resource_window(window, resource_limits, now);
        }
        if let (Some(feedback), Some(metrics)) = (feedback_elapsed, metrics_elapsed) {
            diagnostics::record(diagnostics::Phase::Feedback, feedback.as_secs_f64());
            diagnostics::record(diagnostics::Phase::Metrics, metrics.as_secs_f64());
        }
    }

    /// Return the controller deadline and whether this wait has a measured
    /// backlog. Idle sample timers must not dilute queue wakeup diagnostics.
    pub fn next_wakeup(&self) -> (Instant, bool) {
        let controller = self.lock_controller(diagnostics::Operation::Wakeup);
        let measured_backlog =
            controller.pending_count() > 0 && self.detailed_diagnostics.load(Ordering::Relaxed);
        (controller.next_wakeup(Instant::now()), measured_backlog)
    }

    pub fn close(&self) {
        self.lock_controller(diagnostics::Operation::Close).close();
    }

    #[cfg(test)]
    pub fn usage(&self) -> (usize, usize, usize) {
        let c = self.lock_controller(diagnostics::Operation::Config);
        (c.pending_count(), c.inflight_count, c.active_tenants())
    }
}

/// Held by TaskContext through the final write completion, including pipelined
/// early responses. Drop releases resources exactly once; executed cost stays
/// charged. There is no refund from an Open permit into a later finite budget.
pub struct Permit<T> {
    admission: Arc<Admission<T>>,
    reservation: Option<Reservation>,
    diagnostic_work: Option<Work>,
    started: bool,
    queue_duration: Option<Duration>,
    granted_at: Option<Instant>,
}

impl<T> Permit<T> {
    fn tenant(&self) -> u32 {
        self.reservation.as_ref().unwrap().tenant()
    }

    /// Request-lifetime ownership survives Off/Auto switches. The scheduler
    /// must skip only this request's downstream Store byte limiter.
    pub fn owns_store_limiter(&self) -> bool {
        self.reservation.as_ref().unwrap().store_admitted
    }
    /// Queue timing begins after acquiring submit's controller lock; grant is
    /// observed immediately after the controller returns its decision. Neither
    /// interval is a pure token-wait or per-request runnable-time measurement.
    pub fn observe_dispatch(&self, metrics: &tracker::write_path::WritePathMetrics) {
        if let Some(duration) = self.queue_duration {
            metrics.observe(tracker::write_path::Stage::AdmissionQueue, duration);
        }
        if let Some(granted) = self.granted_at {
            metrics.observe(
                tracker::write_path::Stage::AdmissionDispatch,
                granted.elapsed(),
            );
        }
    }

    pub fn mark_started(&mut self) {
        self.started = true;
    }
}

impl<T> Drop for Permit<T> {
    fn drop(&mut self) {
        if !self.started {
            if let Some(work) = self.diagnostic_work {
                metrics::record_work(work, metrics::WorkStage::Canceled);
            }
        }
        let reservation = self.reservation.as_ref().unwrap();
        let measured_hold = reservation.trace.is_some();
        if !self.started {
            if let Some(charge) = reservation.io_charge() {
                metrics::record_lane_cost(reservation.tenant(), charge, true);
            }
        }
        self.admission
            .lock_controller(diagnostics::Operation::Complete)
            .complete(
                self.reservation.take().unwrap(),
                self.started,
                Instant::now(),
            );
        if measured_hold {
            metrics::record_permit_hold(
                self.diagnostic_work.unwrap(),
                self.granted_at.unwrap().elapsed(),
                self.started,
            );
        }
        self.admission.wake();
    }
}

/// Fast samples come from producer-owned batch lifetimes, so paused apply and
/// stalled WAL remain visible even when no work completes. LSM preserves the
/// engine collector's independent clock and generation.
#[derive(Default)]
pub struct Sampler {
    generation: u64,
    memory: Option<kvengine::limiter::store_guard::MemorySample>,
}

/// Values read exactly once from the producers on one sampler tick. Fast ages
/// are max(oldest outstanding age, completed peak since the previous sample),
/// not completion percentiles. An absent producer is not a healthy zero.
#[derive(Clone, Copy, Debug)]
pub struct Observation {
    pub store_memory: Option<kvengine::limiter::store_guard::MemorySample>,
    pub pressure: Pressure,
    pub wal: Option<kvengine::write_pressure::WorkSample>,
    pub apply: Option<kvengine::write_pressure::WorkSample>,
    pub lsm_ratio: Option<f64>,
    pub store_lsm_ratio: Option<f64>,
    pub io: Option<kvengine::write_pressure::RaftIoSample>,
}

impl Sampler {
    pub fn new() -> Self {
        Self {
            generation: 0,
            memory: None,
        }
    }

    pub fn sample(&mut self, engine: Option<&kvengine::Engine>) -> Observation {
        let now = Instant::now();
        if let Some(engine) = engine {
            if self.memory.is_none_or(|s| {
                now.saturating_duration_since(s.at)
                    >= kvengine::limiter::store_guard::SAMPLE_INTERVAL
            }) {
                self.memory = Some(engine.store_memory_sample());
            }
        }
        let mut observation = self.sample_at(engine.map(|engine| &engine.write_pressure), now);
        observation.store_memory = self.memory;
        observation
    }

    fn sample_at(
        &mut self,
        source: Option<&kvengine::write_pressure::WritePressure>,
        now: Instant,
    ) -> Observation {
        self.generation += 1;
        let unknown = Sample {
            generation: self.generation,
            at: now,
            health: Health::Unknown,
        };
        let mut observation = Observation {
            store_memory: None,
            pressure: Pressure {
                store_lsm_ratio: None,
                wal: unknown,
                apply: unknown,
                lsm: Sample {
                    generation: 0,
                    ..unknown
                },
            },
            wal: None,
            apply: None,
            lsm_ratio: None,
            store_lsm_ratio: None,
            io: None,
        };
        let Some(source) = source.filter(|source| source.is_supported()) else {
            return observation;
        };
        let health = |age, threshold| {
            if age >= threshold {
                Health::Pressured
            } else {
                Health::Healthy
            }
        };
        observation.io = Some(source.raft_io.sample(now));
        let wal = source.wal.sample(now);
        let apply = source.apply.sample(now);
        observation.wal = Some(wal);
        observation.apply = Some(apply);
        // Initial latency guardrails, independent of instance throughput/SKU.
        observation.pressure.wal.health = if wal.elapsed > controller::SAMPLE_INTERVAL * 5 {
            // Do not classify a long unsampled interval as fresh utilization.
            Health::Unknown
        } else {
            controller::wal_health(wal.pressure_peak, wal.busy_ratio())
        };
        observation.pressure.apply.health = health(apply.peak, Duration::from_millis(100));
        if let Some(lsm) = source.lsm() {
            observation.lsm_ratio = lsm.ratio;
            observation.store_lsm_ratio = lsm.store_ratio;
            observation.pressure.lsm = Sample {
                generation: lsm.generation,
                at: lsm.observed_at,
                health: match lsm.ratio {
                    Some(ratio) if ratio.is_finite() && ratio >= 0.0 => {
                        if ratio >= 1.0 {
                            Health::Pressured
                        } else {
                            Health::Healthy
                        }
                    }
                    _ => Health::Unknown,
                },
            };
        }
        observation
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn limits() -> Limits {
        Limits {
            pending_bytes: 100_000,
            tenant_pending_bytes: 30_000,
            inflight_bytes: 50_000,
            inflight_count: 8,
        }
    }

    fn work() -> Work {
        Work {
            tenant: 1,
            bytes: 100,
            keys: 2,
            txn_file: false,
            command: crate::storage::metrics::CommandKind::prewrite,
        }
    }

    fn submit(admission: &Arc<Admission<u64>>, payload: u64) -> Option<Action<u64>> {
        admission.submit(
            work(),
            100,
            Instant::now() + Duration::from_secs(5),
            payload,
        )
    }

    #[test]
    fn test_allowlisted_permit_hold_is_published_only_after_true_completion() {
        let admission = Admission::new_with_io(
            limits(),
            Mode::Auto,
            true,
            CostModel::default(),
            &[],
            None,
            &[101],
        );
        let work = Work {
            tenant: 101,
            ..work()
        };
        let Some(Action::Run(1, Some(mut permit))) =
            admission.submit(work, 100, Instant::now() + Duration::from_secs(1), 1)
        else {
            panic!("bootstrap grant");
        };
        let samples = || metrics::permit_hold_samples(work, true);
        let before = samples();
        permit.mark_started();
        admission
            .update_config(Some(Mode::Off), None, None, Some(false))
            .unwrap();
        assert_eq!(admission.usage().1, 1);
        assert_eq!(samples(), before);
        drop(permit);
        assert_eq!(admission.usage().1, 0);
        assert_eq!(samples(), before + 1);
    }

    #[test]
    fn test_permit_holds_inflight_until_true_completion_and_survives_mode_switch() {
        let admission = Admission::new(limits(), Mode::Auto, false, CostModel::default(), &[]);
        let Some(Action::Run(1, Some(mut permit))) = submit(&admission, 1) else {
            panic!("first bootstrap probe must run");
        };
        permit.mark_started();
        assert_eq!(admission.usage(), (0, 1, 1));
        assert!(submit(&admission, 2).is_none());
        // An early RPC response does not drop the permit owned by TaskContext.
        assert_eq!(admission.usage(), (1, 1, 1));
        admission
            .update_config(Some(Mode::Off), None, None, None)
            .unwrap();
        assert!(matches!(
            admission.poll(),
            Some(Action::Reject(2, Rejection::ModeChange))
        ));
        assert_eq!(admission.usage(), (0, 1, 1));
        drop(permit);
        assert_eq!(admission.usage(), (0, 0, 0));
    }

    #[test]
    fn test_dryrun_keeps_no_queue_or_tenant_state_and_never_rejects_estimates() {
        let admission =
            Admission::<u64>::new(limits(), Mode::DryRun, false, CostModel::default(), &[]);
        let invalid = Work {
            bytes: usize::MAX,
            ..work()
        };
        assert!(admission.observe_if_unenforced(invalid));
        let mut work = work();
        for i in 0..1000 {
            work.tenant = i;
            assert!(matches!(
                admission.submit(work, usize::MAX, Instant::now(), i as u64),
                Some(Action::Run(_, None))
            ));
        }
        assert_eq!(admission.usage(), (0, 0, 0));
        admission
            .update_config(Some(Mode::Auto), None, None, None)
            .unwrap();
        assert!(!admission.observe_if_unenforced(work));
        assert!(matches!(
            admission.submit(invalid, 100, Instant::now(), 0),
            Some(Action::Reject(_, Rejection::Memory))
        ));
    }

    #[test]
    fn test_cost_update_reaches_dryrun_and_auto_without_partial_changes() {
        let admission =
            Admission::<u64>::new(limits(), Mode::DryRun, false, CostModel::default(), &[]);
        let custom = CostModel {
            key_cost: 64,
            request_cost: 256,
        };
        admission
            .update_config(None, Some(custom.key_cost), Some(custom.request_cost), None)
            .unwrap();
        assert!(admission.observe_if_unenforced(work()));
        assert_eq!(admission.controller.lock().recent_rate(), None);
        // DryRun observes a cost window without creating reservations.
        assert!(matches!(submit(&admission, 0), Some(Action::Run(0, None))));
        admission
            .update_config(Some(Mode::Auto), None, None, None)
            .unwrap();
        let Some(Action::Run(1, Some(permit))) = submit(&admission, 1) else {
            panic!("probe")
        };
        assert_eq!(
            permit.reservation.as_ref().unwrap().cost,
            work().cost(custom).unwrap()
        );
        // A rejected combined update must not switch mode or diagnostics.
        assert!(
            admission
                .update_config(Some(Mode::Off), Some(512), None, Some(true))
                .is_err()
        );
        assert!(!admission.is_off());
        assert_eq!(admission.controller.lock().mode, Mode::Auto);
        assert_eq!(admission.cost_model(), custom);
        assert!(!admission.detailed_diagnostics_enabled());
        drop(permit);
        admission
            .update_config(Some(Mode::Off), None, None, None)
            .unwrap();
        assert!(admission.is_off());
        admission
            .update_config(None, Some(512), None, None)
            .unwrap();
        assert_eq!(admission.cost_model().key_cost, 512);
        assert_eq!(admission.cost_model().request_cost, custom.request_cost);
    }

    #[test]
    fn test_missing_engine_is_unknown_in_every_domain() {
        let observation = Sampler::new().sample(None);
        assert!(observation.wal.is_none());
        assert!(observation.apply.is_none());
        assert!(observation.lsm_ratio.is_none());
        let sample = observation.pressure;
        assert_eq!(sample.wal.health, Health::Unknown);
        assert_eq!(sample.apply.health, Health::Unknown);
        assert_eq!(sample.lsm.health, Health::Unknown);
        assert_eq!(sample.lsm.generation, 0);
    }

    #[test]
    fn test_sampler_rejects_long_wal_window_without_losing_stalled_work() {
        let source = kvengine::write_pressure::WritePressure::default();
        source.attach_raftstore();
        let _ticket = source.wal.start();
        let mut sampler = Sampler::new();
        let now = Instant::now() + Duration::from_secs(1);
        let first = sampler.sample_at(Some(&source), now);
        assert_eq!(first.pressure.wal.health, Health::Unknown);
        assert!(first.wal.unwrap().peak >= Duration::from_secs(1));
        let second = sampler.sample_at(Some(&source), now + controller::SAMPLE_INTERVAL);
        assert_eq!(second.pressure.wal.health, Health::Pressured);
        assert_eq!(second.wal.unwrap().busy_ratio(), Some(1.0));
    }

    #[test]
    fn test_sampler_excludes_wal_batching_but_not_oversleep_or_apply() {
        let source = kvengine::write_pressure::WritePressure::default();
        source.attach_raftstore();
        let mut sampler = Sampler::new();
        // Advance the observers' monotonic clocks so producer timestamps are
        // clamped to this deterministic baseline, without real thread sleeps.
        let base = Instant::now() + Duration::from_secs(3600);
        sampler.sample_at(Some(&source), base);
        source.wal.record_batching_pause(Duration::from_millis(50));
        let _wal = source.wal.start();
        let _apply = source.apply.start();
        let first = sampler.sample_at(Some(&source), base + Duration::from_millis(25));
        let wal = first.wal.unwrap();
        assert_eq!(wal.peak, Duration::from_millis(25));
        assert_eq!(wal.pressure_peak, Duration::ZERO);
        assert_eq!(wal.busy_ratio(), Some(1.0));
        assert_eq!(first.pressure.wal.health, Health::Healthy);
        assert_eq!(first.apply.unwrap().peak, Duration::from_millis(25));

        let second = sampler.sample_at(Some(&source), base + Duration::from_millis(150));
        assert_eq!(second.wal.unwrap().peak, Duration::from_millis(150));
        assert_eq!(
            second.wal.unwrap().pressure_peak,
            Duration::from_millis(100)
        );
        assert_eq!(second.pressure.wal.health, Health::Pressured);
        assert_eq!(second.apply.unwrap().peak, Duration::from_millis(150));
        assert_eq!(second.pressure.apply.health, Health::Pressured);
    }

    #[test]
    fn test_batching_at_full_busy_does_not_cut_but_persist_stall_still_does() {
        let source = kvengine::write_pressure::WritePressure::default();
        source.attach_raftstore();
        let mut sampler = Sampler::new();
        let base = Instant::now() + Duration::from_secs(3600);
        sampler.sample_at(Some(&source), base);
        let mut c = Controller::<()>::new(limits(), base);
        c.set_mode(Mode::Auto, base);
        c.state = controller::State::Regulated;
        c.rate = Some(100_000.0);
        // One queued batch per 50 ms batching cycle: raw lifetime and busy
        // alone reproduce the false pressure of the cluster regression.
        for i in 1..=120 {
            source.wal.record_batching_pause(Duration::from_millis(50));
            let ticket = source.wal.start();
            let at = base + Duration::from_millis(50 * i);
            let mut observation = sampler.sample_at(Some(&source), at);
            let wal = observation.wal.unwrap();
            assert_eq!(wal.peak, Duration::from_millis(50));
            assert_eq!(wal.pressure_peak, Duration::ZERO);
            assert_eq!(wal.busy_ratio(), Some(1.0));
            assert_eq!(observation.pressure.wal.health, Health::Healthy);
            // Isolate the WAL pipeline with fresh, healthy other domains.
            observation.pressure.lsm = observation.pressure.apply;
            c.update_pressure(observation.pressure, at);
            assert!(c.rate.is_none_or(|rate| rate >= 100_000.0));
            drop(ticket);
        }

        let start = base + Duration::from_secs(6);
        let mut c = Controller::<()>::new(limits(), start);
        c.set_mode(Mode::Auto, start);
        c.state = controller::State::Regulated;
        c.rate = Some(100_000.0);
        source.wal.record_batching_pause(Duration::from_millis(50));
        let _stalled = source.wal.start();
        for i in 1..=60 {
            let at = start + controller::SAMPLE_INTERVAL * i;
            let mut observation = sampler.sample_at(Some(&source), at);
            assert_eq!(observation.pressure.wal.health, Health::Pressured);
            observation.pressure.lsm = observation.pressure.apply;
            c.update_pressure(observation.pressure, at);
        }
        assert!(c.rate.unwrap() < 10_000.0);
        assert_eq!(c.reason, "wal");
    }

    #[test]
    fn test_sampler_preserves_raw_values_and_independent_source_clocks() {
        let source = kvengine::write_pressure::WritePressure::default();
        let mut sampler = Sampler::new();
        assert!(
            sampler
                .sample_at(Some(&source), Instant::now())
                .wal
                .is_none()
        );
        source.attach_raftstore();
        source.record_lsm(Some(1.5));
        let lsm = source.lsm().unwrap();
        let ticket = source.wal.start();
        let now = Instant::now() + Duration::from_millis(25);
        let first = sampler.sample_at(Some(&source), now);
        let wal = first.wal.unwrap();
        assert_eq!(wal.pending, 1);
        assert!(wal.peak >= Duration::from_millis(25));
        assert_eq!(first.pressure.wal.health, Health::Pressured);
        assert_eq!(first.apply.unwrap().pending, 0);
        assert_eq!(first.apply.unwrap().peak, Duration::ZERO);
        assert_eq!(first.lsm_ratio, Some(1.5));
        let second = sampler.sample_at(Some(&source), now + Duration::from_millis(100));
        assert_eq!(
            second.pressure.wal.generation,
            first.pressure.wal.generation + 1
        );
        assert_eq!(second.pressure.lsm.generation, lsm.generation);
        assert_eq!(second.pressure.lsm.at, lsm.observed_at);
        drop(ticket);
        assert_eq!(
            sampler
                .sample_at(Some(&source), now + Duration::from_millis(200))
                .wal
                .unwrap()
                .pending,
            0
        );
    }

    #[test]
    fn test_grant_retains_exact_work_until_unstarted_cancellation() {
        let admission = Admission::new(limits(), Mode::Auto, true, CostModel::default(), &[]);
        let work = Work {
            tenant: 2,
            bytes: 4096,
            keys: 0,
            txn_file: true,
            command: crate::storage::metrics::CommandKind::prewrite,
        };
        let Some(Action::Run(1, Some(permit))) =
            admission.submit(work, 100, Instant::now() + Duration::from_secs(1), 1)
        else {
            panic!("bootstrap grant");
        };
        assert_eq!(
            permit.reservation.as_ref().unwrap().cost,
            work.cost(CostModel::default()).unwrap()
        );
        let measured = permit.diagnostic_work.unwrap();
        assert_eq!(measured.bytes, work.bytes);
        assert_eq!(measured.keys, 0);
        assert!(measured.txn_file);
        assert!(!permit.started);
        drop(permit);
        assert_eq!(admission.usage(), (0, 0, 0));
    }

    #[test]
    fn test_diagnostics_toggle_preserves_controller_and_request_cohorts() {
        let mut limits = limits();
        limits.inflight_count = 1;
        let admission = Admission::new(limits, Mode::Auto, false, CostModel::default(), &[]);
        admission.controller.lock().state = controller::State::Open;
        let Some(Action::Run(1, Some(permit))) = submit(&admission, 1) else {
            panic!("bootstrap grant");
        };
        assert!(permit.diagnostic_work.is_none());
        assert!(submit(&admission, 2).is_none());
        let state = {
            let c = admission.controller.lock();
            (c.mode, c.state, c.rate, c.tokens)
        };
        admission
            .update_config(None, None, None, Some(true))
            .unwrap();
        {
            let c = admission.controller.lock();
            assert_eq!((c.mode, c.state, c.rate, c.tokens), state);
        }
        assert_eq!(admission.usage(), (1, 1, 1));
        drop(permit);
        let Some(Action::Run(2, Some(permit))) = admission.poll() else {
            panic!("queued unmeasured request must keep its cohort");
        };
        assert!(permit.diagnostic_work.is_none());
        assert!(submit(&admission, 3).is_none());
        admission
            .update_config(None, None, None, Some(false))
            .unwrap();
        drop(permit);
        let Some(Action::Run(3, Some(permit))) = admission.poll() else {
            panic!("queued measured request must keep its cohort");
        };
        assert!(permit.diagnostic_work.is_some());
        assert!(!permit.started);
        drop(permit);
        let Some(Action::Run(4, Some(permit))) = submit(&admission, 4) else {
            panic!("new request after disabling diagnostics");
        };
        assert!(permit.diagnostic_work.is_none());
        drop(permit);
        assert_eq!(admission.usage(), (0, 0, 0));
    }
}
