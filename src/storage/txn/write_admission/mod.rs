// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Store-local admission before scheduler latches. The controller owns no
//! scheduler references and never executes callbacks while holding its lock.

pub(super) mod controller;
mod metrics;

use std::{
    sync::{
        Arc,
        atomic::{AtomicU8, Ordering},
    },
    time::{Duration, Instant},
};

use parking_lot::Mutex;
use tokio::sync::Notify;

use self::controller::{
    Action as Decision, Controller, Health, Limits, Pressure, Request, Reservation, Sample,
};
pub use self::{
    controller::{Mode, Rejection},
    metrics::outcome,
};

pub enum Action<T> {
    Run(T, Option<Permit<T>>),
    Reject(T, Rejection),
}

/// Shared state of one scheduler. Pending payloads must not own this scheduler.
pub struct Admission<T> {
    controller: Mutex<Controller<T>>,
    mode: AtomicU8,
    pub notify: Notify,
}

impl<T> Admission<T> {
    pub fn new(limits: Limits, mode: Mode) -> Arc<Self> {
        let mut controller = Controller::new(limits, Instant::now());
        controller.set_mode(mode, Instant::now());
        Arc::new(Self {
            controller: Mutex::new(controller),
            mode: AtomicU8::new(mode as u8),
            notify: Notify::new(),
        })
    }

    pub fn is_off(&self) -> bool {
        self.mode.load(Ordering::Acquire) == Mode::Off as u8
    }

    pub fn set_mode(&self, mode: Mode) {
        let mut controller = self.controller.lock();
        controller.set_mode(mode, Instant::now());
        // Publish the fast-path hint under the same lock. Concurrent updates
        // must not leave Off visible after a newer Auto update has completed.
        self.mode.store(mode as u8, Ordering::Release);
        drop(controller);
        self.notify.notify_one();
    }

    /// DryRun never rejects even an invalid estimate. Return false if Auto won
    /// the mode-change race, so the caller proceeds with real queue admission.
    pub fn observe_if_unenforced(&self, cost: Option<u64>) -> bool {
        let mut controller = self.controller.lock();
        if controller.mode == Mode::Auto {
            return false;
        }
        if controller.mode == Mode::DryRun {
            if let Some(cost) = cost {
                controller.observe(cost, Instant::now());
                metrics::OBSERVED_COST.inc_by(cost);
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
    pub fn submit(self: &Arc<Self>, request: Request, payload: T) -> Option<Action<T>> {
        let now = Instant::now();
        let mut controller = self.controller.lock();
        let action = match controller.mode {
            Mode::Off => Some(Action::Run(payload, None)),
            Mode::DryRun => {
                controller.observe(request.cost, now);
                metrics::OBSERVED_COST.inc_by(request.cost);
                Some(Action::Run(payload, None))
            }
            Mode::Auto => {
                controller.memory_pressure =
                    tikv_util::sys::memory_usage_over_throttling_level().is_some();
                match controller.enqueue(request, payload, now) {
                    Ok(()) => controller.poll(now).map(|decision| self.wrap(decision)),
                    Err((payload, reason)) => Some(Action::Reject(payload, reason)),
                }
            }
        };
        drop(controller);
        self.notify.notify_one();
        action
    }

    fn wrap(self: &Arc<Self>, decision: Decision<T>) -> Action<T> {
        match decision {
            Decision::Run(payload, reservation) => {
                metrics::ADMITTED_COST.inc_by(reservation.cost);
                Action::Run(
                    payload,
                    Some(Permit {
                        admission: self.clone(),
                        reservation: Some(reservation),
                        started: false,
                    }),
                )
            }
            Decision::Reject(payload, reason) => Action::Reject(payload, reason),
        }
    }

    pub fn poll(self: &Arc<Self>) -> Option<Action<T>> {
        let decision = {
            let mut controller = self.controller.lock();
            controller.memory_pressure =
                tikv_util::sys::memory_usage_over_throttling_level().is_some();
            controller.poll(Instant::now())
        };
        decision.map(|decision| self.wrap(decision))
    }

    pub fn update_pressure(&self, pressure: Pressure) {
        let mut controller = self.controller.lock();
        controller.memory_pressure = tikv_util::sys::memory_usage_over_throttling_level().is_some();
        controller.update_pressure(pressure, Instant::now());
        metrics::record(&controller, pressure);
    }

    pub fn next_wakeup(&self) -> Instant {
        self.controller.lock().next_wakeup(Instant::now())
    }

    pub fn close(&self) {
        self.controller.lock().close();
    }

    #[cfg(test)]
    pub fn usage(&self) -> (usize, usize, usize) {
        let c = self.controller.lock();
        (c.pending_count(), c.inflight_count, c.active_tenants())
    }
}

/// Held by TaskContext through the final write completion, including pipelined
/// early responses. Drop releases resources exactly once; executed cost stays
/// charged. There is no refund from an Open permit into a later finite budget.
pub struct Permit<T> {
    admission: Arc<Admission<T>>,
    reservation: Option<Reservation>,
    started: bool,
}

impl<T> Permit<T> {
    pub fn mark_started(&mut self) {
        self.started = true;
    }
}

impl<T> Drop for Permit<T> {
    fn drop(&mut self) {
        self.admission.controller.lock().complete(
            self.reservation.take().unwrap(),
            self.started,
            Instant::now(),
        );
        self.admission.notify.notify_one();
    }
}

/// Fast samples come from producer-owned batch lifetimes, so paused apply and
/// stalled WAL remain visible even when no work completes. LSM preserves the
/// engine collector's independent clock and generation.
#[derive(Default)]
pub struct Sampler {
    generation: u64,
}

impl Sampler {
    pub fn new() -> Self {
        Self { generation: 0 }
    }

    pub fn sample(&mut self, engine: Option<&kvengine::Engine>) -> Pressure {
        self.generation += 1;
        let now = Instant::now();
        let unknown = Sample {
            generation: self.generation,
            at: now,
            health: Health::Unknown,
        };
        let mut pressure = Pressure {
            wal: unknown,
            apply: unknown,
            lsm: Sample {
                generation: 0,
                ..unknown
            },
        };
        let Some(engine) = engine.filter(|engine| engine.write_pressure.is_supported()) else {
            return pressure;
        };
        let health = |age, threshold| {
            if age >= threshold {
                Health::Pressured
            } else {
                Health::Healthy
            }
        };
        let (_, wal_age) = engine.write_pressure.wal.sample(now);
        let (_, apply_age) = engine.write_pressure.apply.sample(now);
        // Initial latency guardrails, independent of instance throughput/SKU.
        pressure.wal.health = health(wal_age, Duration::from_millis(20));
        pressure.apply.health = health(apply_age, Duration::from_millis(100));
        if let Some(lsm) = engine.write_pressure.lsm() {
            pressure.lsm = Sample {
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
        pressure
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

    fn request() -> Request {
        Request {
            tenant: 1,
            cost: 100,
            memory: 100,
            deadline: Instant::now() + Duration::from_secs(5),
        }
    }

    #[test]
    fn test_permit_holds_inflight_until_true_completion_and_survives_mode_switch() {
        let admission = Admission::new(limits(), Mode::Auto);
        let Some(Action::Run(1, Some(mut permit))) = admission.submit(request(), 1) else {
            panic!("first bootstrap probe must run");
        };
        permit.mark_started();
        assert_eq!(admission.usage(), (0, 1, 1));
        assert!(admission.submit(request(), 2).is_none());
        // An early RPC response does not drop the permit owned by TaskContext.
        assert_eq!(admission.usage(), (1, 1, 1));
        admission.set_mode(Mode::Off);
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
        let admission = Admission::<u64>::new(limits(), Mode::DryRun);
        assert!(admission.observe_if_unenforced(None));
        let mut request = request();
        request.memory = usize::MAX;
        request.deadline = Instant::now();
        for i in 0..1000 {
            request.tenant = i;
            assert!(matches!(
                admission.submit(request, i as u64),
                Some(Action::Run(_, None))
            ));
        }
        assert_eq!(admission.usage(), (0, 0, 0));
        admission.set_mode(Mode::Auto);
        assert!(!admission.observe_if_unenforced(Some(100)));
    }

    #[test]
    fn test_missing_engine_is_unknown_in_every_domain() {
        let sample = Sampler::new().sample(None);
        assert_eq!(sample.wal.health, Health::Unknown);
        assert_eq!(sample.apply.health, Health::Unknown);
        assert_eq!(sample.lsm.health, Health::Unknown);
        assert_eq!(sample.lsm.generation, 0);
    }
}
