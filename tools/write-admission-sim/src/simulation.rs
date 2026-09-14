// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Deterministic service model around the unmodified production controller.
//! Time is integer microseconds; no engine, network, disk or real CPU is used.

use std::{
    collections::{BTreeMap, VecDeque},
    time::{Duration, Instant},
};

use serde::Serialize;

use crate::{
    config::{Config, Domain, Signal},
    controller::{
        self, Action, Controller, CostModel, Health, Limits, Mode, Pressure, Request, Reservation,
        Sample,
    },
};

#[derive(Default)]
struct Tracker {
    pending: BTreeMap<usize, u64>,
    peak: u64,
    pressure_peak: u64,
    busy_us: u64,
    pause: Option<(u64, u64)>,
}

impl Tracker {
    fn pressure_age(&self, start: u64, end: u64) -> u64 {
        let overlap = self
            .pause
            .map_or(0, |(a, b)| end.min(b).saturating_sub(start.max(a)));
        end - start - overlap
    }

    fn finish(&mut self, id: usize, now: u64) {
        let start = self.pending.remove(&id).unwrap();
        self.peak = self.peak.max(now - start);
        self.pressure_peak = self.pressure_peak.max(self.pressure_age(start, now));
    }

    fn sample(&mut self, now: u64, elapsed: u64) -> (u64, u64, f64) {
        if let Some(start) = self.pending.values().min() {
            self.peak = self.peak.max(now - start);
            self.pressure_peak = self.pressure_peak.max(self.pressure_age(*start, now));
        }
        let result = (
            self.peak,
            self.pressure_peak,
            self.busy_us as f64 / elapsed.max(1) as f64,
        );
        self.peak = 0;
        self.pressure_peak = 0;
        self.busy_us = 0;
        result
    }
}

/// Lifecycle accounting includes rejected, suppressed and unfinished work;
/// cost/byte totals use wide integers to avoid overflow in cost-model sweeps.
#[derive(Clone, Default, Serialize)]
pub struct Counts {
    pub offered: u64,
    pub submitted: u64,
    pub suppressed: u64,
    pub admitted: u64,
    pub completed: u64,
    pub rejected: u64,
    pub unfinished: u64,
    pub admitted_cost: u128,
    pub completed_bytes: u128,
}

struct Job {
    tenant: usize,
    offered: u64,
    admitted: Option<u64>,
    scheduler_queued: u64,
    scheduler_started: u64,
    wal_queued: u64,
    wal_started: u64,
    apply_queued: u64,
    apply_started: u64,
    applied: u64,
    completed: Option<u64>,
    rejected: Option<String>,
    reservation: Option<Reservation>,
}

enum Event {
    Offer(usize, u64),
    FlowRetry(usize),
    SchedulerDone(usize),
    WalStart,
    WalDone(Vec<usize>),
    ApplyDone(usize),
    Response(usize),
    Sample,
    Report,
    Boundary,
}

/// Periodic model observations, distinct from the controller's transitions.
#[derive(Clone, Serialize)]
pub struct Point {
    pub time_ms: f64,
    pub state: String,
    pub rate: Option<f64>,
    pub tokens: f64,
    pub pending: usize,
    pub inflight: usize,
    pub active_keyspaces: usize,
    pub scheduler_queue: usize,
    pub wal_pending: usize,
    pub apply_pending: usize,
    pub wal_age_ms: f64,
    pub wal_pressure_age_ms: f64,
    pub wal_busy_ratio: f64,
    pub apply_age_ms: f64,
    pub lsm_live_ratio: f64,
    pub lsm_sample_ratio: f64,
    pub lsm_generation: u64,
    pub lsm_sample_age_ms: f64,
    pub source_health: [String; 3],
    pub fast_sample_age_ms: [f64; 2],
    pub memory_pressure: bool,
    pub admitted_total: u64,
}

/// Every state or budget change, not only state at report interval boundaries.
#[derive(Serialize)]
pub struct Transition {
    pub time_ms: f64,
    pub state: String,
    pub reason: String,
    pub previous_rate: Option<f64>,
    pub rate: Option<f64>,
    pub recent_admitted_cost_rate: Option<f64>,
    pub tokens: f64,
}

/// Times form an actual ordered timeline in the synthetic model.
#[derive(Serialize)]
pub struct Trace {
    pub tenant: String,
    pub offered_ms: f64,
    pub admitted_ms: f64,
    pub scheduler_queued_ms: f64,
    pub scheduler_started_ms: f64,
    pub wal_queued_ms: f64,
    pub wal_started_ms: f64,
    pub apply_queued_ms: f64,
    pub apply_started_ms: f64,
    pub applied_ms: f64,
    pub completed_ms: f64,
}

/// Exact nearest-rank sample quantiles; absent samples are not zero latency.
#[derive(Serialize)]
pub struct Latency {
    pub samples: usize,
    pub mean_ms: Option<f64>,
    pub p50_ms: Option<f64>,
    pub p99_ms: Option<f64>,
}

impl Latency {
    fn from(mut values: Vec<u64>) -> Self {
        values.sort_unstable();
        let percentile = |p: f64| {
            (!values.is_empty()).then(|| {
                values[((values.len() as f64 * p).ceil() as usize).saturating_sub(1)] as f64
                    / 1_000.0
            })
        };
        Self {
            samples: values.len(),
            mean_ms: (!values.is_empty()).then(|| {
                values.iter().map(|v| *v as f64).sum::<f64>() / values.len() as f64 / 1_000.0
            }),
            p50_ms: percentile(0.5),
            p99_ms: percentile(0.99),
        }
    }
}

/// Completion-cohort latency and stage waits for one tenant in one window.
#[derive(Serialize)]
pub struct TenantWindow {
    pub tenant: String,
    pub completed: usize,
    pub completed_qps: f64,
    pub latency: Latency,
    pub admission_wait: Latency,
    pub flow_wait: Latency,
    pub scheduler_queue_wait: Latency,
    pub wal_wait_and_service: Latency,
    pub apply_wait_and_service: Latency,
}

/// A half-open virtual-time reporting window, assigned by completion time.
#[derive(Serialize)]
pub struct Window {
    pub start_ms: f64,
    pub end_ms: f64,
    pub tenants: Vec<TenantWindow>,
}

/// One mode's full result, including drain status and unfiltered transitions.
#[derive(Serialize)]
pub struct Run {
    pub mode: String,
    pub elapsed_virtual_ms: f64,
    pub event_count: u64,
    pub fully_drained: bool,
    pub requests_drained_at_ms: Option<f64>,
    pub cooldown_completed: bool,
    pub counts: Vec<(String, Counts)>,
    pub rejection_reasons: BTreeMap<String, u64>,
    pub final_memtable_bytes: f64,
    pub final_l0_bytes: f64,
    pub phases: Vec<Window>,
    pub windows: Vec<Window>,
    pub pressure: Vec<Point>,
    pub transitions: Vec<Transition>,
    pub slow_requests: Vec<Trace>,
}

struct Simulation<'a> {
    config: &'a Config,
    base: Instant,
    now: u64,
    stop: u64,
    events: BTreeMap<(u64, u64), Event>,
    sequence: u64,
    event_count: u64,
    controller: Controller<usize>,
    jobs: Vec<Job>,
    counts: Vec<Counts>,
    outstanding: Vec<usize>,
    scheduler: VecDeque<usize>,
    scheduler_running: usize,
    wal: VecDeque<usize>,
    wal_running: bool,
    apply: VecDeque<usize>,
    apply_running: usize,
    trackers: [Tracker; 2],
    memtable: Vec<f64>,
    l0: f64,
    lsm: Sample,
    fast_samples: [Sample; 2],
    lsm_ratio: f64,
    last_sample: u64,
    observation: (u64, u64, f64, u64),
    health: [Health; 3],
    points: Vec<Point>,
    transitions: Vec<Transition>,
    drained_at: Option<u64>,
}

impl<'a> Simulation<'a> {
    fn new(config: &'a Config, mode: Mode) -> Self {
        let base = Instant::now();
        let mut controller = Controller::new(
            Limits {
                pending_bytes: config.pending_bytes,
                tenant_pending_bytes: config.tenant_pending_bytes,
                inflight_bytes: config.inflight_bytes,
                inflight_count: config.inflight_count,
            },
            base,
        );
        controller
            .set_cost_model(
                CostModel {
                    key_cost: config.key_cost,
                    request_cost: config.request_cost,
                },
                base,
            )
            .unwrap();
        controller.set_mode(mode, base);
        let n = config.tenants.len();
        Self {
            config,
            base,
            now: 0,
            stop: (config.duration_ms + config.drain_ms) * 1_000,
            events: BTreeMap::new(),
            sequence: 0,
            event_count: 0,
            controller,
            jobs: Vec::new(),
            counts: vec![Counts::default(); n],
            outstanding: vec![0; n],
            scheduler: VecDeque::new(),
            scheduler_running: 0,
            wal: VecDeque::new(),
            wal_running: false,
            apply: VecDeque::new(),
            apply_running: 0,
            trackers: [Tracker::default(), Tracker::default()],
            memtable: vec![0.0; n],
            l0: 0.0,
            lsm: Sample {
                generation: 0,
                at: base,
                health: Health::Healthy,
            },
            lsm_ratio: 0.0,
            fast_samples: [Sample {
                generation: 0,
                at: base,
                health: Health::Healthy,
            }; 2],
            last_sample: 0,
            observation: (0, 0, 0.0, 0),
            health: [Health::Healthy; 3],
            points: Vec::new(),
            transitions: Vec::new(),
            drained_at: None,
        }
    }

    fn instant(&self) -> Instant {
        self.base + Duration::from_micros(self.now)
    }

    fn schedule(&mut self, at: u64, event: Event) {
        assert!(at >= self.now);
        if at <= self.stop {
            self.sequence += 1;
            self.events.insert((at, self.sequence), event);
        }
    }

    fn fault_active(&self) -> bool {
        self.now >= self.config.fault.start_ms * 1_000
            && self.now < self.config.fault.end_ms * 1_000
    }

    fn advance(&mut self, to: u64) {
        let dt = to - self.now;
        for tracker in &mut self.trackers {
            if !tracker.pending.is_empty() {
                tracker.busy_us += dt;
            }
        }
        let fault = self.fault_active();
        let p = &self.config.pipeline;
        let total: f64 = self.memtable.iter().sum();
        let flush = total.min(
            p.flush_bytes_per_sec * dt as f64 / 1_000_000.0
                * if fault {
                    self.config.fault.flush_capacity_factor
                } else {
                    1.0
                },
        );
        if total > 0.0 {
            for bytes in &mut self.memtable {
                *bytes *= (1.0 - flush / total).max(0.0);
            }
        }
        self.l0 = (self.l0 + flush
            - p.compaction_bytes_per_sec * dt as f64 / 1_000_000.0
                * if fault {
                    self.config.fault.compaction_capacity_factor
                } else {
                    1.0
                })
        .max(0.0);
        self.now = to;
    }

    fn ratio(&self) -> f64 {
        (self.memtable.iter().sum::<f64>() / self.config.pipeline.memtable_soft_bytes)
            .max(self.l0 / self.config.pipeline.l0_soft_bytes)
    }

    fn offer(&mut self, tenant: usize, sequence: u64) {
        let t = &self.config.tenants[tenant];
        if self.now >= t.end_ms * 1_000 {
            return;
        }
        if let Some(qps) = t.qps {
            let next = t.start_ms * 1_000 + (sequence + 1) * 1_000_000 / qps;
            if next < t.end_ms * 1_000 {
                self.schedule(next, Event::Offer(tenant, sequence + 1));
            }
        }
        self.counts[tenant].offered += 1;
        if self.outstanding[tenant] >= t.concurrency {
            self.counts[tenant].suppressed += 1;
            return;
        }
        self.counts[tenant].submitted += 1;
        self.outstanding[tenant] += 1;
        let id = self.jobs.len();
        self.jobs.push(Job {
            tenant,
            offered: self.now,
            admitted: None,
            scheduler_queued: 0,
            scheduler_started: 0,
            wal_queued: 0,
            wal_started: 0,
            apply_queued: 0,
            apply_started: 0,
            applied: 0,
            completed: None,
            rejected: None,
            reservation: None,
        });
        let cost = self.controller.cost_model.cost(t.bytes, t.keys).unwrap();
        if self.controller.mode == Mode::Auto {
            let request = Request {
                tenant: t.id,
                cost,
                memory: t.bytes,
                deadline: self.instant() + Duration::from_millis(self.config.max_wait_ms),
            };
            if let Err((id, reason)) = self.controller.enqueue(request, id, self.instant()) {
                self.reject(id, format!("{reason:?}"));
            }
        } else {
            if self.controller.mode == Mode::DryRun {
                self.controller.observe(cost, self.instant());
            }
            self.admit(id, None);
        }
    }

    fn client_finished(&mut self, tenant: usize, rejected: bool) {
        self.outstanding[tenant] -= 1;
        let t = &self.config.tenants[tenant];
        if t.qps.is_none() && self.now < t.end_ms * 1_000 {
            // Explicit synthetic retry backoff prevents a zero-time reject loop.
            self.schedule(
                self.now + if rejected { 1_000 } else { 0 },
                Event::Offer(tenant, 0),
            );
        }
    }

    fn reject(&mut self, id: usize, reason: String) {
        self.jobs[id].rejected = Some(reason);
        let tenant = self.jobs[id].tenant;
        self.counts[tenant].rejected += 1;
        self.client_finished(tenant, true);
    }

    fn admit(&mut self, id: usize, reservation: Option<Reservation>) {
        let job = &mut self.jobs[id];
        job.admitted = Some(self.now);
        job.reservation = reservation;
        let t = &self.config.tenants[job.tenant];
        self.counts[job.tenant].admitted += 1;
        self.counts[job.tenant].admitted_cost +=
            self.controller.cost_model.cost(t.bytes, t.keys).unwrap() as u128;
        self.flow(id);
    }

    fn poll(&mut self) {
        while let Some(action) = self.controller.poll(self.instant()) {
            match action {
                Action::Run(id, reservation) => self.admit(id, Some(reservation)),
                Action::Reject(id, reason) => self.reject(id, format!("{reason:?}")),
            }
        }
    }

    fn flow(&mut self, id: usize) {
        if self.memtable[self.jobs[id].tenant] >= self.config.pipeline.tenant_memtable_soft_bytes {
            self.schedule(
                self.now + self.config.pipeline.flow_retry_us,
                Event::FlowRetry(id),
            );
        } else {
            self.jobs[id].scheduler_queued = self.now;
            self.scheduler.push_back(id);
            self.start_scheduler();
        }
    }

    fn start_scheduler(&mut self) {
        while self.scheduler_running < self.config.pipeline.scheduler_workers {
            let Some(id) = self.scheduler.pop_front() else {
                break;
            };
            self.scheduler_running += 1;
            self.jobs[id].scheduler_started = self.now;
            let t = &self.config.tenants[self.jobs[id].tenant];
            let p = &self.config.pipeline;
            let time = (p.scheduler_fixed_us as f64 + t.keys as f64 * p.scheduler_us_per_key).ceil()
                as u64;
            self.schedule(self.now + time.max(1), Event::SchedulerDone(id));
        }
    }

    fn queue_wal(&mut self, id: usize) {
        self.jobs[id].wal_queued = self.now;
        self.trackers[0].pending.insert(id, self.now);
        self.wal.push_back(id);
        self.schedule_wal();
    }

    fn schedule_wal(&mut self) {
        if self.wal_running || self.wal.is_empty() {
            return;
        }
        self.wal_running = true;
        let pause = self.config.pipeline.wal_batch_pause_us;
        if pause > 0 {
            self.trackers[0].pause = Some((self.now, self.now + pause));
        }
        self.schedule(self.now + pause, Event::WalStart);
    }

    fn start_wal(&mut self) {
        let mut batch = Vec::new();
        let mut bytes = 0;
        while let Some(&id) = self.wal.front() {
            let size = self.config.tenants[self.jobs[id].tenant].bytes;
            if !batch.is_empty() && bytes + size > self.config.pipeline.wal_batch_bytes {
                break;
            }
            self.wal.pop_front();
            self.jobs[id].wal_started = self.now;
            bytes += size;
            batch.push(id);
        }
        let factor = if self.fault_active() {
            self.config.fault.wal_capacity_factor
        } else {
            1.0
        };
        let duration = self.config.pipeline.wal_fixed_us as f64
            + bytes as f64 / (self.config.pipeline.wal_bytes_per_sec * factor) * 1_000_000.0;
        self.schedule(
            self.now + (duration.ceil() as u64).max(1),
            Event::WalDone(batch),
        );
    }

    fn start_apply(&mut self) {
        while self.apply_running < self.config.pipeline.apply_workers {
            let Some(id) = self.apply.pop_front() else {
                break;
            };
            self.apply_running += 1;
            self.jobs[id].apply_started = self.now;
            let t = &self.config.tenants[self.jobs[id].tenant];
            let p = &self.config.pipeline;
            let factor = if self.fault_active() {
                self.config.fault.apply_time_factor
            } else {
                1.0
            };
            let duration = (p.apply_fixed_us as f64 + t.keys as f64 * p.apply_us_per_key) * factor;
            self.schedule(
                self.now + (duration.ceil() as u64).max(1),
                Event::ApplyDone(id),
            );
        }
    }

    fn sample(&mut self) {
        let now = self.instant();
        let elapsed = self.now - self.last_sample;
        let (wal, adjusted, busy) = self.trackers[0].sample(self.now, elapsed);
        let (apply, ..) = self.trackers[1].sample(self.now, elapsed);
        self.observation = (wal, adjusted, busy, apply);
        if self.signal(Domain::Lsm) != Some(Signal::Freeze)
            && (self.lsm.generation == 0
                || now.duration_since(self.lsm.at).as_millis() >= self.config.lsm_sample_ms as u128)
        {
            self.lsm_ratio = self.ratio();
            let health = self.override_health(
                Domain::Lsm,
                if self.lsm_ratio >= 1.0 {
                    Health::Pressured
                } else {
                    Health::Healthy
                },
            );
            self.lsm = Sample {
                generation: self.lsm.generation + 1,
                at: now,
                health,
            };
        }
        let generation = self.now / 100_000 + 1;
        let wal_health = controller::wal_health(Duration::from_micros(adjusted), Some(busy));
        let apply_health = if apply >= 100_000 {
            Health::Pressured
        } else {
            Health::Healthy
        };
        for (i, domain, health) in [
            (0, Domain::Wal, wal_health),
            (1, Domain::Apply, apply_health),
        ] {
            if self.signal(domain) != Some(Signal::Freeze) {
                self.fast_samples[i] = Sample {
                    generation,
                    at: now,
                    health: self.override_health(domain, health),
                };
            }
        }
        self.controller.memory_pressure = self.signal(Domain::Memory) == Some(Signal::Pressured);
        self.health = [
            self.fast_samples[0].health,
            self.fast_samples[1].health,
            self.lsm.health,
        ];
        let pressure = Pressure {
            wal: self.fast_samples[0],
            apply: self.fast_samples[1],
            lsm: self.lsm,
        };
        let before = (self.controller.state, self.controller.rate);
        self.controller.update_pressure(pressure, now);
        if before != (self.controller.state, self.controller.rate) {
            self.transitions.push(Transition {
                time_ms: self.now as f64 / 1_000.0,
                state: format!("{:?}", self.controller.state),
                reason: self.controller.reason.into(),
                previous_rate: before.1,
                rate: self.controller.rate,
                recent_admitted_cost_rate: self.controller.recent_rate(),
                tokens: self.controller.tokens,
            });
        }
        self.last_sample = self.now;
        self.schedule(self.now + 100_000, Event::Sample);
    }

    fn signal(&self, domain: Domain) -> Option<Signal> {
        self.config
            .pressure_overrides
            .iter()
            .find(|o| {
                o.domain == domain && self.now >= o.start_ms * 1_000 && self.now < o.end_ms * 1_000
            })
            .map(|o| o.signal)
    }

    fn override_health(&self, domain: Domain, health: Health) -> Health {
        match self.signal(domain) {
            Some(Signal::Healthy) => Health::Healthy,
            Some(Signal::Hold) => Health::Hold,
            Some(Signal::Pressured) => Health::Pressured,
            Some(Signal::Unknown) => Health::Unknown,
            Some(Signal::Freeze) | None => health,
        }
    }

    fn capture(&mut self) {
        self.points.push(Point {
            time_ms: self.now as f64 / 1_000.0,
            state: format!("{:?}", self.controller.state),
            rate: self.controller.rate,
            tokens: self.controller.tokens,
            pending: self.controller.pending_count(),
            inflight: self.controller.inflight_count,
            active_keyspaces: self.controller.active_tenants(),
            scheduler_queue: self.scheduler.len(),
            wal_pending: self.trackers[0].pending.len(),
            apply_pending: self.trackers[1].pending.len(),
            wal_age_ms: self.observation.0 as f64 / 1_000.0,
            wal_pressure_age_ms: self.observation.1 as f64 / 1_000.0,
            wal_busy_ratio: self.observation.2,
            apply_age_ms: self.observation.3 as f64 / 1_000.0,
            lsm_live_ratio: self.ratio(),
            lsm_sample_ratio: self.lsm_ratio,
            lsm_generation: self.lsm.generation,
            lsm_sample_age_ms: self.instant().duration_since(self.lsm.at).as_secs_f64() * 1_000.0,
            source_health: self.health.map(|h| format!("{h:?}")),
            fast_sample_age_ms: self
                .fast_samples
                .map(|s| self.instant().duration_since(s.at).as_secs_f64() * 1_000.0),
            memory_pressure: self.controller.memory_pressure,
            admitted_total: self.counts.iter().map(|c| c.admitted).sum(),
        });
    }

    fn event(&mut self, event: Event) {
        match event {
            Event::Offer(tenant, sequence) => self.offer(tenant, sequence),
            Event::FlowRetry(id) => self.flow(id),
            Event::SchedulerDone(id) => {
                self.scheduler_running -= 1;
                self.queue_wal(id);
                self.start_scheduler();
            }
            Event::WalStart => self.start_wal(),
            Event::WalDone(batch) => {
                self.wal_running = false;
                for id in batch {
                    self.trackers[0].finish(id, self.now);
                    self.jobs[id].apply_queued = self.now;
                    self.trackers[1].pending.insert(id, self.now);
                    self.apply.push_back(id);
                }
                self.start_apply();
                self.schedule_wal();
            }
            Event::ApplyDone(id) => {
                self.apply_running -= 1;
                self.trackers[1].finish(id, self.now);
                let job = &mut self.jobs[id];
                job.applied = self.now;
                self.memtable[job.tenant] += self.config.tenants[job.tenant].bytes as f64;
                if let Some(reservation) = job.reservation.take() {
                    self.controller.complete(
                        reservation,
                        true,
                        self.base + Duration::from_micros(self.now),
                    );
                }
                self.schedule(
                    self.now + self.config.pipeline.response_us,
                    Event::Response(id),
                );
                self.start_apply();
            }
            Event::Response(id) => {
                let job = &mut self.jobs[id];
                job.completed = Some(self.now);
                self.counts[job.tenant].completed += 1;
                self.counts[job.tenant].completed_bytes +=
                    self.config.tenants[job.tenant].bytes as u128;
                let tenant = job.tenant;
                self.client_finished(tenant, false);
            }
            Event::Sample => self.sample(),
            Event::Report => {
                self.capture();
                self.schedule(
                    self.now + self.config.report_interval_ms * 1_000,
                    Event::Report,
                );
            }
            Event::Boundary => {}
        }
    }

    fn window(&self, start: u64, end: u64) -> Window {
        let tenants = self
            .config
            .tenants
            .iter()
            .enumerate()
            .map(|(tenant, t)| {
                let jobs: Vec<_> = self
                    .jobs
                    .iter()
                    .filter(|j| {
                        j.tenant == tenant && j.completed.is_some_and(|at| at >= start && at < end)
                    })
                    .collect();
                let dist = |f: fn(&Job) -> u64| Latency::from(jobs.iter().map(|j| f(j)).collect());
                TenantWindow {
                    tenant: t.name.clone(),
                    completed: jobs.len(),
                    completed_qps: jobs.len() as f64 * 1_000_000.0 / (end - start) as f64,
                    latency: dist(|j| j.completed.unwrap() - j.offered),
                    admission_wait: dist(|j| j.admitted.unwrap() - j.offered),
                    flow_wait: dist(|j| j.scheduler_queued - j.admitted.unwrap()),
                    scheduler_queue_wait: dist(|j| j.scheduler_started - j.scheduler_queued),
                    wal_wait_and_service: dist(|j| j.apply_queued - j.wal_queued),
                    apply_wait_and_service: dist(|j| j.applied - j.apply_queued),
                }
            })
            .collect();
        Window {
            start_ms: start as f64 / 1_000.0,
            end_ms: end as f64 / 1_000.0,
            tenants,
        }
    }

    fn report(mut self) -> Run {
        let mut boundaries = vec![0, self.config.warmup_ms, self.config.duration_ms];
        for injection in &self.config.pressure_overrides {
            for boundary in [injection.start_ms, injection.end_ms] {
                if boundary < self.config.duration_ms {
                    boundaries.push(boundary);
                }
            }
        }
        for t in &self.config.tenants {
            boundaries.extend([t.start_ms, t.end_ms]);
        }
        for b in [self.config.fault.start_ms, self.config.fault.end_ms] {
            if b < self.config.duration_ms {
                boundaries.push(b);
            }
        }
        boundaries.sort_unstable();
        boundaries.dedup();
        let phases = boundaries
            .windows(2)
            .map(|w| self.window(w[0] * 1_000, w[1] * 1_000))
            .collect();
        let windows = (0..self.config.duration_ms)
            .step_by(self.config.report_interval_ms as usize)
            .map(|start| {
                self.window(
                    start * 1_000,
                    (start + self.config.report_interval_ms).min(self.config.duration_ms) * 1_000,
                )
            })
            .collect();
        let mut rejection_reasons = BTreeMap::new();
        for j in &self.jobs {
            if let Some(reason) = &j.rejected {
                *rejection_reasons.entry(reason.clone()).or_default() += 1;
            }
            if j.rejected.is_none() && j.completed.is_none() {
                self.counts[j.tenant].unfinished += 1;
            }
        }
        // Bound trace storage/report size, and retain the worst cases rather
        // than only requests that happen to complete early in the run.
        let mut slow: Vec<_> = self.jobs.iter().filter(|j| j.completed.is_some()).collect();
        slow.sort_by_key(|j| std::cmp::Reverse(j.completed.unwrap() - j.offered));
        let slow_requests = slow
            .into_iter()
            .take(40)
            .map(|j| Trace {
                tenant: self.config.tenants[j.tenant].name.clone(),
                offered_ms: j.offered as f64 / 1_000.0,
                admitted_ms: j.admitted.unwrap() as f64 / 1_000.0,
                scheduler_queued_ms: j.scheduler_queued as f64 / 1_000.0,
                scheduler_started_ms: j.scheduler_started as f64 / 1_000.0,
                wal_queued_ms: j.wal_queued as f64 / 1_000.0,
                wal_started_ms: j.wal_started as f64 / 1_000.0,
                apply_queued_ms: j.apply_queued as f64 / 1_000.0,
                apply_started_ms: j.apply_started as f64 / 1_000.0,
                applied_ms: j.applied as f64 / 1_000.0,
                completed_ms: j.completed.unwrap() as f64 / 1_000.0,
            })
            .collect();
        Run {
            mode: format!("{:?}", self.controller.mode),
            elapsed_virtual_ms: self.now as f64 / 1_000.0,
            event_count: self.event_count,
            fully_drained: self.outstanding.iter().all(|n| *n == 0),
            requests_drained_at_ms: self.drained_at.map(|at| at as f64 / 1_000.0),
            cooldown_completed: self
                .drained_at
                .is_some_and(|at| self.now >= at + self.config.cooldown_ms * 1_000),
            counts: self
                .config
                .tenants
                .iter()
                .zip(self.counts)
                .map(|(t, c)| (t.name.clone(), c))
                .collect(),
            rejection_reasons,
            final_memtable_bytes: self.memtable.iter().sum(),
            final_l0_bytes: self.l0,
            phases,
            windows,
            pressure: self.points,
            transitions: self.transitions,
            slow_requests,
        }
    }
}

/// Run a reproducible virtual-time experiment without accessing a cluster or
/// sleeping. Invalid configuration or exceeding the event budget is an error;
/// a drain timeout instead produces an explicitly incomplete result.
pub fn run(config: &Config, mode: Mode) -> Result<Run, String> {
    config.validate()?;
    let mut sim = Simulation::new(config, mode);
    sim.schedule(0, Event::Sample);
    sim.schedule(0, Event::Report);
    for (i, t) in config.tenants.iter().enumerate() {
        for _ in 0..if t.qps.is_some() { 1 } else { t.concurrency } {
            sim.schedule(t.start_ms * 1_000, Event::Offer(i, 0));
        }
    }
    for at in [
        config.duration_ms,
        config.fault.start_ms,
        config.fault.end_ms,
    ] {
        sim.schedule(at * 1_000, Event::Boundary);
    }
    sim.schedule(sim.stop, Event::Boundary);
    while let Some((&(event_at, _), _)) = sim.events.first_key_value() {
        let wake = if sim.controller.pending_count() > 0 {
            sim.controller
                .next_wakeup(sim.instant())
                .duration_since(sim.base)
                .as_micros() as u64
        } else {
            u64::MAX
        };
        sim.advance(event_at.min(wake));
        while sim
            .events
            .first_key_value()
            .is_some_and(|((at, _), _)| *at == sim.now)
        {
            let (_, event) = sim.events.pop_first().unwrap();
            sim.event_count += 1;
            if sim.event_count > config.max_events {
                return Err("max_events exceeded; reduce workload/duration".into());
            }
            sim.event(event);
            sim.poll();
        }
        sim.poll();
        if sim.now >= config.duration_ms * 1_000 && sim.outstanding.iter().all(|n| *n == 0) {
            sim.drained_at.get_or_insert(sim.now);
        }
        if sim.now >= sim.stop
            || sim
                .drained_at
                .is_some_and(|at| sim.now >= at + config.cooldown_ms * 1_000)
        {
            sim.capture();
            break;
        }
    }
    Ok(sim.report())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tracker_retains_completed_peak_and_only_subtracts_last_pause() {
        let mut t = Tracker::default();
        t.pending.insert(1, 0);
        t.pause = Some((0, 50_000));
        assert_eq!(t.sample(50_000, 50_000).1, 0);
        t.pause = Some((50_000, 100_000));
        t.finish(1, 110_000);
        assert_eq!(t.sample(120_000, 70_000).0, 110_000);
        assert_eq!(t.sample(120_000, 1).0, 0);
        assert_eq!(t.pressure_age(0, 110_000), 60_000);
    }

    #[test]
    fn config_rejects_zero_qps_and_unknown_fields() {
        let mut c = Config::default();
        c.tenants[0].qps = Some(0);
        assert!(c.validate().is_err());
        assert!(serde_json::from_str::<Config>(r#"{"typo": true}"#).is_err());
    }

    #[test]
    fn paired_run_is_deterministic_and_accounts_for_all_arrivals() {
        let mut c = Config {
            duration_ms: 4_000,
            ..Config::default()
        };
        c.tenants.truncate(1);
        c.tenants[0].end_ms = c.duration_ms;
        let first = run(&c, Mode::Auto).unwrap();
        let second = run(&c, Mode::Auto).unwrap();
        assert_eq!(
            serde_json::to_value(&first).unwrap(),
            serde_json::to_value(second).unwrap()
        );
        let counts = &first.counts[0].1;
        assert_eq!(counts.offered, 1_200);
        assert_eq!(counts.offered, counts.submitted + counts.suppressed);
        assert_eq!(
            counts.submitted,
            counts.completed + counts.rejected + counts.unfinished
        );
        assert!(first.fully_drained);
    }

    #[test]
    fn dryrun_does_not_change_traffic_or_latency() {
        let c = Config::default();
        let off = run(&c, Mode::Off).unwrap();
        let dry = run(&c, Mode::DryRun).unwrap();
        assert_eq!(
            serde_json::to_value(off.counts).unwrap(),
            serde_json::to_value(dry.counts).unwrap()
        );
        assert_eq!(
            serde_json::to_value(off.phases).unwrap(),
            serde_json::to_value(dry.phases).unwrap()
        );
    }

    #[test]
    fn isolated_wal_fault_produces_wal_regulation_and_recovery() {
        let mut c = Config::default();
        c.fault.wal_capacity_factor = 0.02;
        let run = run(&c, Mode::Auto).unwrap();
        assert!(run.transitions.iter().any(|t| t.reason == "wal"));
        assert!(
            run.transitions
                .iter()
                .any(|t| t.time_ms > c.fault.end_ms as f64
                    && (t.reason == "healthy_probe" || t.reason == "healthy"))
        );
        assert!(!run.transitions.iter().any(|t| t.reason == "lsm"));
        assert!(run.fully_drained);
    }

    #[test]
    fn apply_and_lsm_faults_reach_their_own_feedback_domains() {
        for (factor, reason) in [(200.0, "apply"), (1.0, "lsm")] {
            let mut c = Config::default();
            if reason == "apply" {
                c.fault.apply_time_factor = factor;
            } else {
                c.pipeline.l0_soft_bytes = (128 << 20) as f64;
                c.fault.compaction_capacity_factor = 0.01;
            }
            let run = run(&c, Mode::Auto).unwrap();
            assert!(
                run.transitions.iter().any(|t| t.reason == reason),
                "missing {} feedback",
                reason
            );
            assert!(run.fully_drained);
            assert!(run.cooldown_completed);
            assert!(
                run.transitions
                    .iter()
                    .any(|t| t.time_ms > c.fault.end_ms as f64 && t.reason == "healthy")
            );
        }
    }

    #[test]
    fn intentional_batching_pause_is_not_a_wal_fault() {
        let mut c = Config::default();
        c.tenants.truncate(1);
        c.pipeline.wal_batch_pause_us = 50_000;
        let run = run(&c, Mode::Auto).unwrap();
        assert!(run.pressure.iter().any(|p| p.wal_age_ms >= 40.0));
        assert!(!run.transitions.iter().any(|t| t.reason == "wal"));
    }

    #[test]
    fn frozen_sensor_bootstraps_and_memory_pressure_stops_new_grants() {
        let c: Config =
            serde_json::from_str(include_str!("../configs/feedback-script.json")).unwrap();
        let run = run(&c, Mode::Auto).unwrap();
        assert!(
            run.transitions
                .iter()
                .any(|t| t.reason == "unknown_pressure")
        );
        let memory: Vec<_> = run
            .pressure
            .iter()
            .filter(|p| p.time_ms >= 14_100.0 && p.time_ms < 14_500.0)
            .collect();
        assert!(!memory.is_empty());
        assert!(
            memory
                .iter()
                .all(|p| p.memory_pressure && p.admitted_total == memory[0].admitted_total)
        );
    }

    #[test]
    fn overload_does_not_hide_suppressed_or_unfinished_work() {
        let mut c = Config {
            drain_ms: 0,
            ..Config::default()
        };
        c.fault.start_ms = 0;
        c.fault.end_ms = c.duration_ms;
        c.fault.wal_capacity_factor = 0.0001;
        let run = run(&c, Mode::Off).unwrap();
        assert!(!run.fully_drained);
        assert!(run.counts[0].1.suppressed > 0);
        for (_, count) in &run.counts {
            assert_eq!(count.offered, count.submitted + count.suppressed);
            assert_eq!(
                count.submitted,
                count.completed + count.rejected + count.unfinished
            );
        }
    }
}
