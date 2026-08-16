// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    cmp,
    collections::{HashMap, VecDeque},
    time::Duration,
};

use resource_control::Config as ResourceControlConfig;
use tikv_util::{deadline::Deadline, info, time::Instant};

use crate::storage::metrics::{
    WRITE_HARD_CAP_ACTIVE_KEYSPACES, WRITE_HARD_CAP_ADMISSION_COUNTER,
    WRITE_HARD_CAP_CONFIG_GENERATION, WRITE_HARD_CAP_INFLIGHT,
    WRITE_HARD_CAP_LARGE_REQUEST_COUNTER, WRITE_HARD_CAP_OVERDRAW_BYTES, WRITE_HARD_CAP_QUEUED,
    WRITE_HARD_CAP_WAIT_DURATION,
};

const DRR_SCALE: i128 = 1_000_000;
const MAX_DISPATCH_ACTIONS_PER_DRAIN: usize = 64;
const NANOS_PER_SEC: u128 = 1_000_000_000;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum AdmissionMode {
    Off,
    Observe,
    Enforce,
}

#[derive(Clone, Debug, PartialEq)]
struct WriteAdmissionConfig {
    mode: AdmissionMode,
    max_bytes_per_sec: u64,
    max_keys_per_sec: u64,
    refill_interval: Duration,
    byte_capacity: i128,
    key_capacity: i128,
    max_admission_wait: Duration,
    active_keyspace_ttl: Duration,
    max_queued_requests: usize,
    max_queued_bytes: u64,
    max_queued_keys: u64,
    max_queued_requests_per_keyspace: usize,
    max_queued_bytes_per_keyspace: u64,
    max_queued_keys_per_keyspace: u64,
    drr_round_interval: Duration,
    drr_quantum: i128,
    drr_max_deficit: i128,
}

impl Default for WriteAdmissionConfig {
    fn default() -> Self {
        Self {
            mode: AdmissionMode::Off,
            max_bytes_per_sec: 0,
            max_keys_per_sec: 0,
            refill_interval: Duration::from_millis(100),
            byte_capacity: 0,
            key_capacity: 0,
            max_admission_wait: Duration::from_millis(10),
            active_keyspace_ttl: Duration::from_secs(60),
            max_queued_requests: 10_000,
            max_queued_bytes: 512 * 1024 * 1024,
            max_queued_keys: 1_000_000,
            max_queued_requests_per_keyspace: 1_000,
            max_queued_bytes_per_keyspace: 64 * 1024 * 1024,
            max_queued_keys_per_keyspace: 100_000,
            drr_round_interval: Duration::from_millis(100),
            drr_quantum: DRR_SCALE,
            drr_max_deficit: DRR_SCALE,
        }
    }
}

impl WriteAdmissionConfig {
    fn from_resource_control(config: &ResourceControlConfig) -> Self {
        let settings = &config.write_admission;
        let hard_cap = &settings.hard_cap;
        let mode = if !hard_cap.enabled {
            AdmissionMode::Off
        } else if hard_cap.mode == "enforce" {
            AdmissionMode::Enforce
        } else {
            AdmissionMode::Observe
        };

        let refill_interval = hard_cap.refill_interval.0;
        let max_bytes_per_sec = hard_cap.max_bytes_per_sec.0;
        let max_keys_per_sec = hard_cap.max_keys_per_sec;
        let byte_capacity = capacity(max_bytes_per_sec, hard_cap.byte_burst_seconds);
        let key_capacity = capacity(max_keys_per_sec, hard_cap.key_burst_seconds);
        let drr_round_interval = refill_interval;
        let byte_round_quota = quota_per_interval(max_bytes_per_sec, drr_round_interval);
        let key_round_quota = quota_per_interval(max_keys_per_sec, drr_round_interval);
        let burst_cost = cmp::max(
            normalized_cost(byte_capacity.max(0) as u64, byte_round_quota),
            normalized_cost(key_capacity.max(0) as u64, key_round_quota),
        );

        Self {
            mode,
            max_bytes_per_sec,
            max_keys_per_sec,
            refill_interval,
            byte_capacity,
            key_capacity,
            max_admission_wait: hard_cap.max_admission_wait.0,
            active_keyspace_ttl: settings.active_keyspace_ttl.0,
            max_queued_requests: settings.max_queued_requests,
            max_queued_bytes: settings.max_queued_bytes.0,
            max_queued_keys: settings.max_queued_keys,
            max_queued_requests_per_keyspace: settings.max_queued_requests_per_keyspace,
            max_queued_bytes_per_keyspace: settings.max_queued_bytes_per_keyspace.0,
            max_queued_keys_per_keyspace: settings.max_queued_keys_per_keyspace,
            drr_round_interval,
            drr_quantum: DRR_SCALE,
            drr_max_deficit: cmp::max(DRR_SCALE, burst_cost),
        }
    }

    fn is_enforce(&self) -> bool {
        self.mode == AdmissionMode::Enforce
    }

    fn is_observe(&self) -> bool {
        self.mode == AdmissionMode::Observe
    }
}

#[derive(Clone, Copy, Debug, Default)]
pub struct WriteCost {
    pub bytes: u64,
    pub keys: u64,
}

#[derive(Clone, Copy, Debug)]
pub struct WriteAdmissionPermit {
    pub keyspace_id: u32,
    pub cost: WriteCost,
    pub generation: u64,
}

#[derive(Clone, Copy, Debug)]
pub struct QueuedWriteAdmission {
    pub id: u64,
    pub keyspace_id: u32,
    pub cost: WriteCost,
    pub deadline: Deadline,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum WriteHardCapReason {
    Bytes,
    Keys,
    Both,
    LargeBytes,
    LargeKeys,
    LargeBoth,
    QueueFull,
}

impl WriteHardCapReason {
    pub fn as_str(self) -> &'static str {
        match self {
            WriteHardCapReason::Bytes => "write_hard_cap_bytes",
            WriteHardCapReason::Keys => "write_hard_cap_keys",
            WriteHardCapReason::Both => "write_hard_cap_both",
            WriteHardCapReason::LargeBytes => "write_hard_cap_large_request_bytes",
            WriteHardCapReason::LargeKeys => "write_hard_cap_large_request_keys",
            WriteHardCapReason::LargeBoth => "write_hard_cap_large_request_both",
            WriteHardCapReason::QueueFull => "write_hard_cap_queue_full",
        }
    }
}

#[derive(Debug)]
pub enum SubmitResult {
    Admit(Option<WriteAdmissionPermit>),
    Queued { wake_at: Option<Instant> },
    Reject(WriteHardCapReason),
}

#[derive(Debug)]
pub enum WriteAdmissionAction {
    Admit {
        id: u64,
        permit: Option<WriteAdmissionPermit>,
    },
    Reject {
        id: u64,
        reason: WriteHardCapReason,
    },
}

#[derive(Debug, Default)]
pub struct WriteAdmissionOutcome {
    pub actions: Vec<WriteAdmissionAction>,
    pub wake_at: Option<Instant>,
}

#[derive(Clone, Debug)]
struct QueuedRequest {
    id: u64,
    cost: WriteCost,
    deadline: Deadline,
    admission_deadline: Instant,
    enqueue_time: Instant,
}

#[derive(Debug)]
struct TokenBucket {
    tokens: i128,
    capacity: i128,
    refill_per_sec: u64,
    last_refill: Instant,
}

impl TokenBucket {
    fn new(capacity: i128, refill_per_sec: u64, now: Instant) -> Self {
        Self {
            tokens: capacity,
            capacity,
            refill_per_sec,
            last_refill: now,
        }
    }

    fn update_config(&mut self, capacity: i128, refill_per_sec: u64) {
        self.capacity = capacity;
        self.refill_per_sec = refill_per_sec;
        self.tokens = self.tokens.min(capacity);
    }

    fn refill(&mut self, now: Instant) {
        if self.refill_per_sec == 0 || now <= self.last_refill {
            return;
        }
        let elapsed = now.saturating_duration_since(self.last_refill);
        let refill = refill_amount(self.refill_per_sec, elapsed);
        self.tokens = (self.tokens + refill).min(self.capacity);
        self.last_refill = now;
    }

    fn reserve(&mut self, amount: u64) -> i128 {
        self.tokens -= amount as i128;
        self.tokens
    }

    fn is_ready(&self, amount: u64) -> bool {
        if amount == 0 {
            return true;
        }
        if self.is_large(amount) {
            self.tokens == self.capacity && self.tokens >= 0
        } else {
            self.tokens >= amount as i128
        }
    }

    fn is_large(&self, amount: u64) -> bool {
        amount > self.refill_per_sec
    }

    fn wait_until_ready(&self, amount: u64, now: Instant) -> Instant {
        if self.is_ready(amount) || amount == 0 {
            return now;
        }
        let target = if self.is_large(amount) {
            self.capacity
        } else {
            amount as i128
        };
        let missing = target.saturating_sub(self.tokens).max(0) as u128;
        now + duration_for_tokens(missing, self.refill_per_sec)
    }

    fn debt(&self) -> i128 {
        self.tokens.min(0).abs()
    }
}

#[derive(Debug)]
struct KeyspaceAdmissionState {
    pending_queue: VecDeque<QueuedRequest>,
    byte_bucket: TokenBucket,
    key_bucket: TokenBucket,
    drr_deficit: i128,
    last_drr_refill: Instant,
    pending_bytes: u64,
    pending_keys: u64,
    pending_count: usize,
    inflight_bytes: u64,
    inflight_keys: u64,
    inflight_count: usize,
    in_ready_list: bool,
    last_active: Instant,
}

impl KeyspaceAdmissionState {
    fn new(config: &WriteAdmissionConfig, now: Instant) -> Self {
        Self {
            pending_queue: VecDeque::new(),
            byte_bucket: TokenBucket::new(config.byte_capacity, config.max_bytes_per_sec, now),
            key_bucket: TokenBucket::new(config.key_capacity, config.max_keys_per_sec, now),
            drr_deficit: config.drr_quantum,
            last_drr_refill: now,
            pending_bytes: 0,
            pending_keys: 0,
            pending_count: 0,
            inflight_bytes: 0,
            inflight_keys: 0,
            inflight_count: 0,
            in_ready_list: false,
            last_active: now,
        }
    }

    fn update_config(&mut self, config: &WriteAdmissionConfig) {
        self.byte_bucket
            .update_config(config.byte_capacity, config.max_bytes_per_sec);
        self.key_bucket
            .update_config(config.key_capacity, config.max_keys_per_sec);
        self.drr_deficit = self.drr_deficit.min(config.drr_max_deficit);
    }

    fn refill(&mut self, config: &WriteAdmissionConfig, now: Instant) {
        self.byte_bucket.refill(now);
        self.key_bucket.refill(now);
        self.refill_drr(config, now);
    }

    fn refill_drr(&mut self, config: &WriteAdmissionConfig, now: Instant) {
        if now <= self.last_drr_refill || config.drr_round_interval.is_zero() {
            return;
        }
        let elapsed = now.saturating_duration_since(self.last_drr_refill);
        let rounds = elapsed.as_nanos() / config.drr_round_interval.as_nanos();
        if rounds == 0 {
            return;
        }
        let add = (rounds as i128).saturating_mul(config.drr_quantum);
        self.drr_deficit = (self.drr_deficit + add).min(config.drr_max_deficit);
        self.last_drr_refill += duration_mul(config.drr_round_interval, rounds);
    }

    fn has_debt(&self) -> bool {
        self.byte_bucket.tokens < 0 || self.key_bucket.tokens < 0 || self.drr_deficit < 0
    }
}

#[derive(Debug, Default)]
struct WriteAdmissionState {
    config: WriteAdmissionConfig,
    generation: u64,
    keyspaces: HashMap<u32, KeyspaceAdmissionState>,
    ready_keyspaces: VecDeque<u32>,
    total_queued_requests: usize,
    total_queued_bytes: u64,
    total_queued_keys: u64,
    total_inflight_requests: usize,
    total_inflight_bytes: u64,
    total_inflight_keys: u64,
}

#[derive(Debug, Default)]
pub struct WriteAdmissionController {
    state: parking_lot::Mutex<WriteAdmissionState>,
}

impl WriteAdmissionController {
    pub fn update_config(&self, config: &ResourceControlConfig) -> WriteAdmissionOutcome {
        let mut state = self.state.lock();
        let old_config = state.config.clone();
        let new_config = WriteAdmissionConfig::from_resource_control(config);
        if old_config == new_config {
            return WriteAdmissionOutcome::default();
        }

        state.generation = state.generation.saturating_add(1);
        state.config = new_config.clone();
        WRITE_HARD_CAP_CONFIG_GENERATION.set(state.generation as i64);
        for keyspace in state.keyspaces.values_mut() {
            keyspace.update_config(&new_config);
        }

        let mut outcome = WriteAdmissionOutcome::default();
        if old_config.is_enforce() && !new_config.is_enforce() {
            let mut drained = Vec::new();
            for keyspace in state.keyspaces.values_mut() {
                while let Some(req) = keyspace.pending_queue.pop_front() {
                    record_wait(req.enqueue_time, "drained");
                    keyspace.pending_count = keyspace.pending_count.saturating_sub(1);
                    keyspace.pending_bytes = keyspace.pending_bytes.saturating_sub(req.cost.bytes);
                    keyspace.pending_keys = keyspace.pending_keys.saturating_sub(req.cost.keys);
                    drained.push(req);
                }
                keyspace.in_ready_list = false;
            }
            for req in drained {
                state.total_queued_requests = state.total_queued_requests.saturating_sub(1);
                state.total_queued_bytes = state.total_queued_bytes.saturating_sub(req.cost.bytes);
                state.total_queued_keys = state.total_queued_keys.saturating_sub(req.cost.keys);
                outcome.actions.push(WriteAdmissionAction::Admit {
                    id: req.id,
                    permit: None,
                });
            }
            state.ready_keyspaces.clear();
        } else if new_config.is_enforce() {
            outcome = Self::dispatch_locked(&mut state);
        }
        refresh_gauges(&state);
        outcome
    }

    pub fn submit(&self, request: QueuedWriteAdmission) -> SubmitResult {
        let mut state = self.state.lock();
        let now = Instant::now_coarse();
        let config = state.config.clone();
        if config.mode == AdmissionMode::Off {
            record_admission("admit", "off");
            return SubmitResult::Admit(None);
        }
        if config.is_observe() {
            record_observe(&config, &request);
            record_admission("admit", "observe");
            return SubmitResult::Admit(None);
        }

        let total_queued_requests = state.total_queued_requests;
        let total_queued_bytes = state.total_queued_bytes;
        let total_queued_keys = state.total_queued_keys;
        let generation = state.generation;
        let mut admit_permit = None;
        let mut queue_wake_at = None;
        let mut reject_reason = None;
        let mut admitted_cost = None;
        let mut queued_cost = None;
        let mut push_ready_keyspace = false;
        {
            let keyspace = state
                .keyspaces
                .entry(request.keyspace_id)
                .or_insert_with(|| KeyspaceAdmissionState::new(&config, now));
            keyspace.refill(&config, now);
            keyspace.last_active = now;

            if keyspace.pending_queue.is_empty() && buckets_ready(keyspace, &request.cost) {
                reserve_buckets(keyspace, &request.cost);
                keyspace.inflight_count += 1;
                keyspace.inflight_bytes =
                    keyspace.inflight_bytes.saturating_add(request.cost.bytes);
                keyspace.inflight_keys = keyspace.inflight_keys.saturating_add(request.cost.keys);
                record_large_admit(&config, request.keyspace_id, &request.cost, keyspace);
                admit_permit = Some(WriteAdmissionPermit {
                    keyspace_id: request.keyspace_id,
                    cost: request.cost,
                    generation,
                });
                admitted_cost = Some(request.cost);
            } else if let Some(reason) = queue_full_reason(
                &config,
                total_queued_requests,
                total_queued_bytes,
                total_queued_keys,
                keyspace,
                request.cost,
            ) {
                reject_reason = Some(reason);
            } else {
                let admission_deadline =
                    effective_admission_deadline(request.deadline, config.max_admission_wait, now);
                let queued = QueuedRequest {
                    id: request.id,
                    cost: request.cost,
                    deadline: request.deadline,
                    admission_deadline,
                    enqueue_time: now,
                };
                keyspace.pending_count += 1;
                keyspace.pending_bytes = keyspace.pending_bytes.saturating_add(request.cost.bytes);
                keyspace.pending_keys = keyspace.pending_keys.saturating_add(request.cost.keys);
                keyspace.pending_queue.push_back(queued);
                if !keyspace.in_ready_list {
                    keyspace.in_ready_list = true;
                    push_ready_keyspace = true;
                }
                queue_wake_at = Some(min_instant_value(
                    next_keyspace_wake_at(&config, keyspace, now),
                    admission_deadline,
                ));
                record_admission(
                    "queue",
                    blocking_reason(&config, keyspace, &request.cost).as_str(),
                );
                queued_cost = Some(request.cost);
            }
        }

        if push_ready_keyspace {
            state.ready_keyspaces.push_back(request.keyspace_id);
        }

        if let Some(cost) = admitted_cost {
            state.total_inflight_requests += 1;
            state.total_inflight_bytes = state.total_inflight_bytes.saturating_add(cost.bytes);
            state.total_inflight_keys = state.total_inflight_keys.saturating_add(cost.keys);
            record_admission("admit", large_reason(&config, &cost).as_str());
        }
        if let Some(cost) = queued_cost {
            state.total_queued_requests += 1;
            state.total_queued_bytes = state.total_queued_bytes.saturating_add(cost.bytes);
            state.total_queued_keys = state.total_queued_keys.saturating_add(cost.keys);
        }
        if let Some(reason) = reject_reason {
            record_admission("reject", reason.as_str());
            refresh_gauges(&state);
            return SubmitResult::Reject(reason);
        }
        refresh_gauges(&state);
        if let Some(permit) = admit_permit {
            SubmitResult::Admit(Some(permit))
        } else {
            SubmitResult::Queued {
                wake_at: queue_wake_at,
            }
        }
    }

    pub fn finish(&self, permit: WriteAdmissionPermit) -> WriteAdmissionOutcome {
        let mut state = self.state.lock();
        if let Some(keyspace) = state.keyspaces.get_mut(&permit.keyspace_id) {
            keyspace.inflight_count = keyspace.inflight_count.saturating_sub(1);
            keyspace.inflight_bytes = keyspace.inflight_bytes.saturating_sub(permit.cost.bytes);
            keyspace.inflight_keys = keyspace.inflight_keys.saturating_sub(permit.cost.keys);
            keyspace.last_active = Instant::now_coarse();
        }
        state.total_inflight_requests = state.total_inflight_requests.saturating_sub(1);
        state.total_inflight_bytes = state.total_inflight_bytes.saturating_sub(permit.cost.bytes);
        state.total_inflight_keys = state.total_inflight_keys.saturating_sub(permit.cost.keys);

        let outcome = if state.config.is_enforce() {
            Self::dispatch_locked(&mut state)
        } else {
            WriteAdmissionOutcome::default()
        };
        refresh_gauges(&state);
        outcome
    }

    pub fn dispatch(&self) -> WriteAdmissionOutcome {
        let mut state = self.state.lock();
        let outcome = if state.config.is_enforce() {
            Self::dispatch_locked(&mut state)
        } else {
            WriteAdmissionOutcome::default()
        };
        refresh_gauges(&state);
        outcome
    }

    fn dispatch_locked(state: &mut WriteAdmissionState) -> WriteAdmissionOutcome {
        let mut outcome = WriteAdmissionOutcome::default();
        let now = Instant::now_coarse();
        let config = state.config.clone();
        let generation = state.generation;

        while outcome.actions.len() < MAX_DISPATCH_ACTIONS_PER_DRAIN {
            let ready_len = state.ready_keyspaces.len();
            if ready_len == 0 {
                break;
            }
            let mut made_progress = false;

            for _ in 0..ready_len {
                let Some(keyspace_id) = state.ready_keyspaces.pop_front() else {
                    break;
                };

                let mut requeue_keyspace = false;
                let mut queued_delta: Option<WriteCost> = None;
                let mut inflight_delta: Option<WriteCost> = None;
                let mut action: Option<WriteAdmissionAction> = None;
                let mut keyspace_wake_at: Option<Instant> = None;

                if let Some(keyspace) = state.keyspaces.get_mut(&keyspace_id) {
                    keyspace.in_ready_list = false;
                    keyspace.refill(&config, now);
                    keyspace.last_active = now;

                    if let Some(head) = keyspace.pending_queue.front().cloned() {
                        let expired =
                            now >= head.admission_deadline || head.deadline.check().is_err();
                        if expired {
                            let req = keyspace.pending_queue.pop_front().unwrap();
                            record_wait(req.enqueue_time, "reject");
                            keyspace.pending_count = keyspace.pending_count.saturating_sub(1);
                            keyspace.pending_bytes =
                                keyspace.pending_bytes.saturating_sub(req.cost.bytes);
                            keyspace.pending_keys =
                                keyspace.pending_keys.saturating_sub(req.cost.keys);
                            queued_delta = Some(req.cost);
                            action = Some(WriteAdmissionAction::Reject {
                                id: req.id,
                                reason: blocking_reason(&config, keyspace, &req.cost),
                            });
                            made_progress = true;
                        } else {
                            let wait_until = next_request_wake_at(&config, keyspace, &head, now);
                            if now >= wait_until
                                && reserve_drr_allowed(&config, keyspace, &head.cost)
                                && buckets_ready(keyspace, &head.cost)
                            {
                                let req = keyspace.pending_queue.pop_front().unwrap();
                                record_wait(req.enqueue_time, "admit");
                                reserve_buckets(keyspace, &req.cost);
                                charge_drr(&config, keyspace, &req.cost);
                                keyspace.pending_count = keyspace.pending_count.saturating_sub(1);
                                keyspace.pending_bytes =
                                    keyspace.pending_bytes.saturating_sub(req.cost.bytes);
                                keyspace.pending_keys =
                                    keyspace.pending_keys.saturating_sub(req.cost.keys);
                                keyspace.inflight_count += 1;
                                keyspace.inflight_bytes =
                                    keyspace.inflight_bytes.saturating_add(req.cost.bytes);
                                keyspace.inflight_keys =
                                    keyspace.inflight_keys.saturating_add(req.cost.keys);
                                queued_delta = Some(req.cost);
                                inflight_delta = Some(req.cost);
                                let permit = WriteAdmissionPermit {
                                    keyspace_id,
                                    cost: req.cost,
                                    generation,
                                };
                                record_large_admit(&config, keyspace_id, &req.cost, keyspace);
                                action = Some(WriteAdmissionAction::Admit {
                                    id: req.id,
                                    permit: Some(permit),
                                });
                                made_progress = true;
                            } else {
                                keyspace_wake_at = Some(wait_until);
                            }
                        }
                    }

                    if !keyspace.pending_queue.is_empty() {
                        requeue_keyspace = true;
                        keyspace.in_ready_list = true;
                    }
                }

                if let Some(cost) = queued_delta {
                    state.total_queued_requests = state.total_queued_requests.saturating_sub(1);
                    state.total_queued_bytes = state.total_queued_bytes.saturating_sub(cost.bytes);
                    state.total_queued_keys = state.total_queued_keys.saturating_sub(cost.keys);
                }
                if let Some(cost) = inflight_delta {
                    state.total_inflight_requests += 1;
                    state.total_inflight_bytes =
                        state.total_inflight_bytes.saturating_add(cost.bytes);
                    state.total_inflight_keys = state.total_inflight_keys.saturating_add(cost.keys);
                }
                if requeue_keyspace {
                    state.ready_keyspaces.push_back(keyspace_id);
                }
                if let Some(wake_at) = keyspace_wake_at {
                    outcome.wake_at = min_instant(outcome.wake_at, wake_at);
                }
                if let Some(action) = action {
                    if matches!(action, WriteAdmissionAction::Reject { .. }) {
                        record_admission("reject", "timeout");
                    } else {
                        record_admission("admit", "queued");
                    }
                    outcome.actions.push(action);
                    break;
                }
            }

            if !made_progress {
                break;
            }
        }

        retire_idle_keyspaces(state, now);
        outcome
    }
}

fn capacity(rate: u64, burst_seconds: f64) -> i128 {
    ((rate as f64) * burst_seconds).ceil().min(i128::MAX as f64) as i128
}

fn quota_per_interval(rate: u64, interval: Duration) -> u64 {
    let amount = (rate as u128)
        .saturating_mul(interval.as_nanos())
        .div_ceil(NANOS_PER_SEC);
    amount.min(u64::MAX as u128) as u64
}

fn normalized_cost(amount: u64, quota: u64) -> i128 {
    let quota = quota.max(1) as u128;
    let cost = (amount as u128)
        .saturating_mul(DRR_SCALE as u128)
        .div_ceil(quota);
    cost.min(i128::MAX as u128) as i128
}

fn request_dominant_cost(config: &WriteAdmissionConfig, cost: &WriteCost) -> i128 {
    let byte_quota = quota_per_interval(config.max_bytes_per_sec, config.drr_round_interval);
    let key_quota = quota_per_interval(config.max_keys_per_sec, config.drr_round_interval);
    cmp::max(
        normalized_cost(cost.bytes, byte_quota),
        normalized_cost(cost.keys, key_quota),
    )
}

fn refill_amount(rate: u64, elapsed: Duration) -> i128 {
    let amount = (rate as u128).saturating_mul(elapsed.as_nanos()) / NANOS_PER_SEC;
    amount.min(i128::MAX as u128) as i128
}

fn duration_for_tokens(tokens: u128, rate: u64) -> Duration {
    if tokens == 0 {
        return Duration::ZERO;
    }
    if rate == 0 {
        return Duration::from_secs(u64::MAX);
    }
    let nanos = tokens.saturating_mul(NANOS_PER_SEC).div_ceil(rate as u128);
    Duration::from_nanos(nanos.min(u64::MAX as u128) as u64)
}

fn duration_mul(duration: Duration, multiplier: u128) -> Duration {
    let nanos = duration.as_nanos().saturating_mul(multiplier);
    Duration::from_nanos(nanos.min(u64::MAX as u128) as u64)
}

fn effective_admission_deadline(deadline: Deadline, max_wait: Duration, now: Instant) -> Instant {
    let wait = deadline
        .check()
        .map_or(Duration::ZERO, |remaining| remaining.min(max_wait));
    now + wait
}

fn buckets_ready(keyspace: &KeyspaceAdmissionState, cost: &WriteCost) -> bool {
    keyspace.byte_bucket.is_ready(cost.bytes) && keyspace.key_bucket.is_ready(cost.keys)
}

fn reserve_buckets(keyspace: &mut KeyspaceAdmissionState, cost: &WriteCost) {
    keyspace.byte_bucket.reserve(cost.bytes);
    keyspace.key_bucket.reserve(cost.keys);
}

fn charge_drr(
    config: &WriteAdmissionConfig,
    keyspace: &mut KeyspaceAdmissionState,
    cost: &WriteCost,
) {
    keyspace.drr_deficit -= request_dominant_cost(config, cost);
}

fn reserve_drr_allowed(
    config: &WriteAdmissionConfig,
    keyspace: &KeyspaceAdmissionState,
    cost: &WriteCost,
) -> bool {
    let dominant_cost = request_dominant_cost(config, cost);
    if keyspace.drr_deficit >= dominant_cost {
        return true;
    }
    buckets_ready(keyspace, cost) && keyspace.drr_deficit == config.drr_max_deficit
}

fn queue_full_reason(
    config: &WriteAdmissionConfig,
    total_queued_requests: usize,
    total_queued_bytes: u64,
    total_queued_keys: u64,
    keyspace: &KeyspaceAdmissionState,
    cost: WriteCost,
) -> Option<WriteHardCapReason> {
    if total_queued_requests >= config.max_queued_requests
        || total_queued_bytes.saturating_add(cost.bytes) > config.max_queued_bytes
        || total_queued_keys.saturating_add(cost.keys) > config.max_queued_keys
        || keyspace.pending_count >= config.max_queued_requests_per_keyspace
        || keyspace.pending_bytes.saturating_add(cost.bytes) > config.max_queued_bytes_per_keyspace
        || keyspace.pending_keys.saturating_add(cost.keys) > config.max_queued_keys_per_keyspace
    {
        Some(WriteHardCapReason::QueueFull)
    } else {
        None
    }
}

fn next_request_wake_at(
    config: &WriteAdmissionConfig,
    keyspace: &KeyspaceAdmissionState,
    request: &QueuedRequest,
    now: Instant,
) -> Instant {
    let bucket_wake = next_bucket_wake_at(keyspace, &request.cost, now);
    let dominant_cost = request_dominant_cost(config, &request.cost);
    let drr_wake = if reserve_drr_allowed(config, keyspace, &request.cost) {
        now
    } else {
        let missing = dominant_cost.saturating_sub(keyspace.drr_deficit).max(0) as u128;
        now + duration_mul(
            config.drr_round_interval,
            missing.div_ceil(config.drr_quantum as u128),
        )
    };
    max_instant(bucket_wake, drr_wake)
}

fn next_keyspace_wake_at(
    config: &WriteAdmissionConfig,
    keyspace: &KeyspaceAdmissionState,
    now: Instant,
) -> Instant {
    keyspace
        .pending_queue
        .front()
        .map(|request| next_request_wake_at(config, keyspace, request, now))
        .unwrap_or(now)
}

fn next_bucket_wake_at(
    keyspace: &KeyspaceAdmissionState,
    cost: &WriteCost,
    now: Instant,
) -> Instant {
    max_instant(
        keyspace.byte_bucket.wait_until_ready(cost.bytes, now),
        keyspace.key_bucket.wait_until_ready(cost.keys, now),
    )
}

fn blocking_reason(
    config: &WriteAdmissionConfig,
    keyspace: &KeyspaceAdmissionState,
    cost: &WriteCost,
) -> WriteHardCapReason {
    let byte_blocked = !keyspace.byte_bucket.is_ready(cost.bytes);
    let key_blocked = !keyspace.key_bucket.is_ready(cost.keys);
    if byte_blocked && key_blocked {
        if cost.bytes > config.max_bytes_per_sec && cost.keys > config.max_keys_per_sec {
            WriteHardCapReason::LargeBoth
        } else {
            WriteHardCapReason::Both
        }
    } else if byte_blocked {
        if cost.bytes > config.max_bytes_per_sec {
            WriteHardCapReason::LargeBytes
        } else {
            WriteHardCapReason::Bytes
        }
    } else if key_blocked {
        if cost.keys > config.max_keys_per_sec {
            WriteHardCapReason::LargeKeys
        } else {
            WriteHardCapReason::Keys
        }
    } else {
        large_reason(config, cost)
    }
}

fn large_reason(config: &WriteAdmissionConfig, cost: &WriteCost) -> WriteHardCapReason {
    let large_bytes = cost.bytes > config.max_bytes_per_sec;
    let large_keys = cost.keys > config.max_keys_per_sec;
    match (large_bytes, large_keys) {
        (true, true) => WriteHardCapReason::LargeBoth,
        (true, false) => WriteHardCapReason::LargeBytes,
        (false, true) => WriteHardCapReason::LargeKeys,
        (false, false) => WriteHardCapReason::Bytes,
    }
}

fn record_large_admit(
    config: &WriteAdmissionConfig,
    keyspace_id: u32,
    cost: &WriteCost,
    keyspace: &KeyspaceAdmissionState,
) {
    let large_bytes = cost.bytes > config.max_bytes_per_sec;
    let large_keys = cost.keys > config.max_keys_per_sec;
    if !large_bytes && !large_keys {
        return;
    }
    if large_bytes {
        WRITE_HARD_CAP_LARGE_REQUEST_COUNTER
            .with_label_values(&["bytes"])
            .inc();
        WRITE_HARD_CAP_OVERDRAW_BYTES
            .with_label_values(&["bytes"])
            .observe(keyspace.byte_bucket.debt() as f64);
    }
    if large_keys {
        WRITE_HARD_CAP_LARGE_REQUEST_COUNTER
            .with_label_values(&["keys"])
            .inc();
        WRITE_HARD_CAP_OVERDRAW_BYTES
            .with_label_values(&["keys"])
            .observe(keyspace.key_bucket.debt() as f64);
    }
    info!(
        "write hard cap admitted large request";
        "keyspace_id" => keyspace_id,
        "estimated_write_bytes" => cost.bytes,
        "estimated_write_keys" => cost.keys,
        "max_bytes_per_sec" => config.max_bytes_per_sec,
        "max_keys_per_sec" => config.max_keys_per_sec,
        "debt_bytes_after_admit" => keyspace.byte_bucket.debt(),
        "debt_keys_after_admit" => keyspace.key_bucket.debt(),
        "drr_deficit_after_admit" => keyspace.drr_deficit,
    );
}

fn record_observe(config: &WriteAdmissionConfig, request: &QueuedWriteAdmission) {
    let reason = large_reason(config, &request.cost);
    record_admission("observe", reason.as_str());
}

fn record_admission(action: &'static str, reason: &'static str) {
    WRITE_HARD_CAP_ADMISSION_COUNTER
        .with_label_values(&[action, reason])
        .inc();
}

fn record_wait(enqueue_time: Instant, result: &'static str) {
    WRITE_HARD_CAP_WAIT_DURATION
        .with_label_values(&[result])
        .observe(enqueue_time.saturating_elapsed_secs());
}

fn refresh_gauges(state: &WriteAdmissionState) {
    WRITE_HARD_CAP_ACTIVE_KEYSPACES.set(state.keyspaces.len() as i64);
    WRITE_HARD_CAP_CONFIG_GENERATION.set(state.generation as i64);
    WRITE_HARD_CAP_QUEUED
        .with_label_values(&["requests"])
        .set(state.total_queued_requests as i64);
    WRITE_HARD_CAP_QUEUED
        .with_label_values(&["bytes"])
        .set(state.total_queued_bytes as i64);
    WRITE_HARD_CAP_QUEUED
        .with_label_values(&["keys"])
        .set(state.total_queued_keys as i64);
    WRITE_HARD_CAP_INFLIGHT
        .with_label_values(&["requests"])
        .set(state.total_inflight_requests as i64);
    WRITE_HARD_CAP_INFLIGHT
        .with_label_values(&["bytes"])
        .set(state.total_inflight_bytes as i64);
    WRITE_HARD_CAP_INFLIGHT
        .with_label_values(&["keys"])
        .set(state.total_inflight_keys as i64);
}

fn retire_idle_keyspaces(state: &mut WriteAdmissionState, now: Instant) {
    let ttl = state.config.active_keyspace_ttl;
    state.keyspaces.retain(|_, keyspace| {
        !keyspace.pending_queue.is_empty()
            || keyspace.inflight_count > 0
            || keyspace.has_debt()
            || now.saturating_duration_since(keyspace.last_active) < ttl
    });
}

fn min_instant(current: Option<Instant>, candidate: Instant) -> Option<Instant> {
    Some(current.map_or(candidate, |current| min_instant_value(current, candidate)))
}

fn min_instant_value(a: Instant, b: Instant) -> Instant {
    if a <= b { a } else { b }
}

fn max_instant(a: Instant, b: Instant) -> Instant {
    if a >= b { a } else { b }
}

#[cfg(test)]
mod tests {
    use resource_control::Config as ResourceControlConfig;
    use tikv_util::{
        config::{ReadableDuration, ReadableSize},
        deadline::Deadline,
        time::Duration,
    };

    use super::*;

    fn enforce_config() -> ResourceControlConfig {
        let mut config = ResourceControlConfig::default();
        config.write_admission.hard_cap.enabled = true;
        config.write_admission.hard_cap.mode = "enforce".to_owned();
        config.write_admission.hard_cap.max_bytes_per_sec = ReadableSize(100);
        config.write_admission.hard_cap.max_keys_per_sec = 100;
        config.write_admission.hard_cap.refill_interval = ReadableDuration::millis(100);
        config.write_admission.hard_cap.byte_burst_seconds = 1.0;
        config.write_admission.hard_cap.key_burst_seconds = 1.0;
        config.write_admission.hard_cap.max_admission_wait = ReadableDuration::millis(100);
        config
    }

    fn request(id: u64, bytes: u64, keys: u64) -> QueuedWriteAdmission {
        QueuedWriteAdmission {
            id,
            keyspace_id: 42,
            cost: WriteCost { bytes, keys },
            deadline: Deadline::from_now(Duration::from_secs(10)),
        }
    }

    #[test]
    fn test_observe_mode_does_not_create_permit() {
        let mut config = enforce_config();
        config.write_admission.hard_cap.mode = "observe".to_owned();
        let controller = WriteAdmissionController::default();
        controller.update_config(&config);

        match controller.submit(request(1, 1_000, 1_000)) {
            SubmitResult::Admit(None) => {}
            other => panic!("unexpected submit result: {:?}", other),
        }
    }

    #[test]
    fn test_large_request_creates_debt_and_blocks_next_request() {
        let controller = WriteAdmissionController::default();
        controller.update_config(&enforce_config());

        let permit = match controller.submit(request(1, 200, 1)) {
            SubmitResult::Admit(Some(permit)) => permit,
            other => panic!("unexpected first submit result: {:?}", other),
        };
        assert_eq!(permit.cost.bytes, 200);

        match controller.submit(request(2, 1, 1)) {
            SubmitResult::Queued { wake_at: Some(_) } => {}
            other => panic!("unexpected second submit result: {:?}", other),
        }
    }

    #[test]
    fn test_enforce_to_off_drains_queued_requests_without_permit() {
        let controller = WriteAdmissionController::default();
        controller.update_config(&enforce_config());

        match controller.submit(request(1, 200, 1)) {
            SubmitResult::Admit(Some(_)) => {}
            other => panic!("unexpected first submit result: {:?}", other),
        }
        match controller.submit(request(2, 1, 1)) {
            SubmitResult::Queued { .. } => {}
            other => panic!("unexpected second submit result: {:?}", other),
        }

        let outcome = controller.update_config(&ResourceControlConfig::default());
        assert_eq!(outcome.actions.len(), 1);
        match &outcome.actions[0] {
            WriteAdmissionAction::Admit { id, permit } => {
                assert_eq!(*id, 2);
                assert!(permit.is_none());
            }
            action => panic!("unexpected action: {:?}", action),
        }
    }
}
