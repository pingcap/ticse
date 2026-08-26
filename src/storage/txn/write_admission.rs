// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    cmp,
    collections::{HashMap, VecDeque},
    time::Duration,
};

use resource_control::Config as ResourceControlConfig;
use tikv_util::{deadline::Deadline, fairness::select_min_virtual_time, info, time::Instant};

use crate::storage::metrics::{
    WRITE_HARD_CAP_ACTIVE_KEYSPACES, WRITE_HARD_CAP_ADMISSION_COUNTER,
    WRITE_HARD_CAP_ADMITTED_COUNTER, WRITE_HARD_CAP_CONFIG_GENERATION, WRITE_HARD_CAP_INFLIGHT,
    WRITE_HARD_CAP_LARGE_REQUEST_COUNTER, WRITE_HARD_CAP_OVERDRAW_BYTES, WRITE_HARD_CAP_QUEUED,
    WRITE_HARD_CAP_WAIT_DURATION,
};

const VIRTUAL_TIME_SCALE: u128 = 1_000_000;
const MAX_DISPATCH_ACTIONS_PER_DRAIN: usize = 64;
const MAX_EXPIRED_ACTIONS_PER_DRAIN: usize = 64;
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
}

impl Default for WriteAdmissionConfig {
    fn default() -> Self {
        Self {
            mode: AdmissionMode::Off,
            max_bytes_per_sec: 0,
            max_keys_per_sec: 0,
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

        let max_bytes_per_sec = hard_cap.max_bytes_per_sec.0;
        let max_keys_per_sec = hard_cap.max_keys_per_sec;
        let byte_capacity = capacity(max_bytes_per_sec, hard_cap.byte_burst_seconds);
        let key_capacity = capacity(max_keys_per_sec, hard_cap.key_burst_seconds);
        Self {
            mode,
            max_bytes_per_sec,
            max_keys_per_sec,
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
    Ready,
    Fifo,
    Bytes,
    Keys,
    Both,
    LargeBytes,
    LargeKeys,
    LargeBoth,
    QueueFull,
    Timeout,
}

impl WriteHardCapReason {
    pub fn as_str(self) -> &'static str {
        match self {
            WriteHardCapReason::Ready => "write_hard_cap_ready",
            WriteHardCapReason::Fifo => "write_hard_cap_fifo",
            WriteHardCapReason::Bytes => "write_hard_cap_bytes",
            WriteHardCapReason::Keys => "write_hard_cap_keys",
            WriteHardCapReason::Both => "write_hard_cap_both",
            WriteHardCapReason::LargeBytes => "write_hard_cap_large_request_bytes",
            WriteHardCapReason::LargeKeys => "write_hard_cap_large_request_keys",
            WriteHardCapReason::LargeBoth => "write_hard_cap_large_request_both",
            WriteHardCapReason::QueueFull => "write_hard_cap_queue_full",
            WriteHardCapReason::Timeout => "write_hard_cap_timeout",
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
        amount as i128 > self.capacity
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
    metric_label: String,
    pending_queue: VecDeque<QueuedRequest>,
    byte_bucket: TokenBucket,
    key_bucket: TokenBucket,
    virtual_time: u128,
    pending_bytes: u64,
    pending_keys: u64,
    pending_count: usize,
    inflight_bytes: u64,
    inflight_keys: u64,
    inflight_count: usize,
    last_active: Instant,
}

impl KeyspaceAdmissionState {
    fn new(
        keyspace_id: u32,
        config: &WriteAdmissionConfig,
        now: Instant,
        virtual_time: u128,
    ) -> Self {
        Self {
            metric_label: keyspace_id.to_string(),
            pending_queue: VecDeque::new(),
            byte_bucket: TokenBucket::new(config.byte_capacity, config.max_bytes_per_sec, now),
            key_bucket: TokenBucket::new(config.key_capacity, config.max_keys_per_sec, now),
            virtual_time,
            pending_bytes: 0,
            pending_keys: 0,
            pending_count: 0,
            inflight_bytes: 0,
            inflight_keys: 0,
            inflight_count: 0,
            last_active: now,
        }
    }

    fn update_config(&mut self, config: &WriteAdmissionConfig) {
        self.byte_bucket
            .update_config(config.byte_capacity, config.max_bytes_per_sec);
        self.key_bucket
            .update_config(config.key_capacity, config.max_keys_per_sec);
    }

    fn refill(&mut self, now: Instant) {
        self.byte_bucket.refill(now);
        self.key_bucket.refill(now);
    }

    fn is_active(&self) -> bool {
        !self.pending_queue.is_empty() || self.inflight_count > 0
    }

    fn has_debt(&self) -> bool {
        self.byte_bucket.tokens < 0 || self.key_bucket.tokens < 0
    }
}

#[derive(Debug, Default)]
struct WriteAdmissionState {
    config: WriteAdmissionConfig,
    generation: u64,
    keyspaces: HashMap<u32, KeyspaceAdmissionState>,
    next_observe_retire_at: Option<Instant>,
    virtual_time_floor: u128,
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
        let now = Instant::now_coarse();
        let old_config = state.config.clone();
        let new_config = WriteAdmissionConfig::from_resource_control(config);
        if old_config == new_config {
            retire_idle_keyspaces(&mut state, now);
            advance_virtual_time_floor(&mut state);
            refresh_gauges(&state);
            return WriteAdmissionOutcome::default();
        }

        state.generation = state.generation.saturating_add(1);
        state.config = new_config.clone();
        state.next_observe_retire_at = None;
        WRITE_HARD_CAP_CONFIG_GENERATION.set(state.generation as i64);
        for keyspace in state.keyspaces.values_mut() {
            // Account for elapsed time at the old rate before installing the
            // new capacity and refill rate.
            keyspace.refill(now);
            keyspace.update_config(&new_config);
        }

        let mut outcome = WriteAdmissionOutcome::default();
        if old_config.is_enforce() && !new_config.is_enforce() {
            let mut drained = Vec::new();
            for keyspace in state.keyspaces.values_mut() {
                while let Some(req) = keyspace.pending_queue.pop_front() {
                    record_wait(keyspace, req.enqueue_time, "drained");
                    keyspace.pending_count = keyspace.pending_count.saturating_sub(1);
                    keyspace.pending_bytes = keyspace.pending_bytes.saturating_sub(req.cost.bytes);
                    keyspace.pending_keys = keyspace.pending_keys.saturating_sub(req.cost.keys);
                    drained.push(req);
                }
                refresh_keyspace_gauges(keyspace);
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
        } else if new_config.is_enforce() {
            outcome = Self::dispatch_locked(&mut state);
        }
        retire_idle_keyspaces(&mut state, Instant::now_coarse());
        advance_virtual_time_floor(&mut state);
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
            maybe_retire_observe_keyspaces(&mut state, now);
            let join_virtual_time = state.virtual_time_floor;
            let keyspace = state
                .keyspaces
                .entry(request.keyspace_id)
                .or_insert_with(|| {
                    KeyspaceAdmissionState::new(
                        request.keyspace_id,
                        &config,
                        now,
                        join_virtual_time,
                    )
                });
            keyspace.last_active = now;
            record_observe(&config, &request);
            record_admitted(keyspace, &request.cost);
            record_observe_large(&config, request.keyspace_id, &request.cost, keyspace);
            refresh_keyspace_gauges(keyspace);
            record_admission("admit", "observe");
            refresh_gauges(&state);
            return SubmitResult::Admit(None);
        }

        let total_queued_requests = state.total_queued_requests;
        let total_queued_bytes = state.total_queued_bytes;
        let total_queued_keys = state.total_queued_keys;
        let generation = state.generation;
        // A new or reactivated keyspace joins the current fairness frontier.
        // Unlike the read path, write admission deliberately has no bounded
        // virtual-time lag: an oversized write must keep its complete debt.
        let join_virtual_time = current_system_virtual_time(&state);
        let mut admit_permit = None;
        let mut queue_wake_at = None;
        let mut reject_reason = None;
        let mut admitted_cost = None;
        let mut queued_cost = None;
        {
            let keyspace = state
                .keyspaces
                .entry(request.keyspace_id)
                .or_insert_with(|| {
                    KeyspaceAdmissionState::new(
                        request.keyspace_id,
                        &config,
                        now,
                        join_virtual_time,
                    )
                });
            if !keyspace.is_active() {
                keyspace.virtual_time = keyspace.virtual_time.max(join_virtual_time);
            }
            keyspace.refill(now);
            keyspace.last_active = now;

            if keyspace.pending_queue.is_empty() && buckets_ready(keyspace, &request.cost) {
                // Reserve tokens and charge every enforce-mode fast-path admit
                // while holding the same lifecycle lock used by queued work.
                reserve_buckets(keyspace, &request.cost);
                charge_virtual_time(&config, keyspace, &request.cost);
                keyspace.inflight_count += 1;
                keyspace.inflight_bytes =
                    keyspace.inflight_bytes.saturating_add(request.cost.bytes);
                keyspace.inflight_keys = keyspace.inflight_keys.saturating_add(request.cost.keys);
                record_large_admit(&config, request.keyspace_id, &request.cost, keyspace);
                record_admitted(keyspace, &request.cost);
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
                queue_wake_at = Some(min_instant_value(
                    next_keyspace_wake_at(keyspace, now),
                    admission_deadline,
                ));
                record_admission(
                    "queue",
                    queue_reason(&config, keyspace, &request.cost).as_str(),
                );
                queued_cost = Some(request.cost);
            }
            refresh_keyspace_gauges(keyspace);
        }

        if let Some(cost) = admitted_cost {
            state.total_inflight_requests += 1;
            state.total_inflight_bytes = state.total_inflight_bytes.saturating_add(cost.bytes);
            state.total_inflight_keys = state.total_inflight_keys.saturating_add(cost.keys);
            record_admission("admit", admission_reason(&config, &cost).as_str());
        }
        if let Some(cost) = queued_cost {
            state.total_queued_requests += 1;
            state.total_queued_bytes = state.total_queued_bytes.saturating_add(cost.bytes);
            state.total_queued_keys = state.total_queued_keys.saturating_add(cost.keys);
        }
        advance_virtual_time_floor(&mut state);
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
        let now = Instant::now_coarse();
        if let Some(keyspace) = state.keyspaces.get_mut(&permit.keyspace_id) {
            keyspace.inflight_count = keyspace.inflight_count.saturating_sub(1);
            keyspace.inflight_bytes = keyspace.inflight_bytes.saturating_sub(permit.cost.bytes);
            keyspace.inflight_keys = keyspace.inflight_keys.saturating_sub(permit.cost.keys);
            keyspace.last_active = now;
            refresh_keyspace_gauges(keyspace);
        }
        state.total_inflight_requests = state.total_inflight_requests.saturating_sub(1);
        state.total_inflight_bytes = state.total_inflight_bytes.saturating_sub(permit.cost.bytes);
        state.total_inflight_keys = state.total_inflight_keys.saturating_sub(permit.cost.keys);

        let outcome = if state.config.is_enforce() {
            Self::dispatch_locked(&mut state)
        } else {
            WriteAdmissionOutcome::default()
        };
        retire_idle_keyspaces(&mut state, Instant::now_coarse());
        advance_virtual_time_floor(&mut state);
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
        retire_idle_keyspaces(&mut state, Instant::now_coarse());
        advance_virtual_time_floor(&mut state);
        refresh_gauges(&state);
        outcome
    }

    fn dispatch_locked(state: &mut WriteAdmissionState) -> WriteAdmissionOutcome {
        let mut outcome = WriteAdmissionOutcome::default();
        let now = Instant::now_coarse();
        let config = state.config.clone();
        let generation = state.generation;

        // Give an already-ready peer one dispatch opportunity before timeout
        // cleanup. Expired heads use an independent bounded budget below, so a
        // low-VT timeout backlog cannot consume the fair-dispatch batch.
        let mut dispatched =
            Self::dispatch_ready_locked(state, now, &config, generation, &mut outcome, 1);
        let expired = Self::cleanup_expired_locked(state, now, &mut outcome);
        if dispatched > 0 || expired > 0 {
            dispatched += Self::dispatch_ready_locked(
                state,
                now,
                &config,
                generation,
                &mut outcome,
                MAX_DISPATCH_ACTIONS_PER_DRAIN - dispatched,
            );
        }

        let has_pending = state
            .keyspaces
            .values()
            .any(|keyspace| !keyspace.pending_queue.is_empty());
        let expired_cleanup_limited = expired == MAX_EXPIRED_ACTIONS_PER_DRAIN
            && state.keyspaces.values().any(|keyspace| {
                keyspace
                    .pending_queue
                    .front()
                    .is_some_and(|head| request_expired(head, now))
            });
        if (dispatched == MAX_DISPATCH_ACTIONS_PER_DRAIN && has_pending) || expired_cleanup_limited
        {
            outcome.wake_at = min_instant(outcome.wake_at, now);
        }
        outcome
    }

    fn dispatch_ready_locked(
        state: &mut WriteAdmissionState,
        now: Instant,
        config: &WriteAdmissionConfig,
        generation: u64,
        outcome: &mut WriteAdmissionOutcome,
        limit: usize,
    ) -> usize {
        let mut candidates = Vec::new();
        let mut dispatched = 0;

        while dispatched < limit {
            candidates.clear();
            let mut scan_wake_at = None;

            // Refill and classify each non-empty keyspace once. This preserves
            // token-aware skip semantics without repeatedly rescanning every
            // already-blocked keyspace when all tenants are throttled.
            for (&keyspace_id, keyspace) in &mut state.keyspaces {
                let Some(head) = keyspace.pending_queue.front().cloned() else {
                    continue;
                };
                keyspace.refill(now);
                keyspace.last_active = now;
                if request_expired(&head, now) {
                    continue;
                }
                if buckets_ready(keyspace, &head.cost) {
                    candidates.push((keyspace_id, keyspace.virtual_time));
                } else {
                    // Per-keyspace token gates are independent. A blocked
                    // keyspace contributes its wake time but does not stall a
                    // ready peer with a larger virtual time.
                    let wake_at = min_instant_value(
                        next_bucket_wake_at(keyspace, &head.cost, now),
                        head.admission_deadline,
                    );
                    scan_wake_at = min_instant(scan_wake_at, wake_at);
                }
            }

            if let Some(wake_at) = scan_wake_at {
                outcome.wake_at = min_instant(outcome.wake_at, wake_at);
            }
            let Some((keyspace_id, _)) =
                select_min_virtual_time(candidates.iter().copied(), |candidate| candidate.1)
            else {
                break;
            };

            let req = {
                let keyspace = state.keyspaces.get_mut(&keyspace_id).unwrap();
                let req = keyspace.pending_queue.pop_front().unwrap();
                keyspace.pending_count = keyspace.pending_count.saturating_sub(1);
                keyspace.pending_bytes = keyspace.pending_bytes.saturating_sub(req.cost.bytes);
                keyspace.pending_keys = keyspace.pending_keys.saturating_sub(req.cost.keys);

                debug_assert!(buckets_ready(keyspace, &req.cost));
                record_wait(keyspace, req.enqueue_time, "admit");
                reserve_buckets(keyspace, &req.cost);
                charge_virtual_time(config, keyspace, &req.cost);
                keyspace.inflight_count += 1;
                keyspace.inflight_bytes = keyspace.inflight_bytes.saturating_add(req.cost.bytes);
                keyspace.inflight_keys = keyspace.inflight_keys.saturating_add(req.cost.keys);
                let permit = WriteAdmissionPermit {
                    keyspace_id,
                    cost: req.cost,
                    generation,
                };
                record_large_admit(config, keyspace_id, &req.cost, keyspace);
                record_admitted(keyspace, &req.cost);
                outcome.actions.push(WriteAdmissionAction::Admit {
                    id: req.id,
                    permit: Some(permit),
                });
                refresh_keyspace_gauges(keyspace);
                req
            };

            state.total_queued_requests = state.total_queued_requests.saturating_sub(1);
            state.total_queued_bytes = state.total_queued_bytes.saturating_sub(req.cost.bytes);
            state.total_queued_keys = state.total_queued_keys.saturating_sub(req.cost.keys);
            state.total_inflight_requests += 1;
            state.total_inflight_bytes = state.total_inflight_bytes.saturating_add(req.cost.bytes);
            state.total_inflight_keys = state.total_inflight_keys.saturating_add(req.cost.keys);
            record_admission("admit", "queued");
            dispatched += 1;
        }
        dispatched
    }

    fn cleanup_expired_locked(
        state: &mut WriteAdmissionState,
        now: Instant,
        outcome: &mut WriteAdmissionOutcome,
    ) -> usize {
        let mut cleaned = 0;
        while cleaned < MAX_EXPIRED_ACTIONS_PER_DRAIN {
            let Some(keyspace_id) = state
                .keyspaces
                .iter()
                .filter_map(|(&keyspace_id, keyspace)| {
                    let head = keyspace.pending_queue.front()?;
                    request_expired(head, now).then_some((keyspace_id, head.admission_deadline))
                })
                .min_by(
                    |(left_keyspace_id, left_deadline), (right_keyspace_id, right_deadline)| {
                        if left_deadline < right_deadline {
                            cmp::Ordering::Less
                        } else if left_deadline > right_deadline {
                            cmp::Ordering::Greater
                        } else {
                            left_keyspace_id.cmp(right_keyspace_id)
                        }
                    },
                )
                .map(|(keyspace_id, _)| keyspace_id)
            else {
                break;
            };

            let req = {
                let keyspace = state.keyspaces.get_mut(&keyspace_id).unwrap();
                keyspace.refill(now);
                keyspace.last_active = now;
                let req = keyspace.pending_queue.pop_front().unwrap();
                keyspace.pending_count = keyspace.pending_count.saturating_sub(1);
                keyspace.pending_bytes = keyspace.pending_bytes.saturating_sub(req.cost.bytes);
                keyspace.pending_keys = keyspace.pending_keys.saturating_sub(req.cost.keys);
                record_wait(keyspace, req.enqueue_time, "reject");
                refresh_keyspace_gauges(keyspace);
                req
            };

            state.total_queued_requests = state.total_queued_requests.saturating_sub(1);
            state.total_queued_bytes = state.total_queued_bytes.saturating_sub(req.cost.bytes);
            state.total_queued_keys = state.total_queued_keys.saturating_sub(req.cost.keys);
            record_admission("reject", "timeout");
            outcome.actions.push(WriteAdmissionAction::Reject {
                id: req.id,
                reason: WriteHardCapReason::Timeout,
            });
            cleaned += 1;
        }
        cleaned
    }
}

fn capacity(rate: u64, burst_seconds: f64) -> i128 {
    ((rate as f64) * burst_seconds).ceil().min(i128::MAX as f64) as i128
}

fn normalized_cost(amount: u64, quota: u64) -> u128 {
    (amount as u128)
        .saturating_mul(VIRTUAL_TIME_SCALE)
        .div_ceil(quota.max(1) as u128)
}

fn request_dominant_cost(config: &WriteAdmissionConfig, cost: &WriteCost) -> u128 {
    cmp::max(
        normalized_cost(cost.bytes, config.max_bytes_per_sec),
        normalized_cost(cost.keys, config.max_keys_per_sec),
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

fn effective_admission_deadline(deadline: Deadline, max_wait: Duration, now: Instant) -> Instant {
    let wait = deadline
        .check()
        .map_or(Duration::ZERO, |remaining| remaining.min(max_wait));
    now + wait
}

fn request_expired(request: &QueuedRequest, now: Instant) -> bool {
    now >= request.admission_deadline || request.deadline.check().is_err()
}

fn buckets_ready(keyspace: &KeyspaceAdmissionState, cost: &WriteCost) -> bool {
    keyspace.byte_bucket.is_ready(cost.bytes) && keyspace.key_bucket.is_ready(cost.keys)
}

fn reserve_buckets(keyspace: &mut KeyspaceAdmissionState, cost: &WriteCost) {
    keyspace.byte_bucket.reserve(cost.bytes);
    keyspace.key_bucket.reserve(cost.keys);
}

fn charge_virtual_time(
    config: &WriteAdmissionConfig,
    keyspace: &mut KeyspaceAdmissionState,
    cost: &WriteCost,
) {
    keyspace.virtual_time = keyspace
        .virtual_time
        .saturating_add(request_dominant_cost(config, cost));
}

fn current_system_virtual_time(state: &WriteAdmissionState) -> u128 {
    select_min_virtual_time(
        state
            .keyspaces
            .values()
            .filter(|keyspace| keyspace.is_active()),
        |keyspace| keyspace.virtual_time,
    )
    .map_or(state.virtual_time_floor, |keyspace| {
        state.virtual_time_floor.max(keyspace.virtual_time)
    })
}

fn advance_virtual_time_floor(state: &mut WriteAdmissionState) {
    // Keep the join frontier monotonic even when the last active keyspace
    // retires, so idle or newly created keyspaces cannot accumulate credit.
    state.virtual_time_floor = current_system_virtual_time(state);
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

fn next_keyspace_wake_at(keyspace: &KeyspaceAdmissionState, now: Instant) -> Instant {
    keyspace
        .pending_queue
        .front()
        .map(|request| next_bucket_wake_at(keyspace, &request.cost, now))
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
    let (large_bytes, large_keys) = large_dimensions(config, cost);
    if byte_blocked && key_blocked {
        if large_bytes && large_keys {
            WriteHardCapReason::LargeBoth
        } else {
            WriteHardCapReason::Both
        }
    } else if byte_blocked {
        if large_bytes {
            WriteHardCapReason::LargeBytes
        } else {
            WriteHardCapReason::Bytes
        }
    } else if key_blocked {
        if large_keys {
            WriteHardCapReason::LargeKeys
        } else {
            WriteHardCapReason::Keys
        }
    } else {
        admission_reason(config, cost)
    }
}

fn queue_reason(
    config: &WriteAdmissionConfig,
    keyspace: &KeyspaceAdmissionState,
    cost: &WriteCost,
) -> WriteHardCapReason {
    if buckets_ready(keyspace, cost) {
        WriteHardCapReason::Fifo
    } else {
        blocking_reason(config, keyspace, cost)
    }
}

fn admission_reason(config: &WriteAdmissionConfig, cost: &WriteCost) -> WriteHardCapReason {
    let (large_bytes, large_keys) = large_dimensions(config, cost);
    match (large_bytes, large_keys) {
        (true, true) => WriteHardCapReason::LargeBoth,
        (true, false) => WriteHardCapReason::LargeBytes,
        (false, true) => WriteHardCapReason::LargeKeys,
        (false, false) => WriteHardCapReason::Ready,
    }
}

fn large_dimensions(config: &WriteAdmissionConfig, cost: &WriteCost) -> (bool, bool) {
    (
        cost.bytes > config.max_bytes_per_sec || cost.bytes as i128 > config.byte_capacity,
        cost.keys > config.max_keys_per_sec || cost.keys as i128 > config.key_capacity,
    )
}

fn record_large_admit(
    config: &WriteAdmissionConfig,
    keyspace_id: u32,
    cost: &WriteCost,
    keyspace: &KeyspaceAdmissionState,
) {
    let (large_bytes, large_keys) = large_dimensions(config, cost);
    let overdraw_bytes = cost.bytes as i128 > config.byte_capacity;
    let overdraw_keys = cost.keys as i128 > config.key_capacity;
    if !large_bytes && !large_keys {
        return;
    }
    if large_bytes {
        WRITE_HARD_CAP_LARGE_REQUEST_COUNTER
            .with_label_values(&[&keyspace.metric_label, "bytes"])
            .inc();
        if overdraw_bytes {
            WRITE_HARD_CAP_OVERDRAW_BYTES
                .with_label_values(&[&keyspace.metric_label, "bytes"])
                .observe(keyspace.byte_bucket.debt() as f64);
        }
    }
    if large_keys {
        WRITE_HARD_CAP_LARGE_REQUEST_COUNTER
            .with_label_values(&[&keyspace.metric_label, "keys"])
            .inc();
        if overdraw_keys {
            WRITE_HARD_CAP_OVERDRAW_BYTES
                .with_label_values(&[&keyspace.metric_label, "keys"])
                .observe(keyspace.key_bucket.debt() as f64);
        }
    }
    info!(
        "write hard cap admitted large request";
        "keyspace_id" => keyspace_id,
        "estimated_write_bytes" => cost.bytes,
        "estimated_write_keys" => cost.keys,
        "max_bytes_per_sec" => config.max_bytes_per_sec,
        "max_keys_per_sec" => config.max_keys_per_sec,
        "byte_capacity" => config.byte_capacity,
        "key_capacity" => config.key_capacity,
        "overdraw_bytes" => overdraw_bytes,
        "overdraw_keys" => overdraw_keys,
        "debt_bytes_after_admit" => keyspace.byte_bucket.debt(),
        "debt_keys_after_admit" => keyspace.key_bucket.debt(),
        "virtual_time_after_admit" => keyspace.virtual_time,
    );
}

fn record_observe_large(
    config: &WriteAdmissionConfig,
    keyspace_id: u32,
    cost: &WriteCost,
    keyspace: &KeyspaceAdmissionState,
) {
    let (large_bytes, large_keys) = large_dimensions(config, cost);
    if !large_bytes && !large_keys {
        return;
    }

    let byte_overdraw = (cost.bytes as i128)
        .saturating_sub(config.byte_capacity)
        .max(0);
    let key_overdraw = (cost.keys as i128)
        .saturating_sub(config.key_capacity)
        .max(0);
    if large_bytes {
        WRITE_HARD_CAP_LARGE_REQUEST_COUNTER
            .with_label_values(&[&keyspace.metric_label, "bytes"])
            .inc();
        if byte_overdraw > 0 {
            WRITE_HARD_CAP_OVERDRAW_BYTES
                .with_label_values(&[&keyspace.metric_label, "bytes"])
                .observe(byte_overdraw as f64);
        }
    }
    if large_keys {
        WRITE_HARD_CAP_LARGE_REQUEST_COUNTER
            .with_label_values(&[&keyspace.metric_label, "keys"])
            .inc();
        if key_overdraw > 0 {
            WRITE_HARD_CAP_OVERDRAW_BYTES
                .with_label_values(&[&keyspace.metric_label, "keys"])
                .observe(key_overdraw as f64);
        }
    }
    info!(
        "write hard cap observed large request";
        "keyspace_id" => keyspace_id,
        "estimated_write_bytes" => cost.bytes,
        "estimated_write_keys" => cost.keys,
        "max_bytes_per_sec" => config.max_bytes_per_sec,
        "max_keys_per_sec" => config.max_keys_per_sec,
        "byte_capacity" => config.byte_capacity,
        "key_capacity" => config.key_capacity,
        "hypothetical_overdraw_bytes" => byte_overdraw,
        "hypothetical_overdraw_keys" => key_overdraw,
    );
}

fn record_observe(config: &WriteAdmissionConfig, request: &QueuedWriteAdmission) {
    let reason = admission_reason(config, &request.cost);
    record_admission("observe", reason.as_str());
}

fn record_admission(action: &'static str, reason: &'static str) {
    WRITE_HARD_CAP_ADMISSION_COUNTER
        .with_label_values(&[action, reason])
        .inc();
}

fn record_admitted(keyspace: &KeyspaceAdmissionState, cost: &WriteCost) {
    WRITE_HARD_CAP_ADMITTED_COUNTER
        .with_label_values(&[&keyspace.metric_label, "requests"])
        .inc();
    WRITE_HARD_CAP_ADMITTED_COUNTER
        .with_label_values(&[&keyspace.metric_label, "bytes"])
        .inc_by(cost.bytes);
    WRITE_HARD_CAP_ADMITTED_COUNTER
        .with_label_values(&[&keyspace.metric_label, "keys"])
        .inc_by(cost.keys);
}

fn record_wait(keyspace: &KeyspaceAdmissionState, enqueue_time: Instant, result: &'static str) {
    WRITE_HARD_CAP_WAIT_DURATION
        .with_label_values(&[&keyspace.metric_label, result])
        .observe(enqueue_time.saturating_elapsed_secs());
}

fn refresh_gauges(state: &WriteAdmissionState) {
    WRITE_HARD_CAP_ACTIVE_KEYSPACES.set(state.keyspaces.len() as i64);
    WRITE_HARD_CAP_CONFIG_GENERATION.set(state.generation as i64);
}

fn refresh_keyspace_gauges(keyspace: &KeyspaceAdmissionState) {
    WRITE_HARD_CAP_QUEUED
        .with_label_values(&[&keyspace.metric_label, "requests"])
        .set(keyspace.pending_count as i64);
    WRITE_HARD_CAP_QUEUED
        .with_label_values(&[&keyspace.metric_label, "bytes"])
        .set(keyspace.pending_bytes as i64);
    WRITE_HARD_CAP_QUEUED
        .with_label_values(&[&keyspace.metric_label, "keys"])
        .set(keyspace.pending_keys as i64);
    WRITE_HARD_CAP_INFLIGHT
        .with_label_values(&[&keyspace.metric_label, "requests"])
        .set(keyspace.inflight_count as i64);
    WRITE_HARD_CAP_INFLIGHT
        .with_label_values(&[&keyspace.metric_label, "bytes"])
        .set(keyspace.inflight_bytes as i64);
    WRITE_HARD_CAP_INFLIGHT
        .with_label_values(&[&keyspace.metric_label, "keys"])
        .set(keyspace.inflight_keys as i64);
}

fn remove_keyspace_metrics(keyspace_id: u32) {
    let keyspace_label = keyspace_id.to_string();
    for dimension in ["requests", "bytes", "keys"] {
        let _ = WRITE_HARD_CAP_ADMITTED_COUNTER.remove_label_values(&[&keyspace_label, dimension]);
        let _ = WRITE_HARD_CAP_QUEUED.remove_label_values(&[&keyspace_label, dimension]);
        let _ = WRITE_HARD_CAP_INFLIGHT.remove_label_values(&[&keyspace_label, dimension]);
    }
    for dimension in ["bytes", "keys"] {
        let _ =
            WRITE_HARD_CAP_LARGE_REQUEST_COUNTER.remove_label_values(&[&keyspace_label, dimension]);
        let _ = WRITE_HARD_CAP_OVERDRAW_BYTES.remove_label_values(&[&keyspace_label, dimension]);
    }
    for result in ["admit", "reject", "drained"] {
        let _ = WRITE_HARD_CAP_WAIT_DURATION.remove_label_values(&[&keyspace_label, result]);
    }
}

fn maybe_retire_observe_keyspaces(state: &mut WriteAdmissionState, now: Instant) {
    if state
        .next_observe_retire_at
        .is_some_and(|retire_at| now < retire_at)
    {
        return;
    }
    retire_idle_keyspaces(state, now);
    state.next_observe_retire_at = Some(now + state.config.active_keyspace_ttl);
}

fn retire_idle_keyspaces(state: &mut WriteAdmissionState, now: Instant) {
    let ttl = state.config.active_keyspace_ttl;
    let keep_debt = state.config.is_enforce();
    state.keyspaces.retain(|&keyspace_id, keyspace| {
        keyspace.refill(now);
        let keep = !keyspace.pending_queue.is_empty()
            || keyspace.inflight_count > 0
            || (keep_debt && keyspace.has_debt())
            || now.saturating_duration_since(keyspace.last_active) < ttl;
        if !keep {
            remove_keyspace_metrics(keyspace_id);
        }
        keep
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
        config.write_admission.hard_cap.byte_burst_seconds = 1.0;
        config.write_admission.hard_cap.key_burst_seconds = 1.0;
        config.write_admission.hard_cap.max_admission_wait = ReadableDuration::millis(100);
        config
    }

    fn request(id: u64, bytes: u64, keys: u64) -> QueuedWriteAdmission {
        request_for(id, 42, bytes, keys)
    }

    fn request_for(id: u64, keyspace_id: u32, bytes: u64, keys: u64) -> QueuedWriteAdmission {
        QueuedWriteAdmission {
            id,
            keyspace_id,
            cost: WriteCost { bytes, keys },
            deadline: Deadline::from_now(Duration::from_secs(10)),
        }
    }

    fn admitted_permit(result: SubmitResult) -> WriteAdmissionPermit {
        match result {
            SubmitResult::Admit(Some(permit)) => permit,
            other => panic!("unexpected submit result: {:?}", other),
        }
    }

    fn assert_queued(result: SubmitResult) {
        match result {
            SubmitResult::Queued { .. } => {}
            other => panic!("unexpected submit result: {:?}", other),
        }
    }

    fn action_id(action: &WriteAdmissionAction) -> u64 {
        match action {
            WriteAdmissionAction::Admit { id, .. } | WriteAdmissionAction::Reject { id, .. } => *id,
        }
    }

    fn freeze_bucket_tokens(keyspace: &mut KeyspaceAdmissionState, tokens: i128) {
        keyspace.byte_bucket.tokens = tokens;
        keyspace.key_bucket.tokens = tokens;
        let future = Instant::now_coarse() + Duration::from_secs(60);
        keyspace.byte_bucket.last_refill = future;
        keyspace.key_bucket.last_refill = future;
    }

    fn make_all_buckets_ready(state: &mut WriteAdmissionState) {
        for keyspace in state.keyspaces.values_mut() {
            let tokens = cmp::max(keyspace.byte_bucket.capacity, keyspace.key_bucket.capacity);
            freeze_bucket_tokens(keyspace, tokens);
        }
    }

    #[test]
    fn test_observe_mode_records_preview_without_permit_or_tokens() {
        const KEYSPACE_ID: u32 = u32::MAX - 1;
        const NEXT_KEYSPACE_ID: u32 = u32::MAX - 2;

        remove_keyspace_metrics(KEYSPACE_ID);
        remove_keyspace_metrics(NEXT_KEYSPACE_ID);
        let mut config = enforce_config();
        config.write_admission.hard_cap.mode = "observe".to_owned();
        config.write_admission.active_keyspace_ttl = ReadableDuration::secs(1);
        let controller = WriteAdmissionController::default();
        controller.update_config(&config);

        match controller.submit(request_for(1, KEYSPACE_ID, 1_000, 1_000)) {
            SubmitResult::Admit(None) => {}
            other => panic!("unexpected submit result: {:?}", other),
        }
        let keyspace_label = KEYSPACE_ID.to_string();
        {
            let state = controller.state.lock();
            let keyspace = &state.keyspaces[&KEYSPACE_ID];
            assert_eq!(keyspace.byte_bucket.tokens, keyspace.byte_bucket.capacity);
            assert_eq!(keyspace.key_bucket.tokens, keyspace.key_bucket.capacity);
            assert_eq!(keyspace.pending_count, 0);
            assert_eq!(keyspace.inflight_count, 0);
        }
        assert_eq!(
            WRITE_HARD_CAP_ADMITTED_COUNTER
                .get_metric_with_label_values(&[&keyspace_label, "bytes"])
                .unwrap()
                .get(),
            1_000
        );
        assert_eq!(
            WRITE_HARD_CAP_LARGE_REQUEST_COUNTER
                .get_metric_with_label_values(&[&keyspace_label, "bytes"])
                .unwrap()
                .get(),
            1
        );
        let byte_overdraw = WRITE_HARD_CAP_OVERDRAW_BYTES
            .get_metric_with_label_values(&[&keyspace_label, "bytes"])
            .unwrap();
        assert_eq!(byte_overdraw.get_sample_count(), 1);
        assert_eq!(byte_overdraw.get_sample_sum(), 900.0);

        {
            let mut state = controller.state.lock();
            state.keyspaces.get_mut(&KEYSPACE_ID).unwrap().last_active =
                Instant::now_coarse() - Duration::from_secs(2);
            state.next_observe_retire_at = Some(Instant::now_coarse() - Duration::from_secs(1));
        }
        assert!(matches!(
            controller.submit(request_for(2, NEXT_KEYSPACE_ID, 1, 1)),
            SubmitResult::Admit(None)
        ));
        assert!(!controller.state.lock().keyspaces.contains_key(&KEYSPACE_ID));
        assert!(
            WRITE_HARD_CAP_ADMITTED_COUNTER
                .remove_label_values(&[&keyspace_label, "bytes"])
                .is_err()
        );
        remove_keyspace_metrics(NEXT_KEYSPACE_ID);
    }

    #[test]
    fn test_ready_and_fifo_reasons_are_not_reported_as_byte_cap() {
        let config = WriteAdmissionConfig::from_resource_control(&enforce_config());
        let now = Instant::now_coarse();
        let mut keyspace = KeyspaceAdmissionState::new(42, &config, now, 0);
        let cost = WriteCost { bytes: 1, keys: 1 };

        assert_eq!(admission_reason(&config, &cost), WriteHardCapReason::Ready);
        assert_eq!(
            queue_reason(&config, &keyspace, &cost),
            WriteHardCapReason::Fifo
        );
        keyspace.byte_bucket.tokens = 0;
        assert_eq!(
            queue_reason(&config, &keyspace, &cost),
            WriteHardCapReason::Bytes
        );
    }

    #[test]
    fn test_large_reason_includes_capacity_overdraw_below_per_second_quota() {
        let mut resource_config = enforce_config();
        resource_config.write_admission.hard_cap.byte_burst_seconds = 0.5;
        let config = WriteAdmissionConfig::from_resource_control(&resource_config);
        let cost = WriteCost { bytes: 75, keys: 1 };

        assert!(cost.bytes < config.max_bytes_per_sec);
        assert!(cost.bytes as i128 > config.byte_capacity);
        assert_eq!(large_dimensions(&config, &cost), (true, false));
        assert_eq!(
            admission_reason(&config, &cost),
            WriteHardCapReason::LargeBytes
        );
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
    fn test_request_larger_than_burst_capacity_can_overdraw_full_bucket() {
        let mut config = enforce_config();
        config.write_admission.hard_cap.byte_burst_seconds = 0.5;
        config.write_admission.hard_cap.key_burst_seconds = 0.5;
        let controller = WriteAdmissionController::default();
        controller.update_config(&config);

        let permit = admitted_permit(controller.submit(request(1, 75, 1)));
        assert_eq!(permit.cost.bytes, 75);
        assert_eq!(
            controller.state.lock().keyspaces[&42].byte_bucket.tokens,
            -25
        );
        assert_queued(controller.submit(request(2, 1, 1)));
    }

    #[test]
    fn test_idle_overdraw_debt_refills_before_ttl_retirement() {
        let mut config = enforce_config();
        config.write_admission.active_keyspace_ttl = ReadableDuration::secs(1);
        let controller = WriteAdmissionController::default();
        controller.update_config(&config);

        let permit = admitted_permit(controller.submit(request(1, 200, 1)));
        assert!(controller.finish(permit).actions.is_empty());
        {
            let mut state = controller.state.lock();
            let keyspace = state.keyspaces.get_mut(&42).unwrap();
            assert_eq!(keyspace.byte_bucket.tokens, -100);
            let past = Instant::now_coarse() - Duration::from_secs(2);
            keyspace.last_active = past;
            keyspace.byte_bucket.last_refill = past;
        }

        assert!(controller.dispatch().actions.is_empty());
        assert!(!controller.state.lock().keyspaces.contains_key(&42));
    }

    #[test]
    fn test_keyspace_metrics_track_admission_and_retire_labels() {
        const KEYSPACE_ID: u32 = u32::MAX;

        remove_keyspace_metrics(KEYSPACE_ID);
        let mut config = enforce_config();
        config.write_admission.active_keyspace_ttl = ReadableDuration::secs(1);
        let controller = WriteAdmissionController::default();
        controller.update_config(&config);

        let permit = admitted_permit(controller.submit(request_for(1, KEYSPACE_ID, 5, 7)));
        let keyspace_label = KEYSPACE_ID.to_string();
        assert_eq!(
            WRITE_HARD_CAP_ADMITTED_COUNTER
                .get_metric_with_label_values(&[&keyspace_label, "requests"])
                .unwrap()
                .get(),
            1
        );
        assert_eq!(
            WRITE_HARD_CAP_ADMITTED_COUNTER
                .get_metric_with_label_values(&[&keyspace_label, "bytes"])
                .unwrap()
                .get(),
            5
        );
        assert_eq!(
            WRITE_HARD_CAP_INFLIGHT
                .get_metric_with_label_values(&[&keyspace_label, "requests"])
                .unwrap()
                .get(),
            1
        );

        assert!(controller.finish(permit).actions.is_empty());
        {
            let mut state = controller.state.lock();
            state.keyspaces.get_mut(&KEYSPACE_ID).unwrap().last_active =
                Instant::now_coarse() - Duration::from_secs(2);
        }
        assert!(controller.dispatch().actions.is_empty());
        assert!(!controller.state.lock().keyspaces.contains_key(&KEYSPACE_ID));
        assert!(
            WRITE_HARD_CAP_ADMITTED_COUNTER
                .remove_label_values(&[&keyspace_label, "requests"])
                .is_err()
        );
        assert!(
            WRITE_HARD_CAP_INFLIGHT
                .remove_label_values(&[&keyspace_label, "requests"])
                .is_err()
        );
    }

    #[test]
    fn test_mode_switch_retires_expired_idle_state_even_with_debt() {
        let mut config = enforce_config();
        config.write_admission.active_keyspace_ttl = ReadableDuration::secs(1);
        let controller = WriteAdmissionController::default();
        controller.update_config(&config);

        let permit = admitted_permit(controller.submit(request(1, 200, 1)));
        assert!(controller.finish(permit).actions.is_empty());
        {
            let mut state = controller.state.lock();
            let keyspace = state.keyspaces.get_mut(&42).unwrap();
            keyspace.last_active = Instant::now_coarse() - Duration::from_secs(2);
            freeze_bucket_tokens(keyspace, -100);
        }

        config.write_admission.hard_cap.enabled = false;
        assert!(controller.update_config(&config).actions.is_empty());
        assert!(!controller.state.lock().keyspaces.contains_key(&42));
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

    #[test]
    fn test_normalized_dominant_cost_uses_ceiling_and_wide_arithmetic() {
        let config = WriteAdmissionConfig {
            max_bytes_per_sec: 3,
            max_keys_per_sec: 7,
            ..WriteAdmissionConfig::default()
        };

        assert_eq!(normalized_cost(1, 3), 333_334);
        assert_eq!(normalized_cost(8, 7), 1_142_858);
        assert_eq!(
            request_dominant_cost(&config, &WriteCost { bytes: 1, keys: 8 }),
            1_142_858
        );
        assert_eq!(
            normalized_cost(u64::MAX, 1),
            u64::MAX as u128 * VIRTUAL_TIME_SCALE
        );
    }

    #[test]
    fn test_dispatch_selects_smallest_cumulative_virtual_time() {
        let controller = WriteAdmissionController::default();
        controller.update_config(&enforce_config());

        admitted_permit(controller.submit(request_for(1, 1, 200, 1)));
        assert_queued(controller.submit(request_for(2, 1, 1, 1)));
        admitted_permit(controller.submit(request_for(3, 2, 1, 300)));
        assert_queued(controller.submit(request_for(4, 2, 1, 1)));

        {
            let mut state = controller.state.lock();
            assert_eq!(state.keyspaces[&1].virtual_time, 2_000_000);
            assert_eq!(state.keyspaces[&2].virtual_time, 5_000_000);
            make_all_buckets_ready(&mut state);
        }

        let outcome = controller.dispatch();
        assert_eq!(outcome.actions.len(), 2);
        assert_eq!(action_id(&outcome.actions[0]), 2);
        assert_eq!(action_id(&outcome.actions[1]), 4);
    }

    #[test]
    fn test_dispatch_skips_blocked_minimum_virtual_time_keyspace() {
        let controller = WriteAdmissionController::default();
        controller.update_config(&enforce_config());

        admitted_permit(controller.submit(request_for(1, 1, 200, 1)));
        assert_queued(controller.submit(request_for(2, 1, 1, 1)));
        admitted_permit(controller.submit(request_for(3, 2, 1, 300)));
        assert_queued(controller.submit(request_for(4, 2, 1, 1)));

        {
            let mut state = controller.state.lock();
            freeze_bucket_tokens(state.keyspaces.get_mut(&1).unwrap(), 0);
            let keyspace = state.keyspaces.get_mut(&2).unwrap();
            let ready_tokens =
                cmp::max(keyspace.byte_bucket.capacity, keyspace.key_bucket.capacity);
            freeze_bucket_tokens(keyspace, ready_tokens);
        }

        let outcome = controller.dispatch();
        assert_eq!(outcome.actions.len(), 1);
        assert_eq!(action_id(&outcome.actions[0]), 4);
        assert!(outcome.wake_at.is_some());
    }

    #[test]
    fn test_expired_low_vt_backlog_does_not_consume_ready_peer_dispatch_budget() {
        let controller = WriteAdmissionController::default();
        controller.update_config(&enforce_config());

        admitted_permit(controller.submit(request_for(1, 1, 200, 1)));
        for id in 10..=74 {
            assert_queued(controller.submit(request_for(id, 1, 1, 1)));
        }
        admitted_permit(controller.submit(request_for(2, 2, 500, 1)));
        assert_queued(controller.submit(request_for(1_000, 2, 1, 1)));

        {
            let mut state = controller.state.lock();
            let now = Instant::now_coarse();
            let low_vt = state.keyspaces.get_mut(&1).unwrap();
            low_vt.virtual_time = 0;
            freeze_bucket_tokens(low_vt, -10_000);
            for request in &mut low_vt.pending_queue {
                request.admission_deadline = now;
            }

            let ready_peer = state.keyspaces.get_mut(&2).unwrap();
            ready_peer.virtual_time = 10 * VIRTUAL_TIME_SCALE;
            freeze_bucket_tokens(ready_peer, 1_000);
        }

        let outcome = controller.dispatch();
        assert!(matches!(
            &outcome.actions[0],
            WriteAdmissionAction::Admit { id: 1_000, .. }
        ));
        assert_eq!(outcome.actions.len(), 1 + MAX_EXPIRED_ACTIONS_PER_DRAIN);
        assert_eq!(
            outcome
                .actions
                .iter()
                .skip(1)
                .filter(|action| matches!(action, WriteAdmissionAction::Reject { .. }))
                .count(),
            MAX_EXPIRED_ACTIONS_PER_DRAIN
        );
        assert_eq!(controller.state.lock().keyspaces[&1].pending_queue.len(), 1);
        assert!(outcome.wake_at.is_some());
    }

    #[test]
    fn test_dispatch_returns_earliest_wake_when_every_keyspace_is_blocked() {
        let controller = WriteAdmissionController::default();
        controller.update_config(&enforce_config());

        admitted_permit(controller.submit(request_for(1, 1, 200, 1)));
        assert_queued(controller.submit(request_for(2, 1, 1, 1)));
        admitted_permit(controller.submit(request_for(3, 2, 1, 300)));
        assert_queued(controller.submit(request_for(4, 2, 1, 1)));

        let expected_wake = Instant::now_coarse() + Duration::from_secs(2);
        {
            let mut state = controller.state.lock();
            for keyspace in state.keyspaces.values_mut() {
                freeze_bucket_tokens(keyspace, -10_000);
            }
            state
                .keyspaces
                .get_mut(&1)
                .unwrap()
                .pending_queue
                .front_mut()
                .unwrap()
                .admission_deadline = expected_wake;
            state
                .keyspaces
                .get_mut(&2)
                .unwrap()
                .pending_queue
                .front_mut()
                .unwrap()
                .admission_deadline = expected_wake + Duration::from_secs(2);
        }

        let outcome = controller.dispatch();
        assert!(outcome.actions.is_empty());
        assert_eq!(outcome.wake_at, Some(expected_wake));
    }

    #[test]
    fn test_dispatch_preserves_per_keyspace_fifo() {
        let controller = WriteAdmissionController::default();
        controller.update_config(&enforce_config());

        admitted_permit(controller.submit(request(1, 200, 1)));
        assert_queued(controller.submit(request(2, 10, 1)));
        assert_queued(controller.submit(request(3, 10, 1)));
        {
            let mut state = controller.state.lock();
            make_all_buckets_ready(&mut state);
        }

        let outcome = controller.dispatch();
        assert_eq!(outcome.actions.len(), 2);
        assert_eq!(action_id(&outcome.actions[0]), 2);
        assert_eq!(action_id(&outcome.actions[1]), 3);
    }

    #[test]
    fn test_oversized_write_keeps_and_repays_full_virtual_time_debt() {
        let mut config = enforce_config();
        config.write_admission.hard_cap.byte_burst_seconds = 10.0;
        config.write_admission.hard_cap.key_burst_seconds = 10.0;
        config.write_admission.hard_cap.max_admission_wait = ReadableDuration::secs(10);
        let controller = WriteAdmissionController::default();
        controller.update_config(&config);

        admitted_permit(controller.submit(request_for(1, 1, 1, 1)));
        admitted_permit(controller.submit(request_for(2, 2, 1, 1)));
        admitted_permit(controller.submit(request_for(3, 1, 500, 1)));
        {
            let mut state = controller.state.lock();
            assert_eq!(state.keyspaces[&1].virtual_time, 5_010_000);
            assert!(state.keyspaces[&1].virtual_time > VIRTUAL_TIME_SCALE);
            freeze_bucket_tokens(state.keyspaces.get_mut(&1).unwrap(), 0);
            freeze_bucket_tokens(state.keyspaces.get_mut(&2).unwrap(), 0);
        }

        assert_queued(controller.submit(request_for(4, 1, 1, 1)));
        for id in 100..=150 {
            assert_queued(controller.submit(request_for(id, 2, 10, 1)));
        }
        {
            let mut state = controller.state.lock();
            for keyspace in state.keyspaces.values_mut() {
                freeze_bucket_tokens(keyspace, 1_000);
            }
        }

        let outcome = controller.dispatch();
        assert_eq!(outcome.actions.len(), 52);
        for (index, action) in outcome.actions.iter().take(50).enumerate() {
            assert_eq!(action_id(action), 100 + index as u64);
        }
        assert_eq!(action_id(&outcome.actions[50]), 4);
        assert_eq!(action_id(&outcome.actions[51]), 150);
    }

    #[test]
    fn test_new_and_reactivated_keyspaces_join_virtual_time_floor() {
        let controller = WriteAdmissionController::default();
        controller.update_config(&enforce_config());

        let permit = admitted_permit(controller.submit(request_for(1, 1, 100, 100)));
        assert!(controller.finish(permit).actions.is_empty());
        {
            let mut state = controller.state.lock();
            assert_eq!(state.virtual_time_floor, 1_000_000);
            let keyspace = state.keyspaces.get_mut(&1).unwrap();
            keyspace.virtual_time = 0;
            freeze_bucket_tokens(keyspace, 100);
        }

        admitted_permit(controller.submit(request_for(2, 1, 1, 1)));
        admitted_permit(controller.submit(request_for(3, 2, 1, 1)));
        let state = controller.state.lock();
        assert_eq!(state.keyspaces[&1].virtual_time, 1_010_000);
        assert_eq!(state.keyspaces[&2].virtual_time, 1_020_000);
    }

    #[test]
    fn test_hot_config_update_and_mode_switch_reconcile_queued_and_inflight() {
        let controller = WriteAdmissionController::default();
        controller.update_config(&enforce_config());

        let permit = admitted_permit(controller.submit(request(1, 200, 1)));
        assert_queued(controller.submit(request(2, 1, 1)));
        {
            let mut state = controller.state.lock();
            let keyspace = state.keyspaces.get_mut(&42).unwrap();
            let debt = keyspace.byte_bucket.tokens;
            freeze_bucket_tokens(keyspace, debt);
        }

        let mut updated = enforce_config();
        updated.write_admission.hard_cap.max_bytes_per_sec = ReadableSize(200);
        updated.write_admission.hard_cap.max_keys_per_sec = 200;
        assert!(controller.update_config(&updated).actions.is_empty());
        {
            let state = controller.state.lock();
            let keyspace = &state.keyspaces[&42];
            assert_eq!(keyspace.byte_bucket.refill_per_sec, 200);
            assert_eq!(keyspace.byte_bucket.capacity, 200);
            assert_eq!(keyspace.virtual_time, 2_000_000);
        }

        let mut observe = updated.clone();
        observe.write_admission.hard_cap.mode = "observe".to_owned();
        let outcome = controller.update_config(&observe);
        assert_eq!(outcome.actions.len(), 1);
        assert_eq!(action_id(&outcome.actions[0]), 2);
        assert!(matches!(
            controller.submit(request(3, 1_000, 1_000)),
            SubmitResult::Admit(None)
        ));

        controller.update_config(&updated);
        assert_queued(controller.submit(request(4, 1, 1)));
        let outcome = controller.update_config(&ResourceControlConfig::default());
        assert_eq!(outcome.actions.len(), 1);
        assert_eq!(action_id(&outcome.actions[0]), 4);
        assert!(matches!(
            &outcome.actions[0],
            WriteAdmissionAction::Admit { permit: None, .. }
        ));

        assert!(controller.finish(permit).actions.is_empty());
        assert_eq!(controller.state.lock().total_inflight_requests, 0);
    }
}
