// Copyright 2025 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    collections::VecDeque,
    sync::{
        LazyLock, Mutex, MutexGuard,
        atomic::{AtomicU64, Ordering},
    },
    time::{Duration, Instant},
};

use tikv_util::deadline::Deadline;
use tokio::sync::oneshot;

use super::{
    AdmissionError, AdmissionRejectReason, CommandKind, controller::DispatchResult, try_add_bounded,
};

pub struct KeyspaceAdmissionState {
    pub keyspace_id: u32,

    pub pending_queue: Mutex<VecDeque<PendingRequest>>,
    pub pending_cost: AtomicU64,

    pub inflight_cost: AtomicU64,

    pub pending_bytes: AtomicU64,
    pub inflight_bytes: AtomicU64,
    pub pending_keys: AtomicU64,
    pub inflight_keys: AtomicU64,

    pub last_active: AtomicU64,
}

impl KeyspaceAdmissionState {
    pub fn new(keyspace_id: u32) -> Self {
        KeyspaceAdmissionState {
            keyspace_id,
            pending_queue: Mutex::new(VecDeque::new()),
            pending_cost: AtomicU64::new(0),
            inflight_cost: AtomicU64::new(0),
            pending_bytes: AtomicU64::new(0),
            inflight_bytes: AtomicU64::new(0),
            pending_keys: AtomicU64::new(0),
            inflight_keys: AtomicU64::new(0),
            last_active: AtomicU64::new(now_millis()),
        }
    }

    pub fn touch(&self) {
        self.last_active.store(now_millis(), Ordering::Release);
    }

    pub fn pending_cost(&self) -> u64 {
        self.pending_cost.load(Ordering::Acquire)
    }

    pub fn inflight_cost(&self) -> u64 {
        self.inflight_cost.load(Ordering::Acquire)
    }

    pub fn add_pending_accounting(
        &self,
        estimated_cost: u64,
        estimated_write_bytes: u64,
        estimated_key_count: u64,
        max_pending_cost: u64,
    ) -> bool {
        if !try_add_bounded(&self.pending_cost, estimated_cost, max_pending_cost) {
            return false;
        }
        self.pending_bytes
            .fetch_add(estimated_write_bytes, Ordering::AcqRel);
        self.pending_keys
            .fetch_add(estimated_key_count, Ordering::AcqRel);
        self.touch();
        true
    }

    pub fn sub_pending_accounting(
        &self,
        estimated_cost: u64,
        estimated_write_bytes: u64,
        estimated_key_count: u64,
    ) {
        sub_atomic(&self.pending_cost, estimated_cost);
        sub_atomic(&self.pending_bytes, estimated_write_bytes);
        sub_atomic(&self.pending_keys, estimated_key_count);
        self.touch();
    }

    pub fn try_add_inflight(
        &self,
        estimated_cost: u64,
        estimated_write_bytes: u64,
        estimated_key_count: u64,
        max_inflight_cost: u64,
        allow_solo_oversized: bool,
    ) -> Result<(), AdmissionError> {
        loop {
            let current = self.inflight_cost.load(Ordering::Acquire);
            let next = current.saturating_add(estimated_cost);
            let allowed = next <= max_inflight_cost
                || (allow_solo_oversized && current == 0 && estimated_cost > max_inflight_cost);
            if !allowed {
                return Err(AdmissionError::new(
                    AdmissionRejectReason::OversizedInflight,
                    "keyspace inflight cost limit exceeded",
                ));
            }
            if self
                .inflight_cost
                .compare_exchange(current, next, Ordering::AcqRel, Ordering::Acquire)
                .is_ok()
            {
                self.inflight_bytes
                    .fetch_add(estimated_write_bytes, Ordering::AcqRel);
                self.inflight_keys
                    .fetch_add(estimated_key_count, Ordering::AcqRel);
                self.touch();
                return Ok(());
            }
        }
    }

    pub fn release_inflight(
        &self,
        estimated_cost: u64,
        estimated_write_bytes: u64,
        estimated_key_count: u64,
    ) {
        sub_atomic(&self.inflight_cost, estimated_cost);
        sub_atomic(&self.inflight_bytes, estimated_write_bytes);
        sub_atomic(&self.inflight_keys, estimated_key_count);
        self.touch();
    }

    pub fn is_idle_for(&self, ttl: Duration) -> bool {
        if self.pending_cost() != 0 || self.inflight_cost() != 0 {
            return false;
        }
        now_millis().saturating_sub(self.last_active.load(Ordering::Acquire))
            > ttl.as_millis() as u64
    }

    pub(crate) fn queue(&self) -> MutexGuard<'_, VecDeque<PendingRequest>> {
        self.pending_queue
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }
}

pub struct PendingRequest {
    pub estimated_cost: u64,
    pub estimated_write_bytes: u64,
    pub estimated_key_count: u64,
    pub cmd_kind: CommandKind,
    pub keyspace_id: u32,
    pub enqueued_at: Instant,
    pub config_deadline: Instant,
    pub request_deadline: Instant,
    pub deadline: Deadline,
    pub waker: oneshot::Sender<DispatchResult>,
}

impl PendingRequest {
    pub fn new(
        keyspace_id: u32,
        cmd_kind: CommandKind,
        estimated_cost: u64,
        estimated_write_bytes: u64,
        estimated_key_count: u64,
        deadline: Deadline,
        max_admission_wait: Duration,
    ) -> (Self, oneshot::Receiver<DispatchResult>) {
        let (waker, receiver) = oneshot::channel();
        let enqueued_at = Instant::now();
        let config_deadline = enqueued_at + max_admission_wait;
        let request_deadline = deadline.to_std_instant();
        (
            PendingRequest {
                estimated_cost,
                estimated_write_bytes,
                estimated_key_count,
                cmd_kind,
                keyspace_id,
                enqueued_at,
                config_deadline,
                request_deadline,
                deadline,
                waker,
            },
            receiver,
        )
    }
}

pub(crate) fn reserve_pending_cost(
    state: &KeyspaceAdmissionState,
    global_pending_cost: &AtomicU64,
    estimated_cost: u64,
    estimated_write_bytes: u64,
    estimated_key_count: u64,
    max_keyspace_pending_cost: u64,
    max_global_pending_cost: u64,
) -> Result<(), AdmissionError> {
    if !state.add_pending_accounting(
        estimated_cost,
        estimated_write_bytes,
        estimated_key_count,
        max_keyspace_pending_cost,
    ) {
        return Err(AdmissionError::new(
            AdmissionRejectReason::KeyspacePendingLimit,
            "keyspace pending cost limit exceeded",
        ));
    }
    if !try_add_bounded(global_pending_cost, estimated_cost, max_global_pending_cost) {
        state.sub_pending_accounting(estimated_cost, estimated_write_bytes, estimated_key_count);
        return Err(AdmissionError::new(
            AdmissionRejectReason::GlobalPendingLimit,
            "global pending cost limit exceeded",
        ));
    }
    Ok(())
}

pub(crate) fn sub_atomic(counter: &AtomicU64, amount: u64) {
    loop {
        let current = counter.load(Ordering::Acquire);
        let next = current.saturating_sub(amount);
        if counter
            .compare_exchange(current, next, Ordering::AcqRel, Ordering::Acquire)
            .is_ok()
        {
            return;
        }
    }
}

static KEYSPACE_STATE_TIME_ORIGIN: LazyLock<Instant> = LazyLock::new(Instant::now);

fn now_millis() -> u64 {
    KEYSPACE_STATE_TIME_ORIGIN
        .elapsed()
        .as_millis()
        .min(u64::MAX as u128) as u64
}
