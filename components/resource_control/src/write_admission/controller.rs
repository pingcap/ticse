// Copyright 2025 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    collections::VecDeque,
    fmt,
    sync::{
        Arc, Mutex, RwLock,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    time::{Duration, Instant},
};

use dashmap::DashMap;
use tikv_util::{deadline::Deadline, info};
use tokio::sync::oneshot;

use super::{
    BucketReservation, CommandKind, CostReconcile, HottestResource, KeyspaceAdmissionState,
    KeyspaceAttribution, KeyspaceGovernor, PendingRequest, PressureMonitor, PressureSignals,
    PressureSnapshot, ResourceAttributionCollector, UnifiedTopKGovernor, WriteAdmissionConfig,
    WriteAdmissionPermit, WriteCostEstimator, WriteTokenBucket,
    keyspace_state::{reserve_pending_cost, sub_atomic},
    metrics,
    util::f64_to_u64_saturating,
};

pub type AdmissionReceiver = oneshot::Receiver<DispatchResult>;

pub enum AdmitResult {
    Admitted(WriteAdmissionPermit),
    Queued(AdmissionReceiver),
    Rejected(AdmissionError),
}

pub enum DispatchResult {
    Admitted(WriteAdmissionPermit),
    Rejected(AdmissionError),
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum TimeoutReason {
    Deadline,
    Config,
}

impl TimeoutReason {
    pub fn as_str(self) -> &'static str {
        match self {
            TimeoutReason::Deadline => "deadline",
            TimeoutReason::Config => "config",
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum AdmissionRejectReason {
    KeyspacePendingLimit,
    GlobalPendingLimit,
    Oversized,
    OversizedInflight,
    Timeout(TimeoutReason),
}

impl AdmissionRejectReason {
    pub fn as_str(self) -> &'static str {
        match self {
            AdmissionRejectReason::KeyspacePendingLimit => "keyspace_pending_limit",
            AdmissionRejectReason::GlobalPendingLimit => "global_pending_limit",
            AdmissionRejectReason::Oversized => "oversized",
            AdmissionRejectReason::OversizedInflight => "oversized_inflight",
            AdmissionRejectReason::Timeout(reason) => reason.as_str(),
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct AdmissionError {
    reason: AdmissionRejectReason,
    message: String,
}

impl AdmissionError {
    pub fn new(reason: AdmissionRejectReason, message: impl Into<String>) -> Self {
        AdmissionError {
            reason,
            message: message.into(),
        }
    }

    pub fn reason(&self) -> AdmissionRejectReason {
        self.reason
    }

    pub fn message(&self) -> &str {
        &self.message
    }
}

impl fmt::Display for AdmissionError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}: {}", self.reason.as_str(), self.message)
    }
}

impl std::error::Error for AdmissionError {}

#[derive(Clone)]
pub struct WriteAdmissionController {
    inner: Arc<WriteAdmissionControllerInner>,
}

struct WriteAdmissionControllerInner {
    config: RwLock<WriteAdmissionConfig>,
    enabled: AtomicBool,
    dry_run: AtomicBool,

    global_cost_bucket: Arc<WriteTokenBucket>,

    cost_multiplier: AtomicU64,
    base_cost_refill_rate: AtomicU64,

    keyspace_states: DashMap<u32, Arc<KeyspaceAdmissionState>>,

    cost_estimator: Arc<WriteCostEstimator>,
    governor: Arc<dyn KeyspaceGovernor>,
    pressure_monitor: Arc<PressureMonitor>,
    resource_attribution: Arc<ResourceAttributionCollector>,

    global_pending_cost: AtomicU64,
    dispatch_order: Mutex<VecDeque<u32>>,
    equal_dispatch_quantum: AtomicU64,
    last_refill_at: Mutex<Instant>,
    last_pressure_debug_log: Mutex<Option<Instant>>,
}

impl WriteAdmissionController {
    pub fn new(config: WriteAdmissionConfig) -> Self {
        config.validate().expect("invalid write admission config");
        let base_cost_refill_rate = config.base_cost_refill_rate.0;
        let global_cost_bucket =
            WriteTokenBucket::new(base_cost_refill_rate, config.bucket_burst_seconds);
        let cost_estimator = Arc::new(WriteCostEstimator::new(
            config.cost_alpha_per_key.0,
            config.cost_beta_per_request.0,
            config.ewma_cold_start_factor,
            config.ewma_min_samples_for_debt,
        ));
        let governor = Arc::new(UnifiedTopKGovernor::new(&config));
        WriteAdmissionController {
            inner: Arc::new(WriteAdmissionControllerInner {
                enabled: AtomicBool::new(config.enabled),
                dry_run: AtomicBool::new(config.dry_run),
                global_cost_bucket,
                cost_multiplier: AtomicU64::new(1.0f64.to_bits()),
                base_cost_refill_rate: AtomicU64::new(base_cost_refill_rate),
                keyspace_states: DashMap::new(),
                cost_estimator,
                governor,
                pressure_monitor: Arc::new(PressureMonitor::new(config.budget_pressure_window)),
                resource_attribution: Arc::new(ResourceAttributionCollector::new(
                    config.top_n_metrics,
                )),
                global_pending_cost: AtomicU64::new(0),
                dispatch_order: Mutex::new(VecDeque::new()),
                equal_dispatch_quantum: AtomicU64::new(config.equal_dispatch_quantum.0),
                last_refill_at: Mutex::new(Instant::now()),
                last_pressure_debug_log: Mutex::new(None),
                config: RwLock::new(config),
            }),
        }
    }

    pub fn admit(
        &self,
        keyspace_id: u32,
        cmd_kind: CommandKind,
        estimated_write_bytes: u64,
        estimated_key_count: u64,
        deadline: Deadline,
    ) -> AdmitResult {
        self.record_keyspace_attribution(
            keyspace_id,
            KeyspaceAttribution {
                scheduler_key_count: estimated_key_count,
                ..KeyspaceAttribution::default()
            },
        );
        let estimated_cost = self
            .inner
            .cost_estimator
            .estimate(estimated_write_bytes, estimated_key_count);

        if !self.inner.enabled.load(Ordering::Acquire) {
            return AdmitResult::Admitted(self.pass_through_permit(
                keyspace_id,
                cmd_kind,
                estimated_cost,
                estimated_write_bytes,
                estimated_key_count,
            ));
        }

        if deadline.check().is_err() {
            return AdmitResult::Rejected(AdmissionError::new(
                AdmissionRejectReason::Timeout(TimeoutReason::Deadline),
                "admission deadline already elapsed",
            ));
        }

        if self.inner.dry_run.load(Ordering::Acquire) {
            self.simulate_admission(
                keyspace_id,
                estimated_cost,
                estimated_write_bytes,
                estimated_key_count,
            );
            return AdmitResult::Admitted(self.pass_through_permit(
                keyspace_id,
                cmd_kind,
                estimated_cost,
                estimated_write_bytes,
                estimated_key_count,
            ));
        }

        let state = self.get_or_create_keyspace_state(keyspace_id);
        if let Some(permit) = self.try_fast_path(
            &state,
            cmd_kind,
            estimated_cost,
            estimated_write_bytes,
            estimated_key_count,
        ) {
            return AdmitResult::Admitted(permit);
        }

        match self.enqueue_request(
            &state,
            cmd_kind,
            estimated_cost,
            estimated_write_bytes,
            estimated_key_count,
            deadline,
        ) {
            Ok(receiver) => AdmitResult::Queued(receiver),
            Err(err) => AdmitResult::Rejected(err),
        }
    }

    fn enqueue_request(
        &self,
        state: &Arc<KeyspaceAdmissionState>,
        cmd_kind: CommandKind,
        estimated_cost: u64,
        estimated_write_bytes: u64,
        estimated_key_count: u64,
        deadline: Deadline,
    ) -> Result<AdmissionReceiver, AdmissionError> {
        self.check_enqueue_limits(state, estimated_cost)?;
        let config = self.config();
        reserve_pending_cost(
            state,
            &self.inner.global_pending_cost,
            estimated_cost,
            estimated_write_bytes,
            estimated_key_count,
            config.max_keyspace_pending_cost.0,
            config.max_global_pending_cost.0,
        )?;
        let (request, receiver) = PendingRequest::new(
            state.keyspace_id,
            cmd_kind,
            estimated_cost,
            estimated_write_bytes,
            estimated_key_count,
            deadline,
            config.max_admission_wait.0,
        );
        state.queue().push_back(request);
        Ok(receiver)
    }

    pub fn tick(&self) {
        self.tick_with_pressure(PressureSignals::unavailable());
    }

    pub fn tick_admission_queue(&self) {
        let refill_elapsed = self.refill_elapsed();
        let current_rate = self.current_cost_refill_rate();
        self.inner.global_cost_bucket.update_rate(current_rate);
        self.inner.global_cost_bucket.refill(refill_elapsed);
        self.inner.governor.refill(refill_elapsed);
        if self.global_pending_cost() == 0 {
            return;
        }
        self.dispatch_queued_requests();
    }

    pub fn tick_with_pressure(&self, signals: PressureSignals) {
        let snapshot = self.inner.pressure_monitor.observe(signals);
        let config = self.config();
        let refill_elapsed = self.refill_elapsed();
        self.inner
            .resource_attribution
            .decay(config.resource_attribution_decay_factor);
        let current_rate =
            self.adjust_cost_multiplier(snapshot.smoothed_pressure, snapshot.has_available_signal);
        metrics::record_controller_state(current_rate, self.current_cost_multiplier());
        self.log_pressure_snapshot_if_needed(&snapshot, &config, current_rate);
        self.inner.global_cost_bucket.update_rate(current_rate);
        self.inner.global_cost_bucket.refill(refill_elapsed);
        // No pressure signal means no meaningful hottest resource; keep the
        // legacy SchedulerCpu fallback for rotation while pressure remains 0.
        let hottest_resource = snapshot.hottest().unwrap_or(HottestResource::SchedulerCpu);
        self.inner.governor.tick(
            current_rate,
            &self.inner.keyspace_states,
            &self.inner.resource_attribution,
            hottest_resource,
            snapshot.smoothed_pressure,
            config.high_watermark,
            &config,
            refill_elapsed,
        );
        self.dispatch_queued_requests();
        self.cleanup_inactive_keyspaces();
    }

    pub fn update_config(
        &self,
        config: &WriteAdmissionConfig,
    ) -> Result<(), Box<dyn std::error::Error>> {
        config.validate()?;
        let mut guard = self
            .inner
            .config
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        *guard = config.clone();
        self.inner.enabled.store(config.enabled, Ordering::Release);
        self.inner.dry_run.store(config.dry_run, Ordering::Release);
        self.inner
            .base_cost_refill_rate
            .store(config.base_cost_refill_rate.0, Ordering::Release);
        self.inner.cost_estimator.update_config(
            config.cost_alpha_per_key.0,
            config.cost_beta_per_request.0,
            config.ewma_cold_start_factor,
            config.ewma_min_samples_for_debt,
        );
        self.inner
            .pressure_monitor
            .update_window_size(config.budget_pressure_window);
        self.inner
            .resource_attribution
            .update_top_n(config.top_n_metrics);
        self.inner
            .equal_dispatch_quantum
            .store(config.equal_dispatch_quantum.0, Ordering::Release);
        self.clamp_cost_multiplier(config.min_multiplier, config.max_multiplier);
        self.inner
            .global_cost_bucket
            .update_base_refill_rate(config.base_cost_refill_rate.0);
        self.inner
            .global_cost_bucket
            .update_rate(self.current_cost_refill_rate());
        Ok(())
    }

    pub(crate) fn reconcile_cost(
        &self,
        cmd_kind: CommandKind,
        estimated_cost: u64,
        actual_write_bytes: u64,
        actual_key_count: u64,
        charge_debt: bool,
    ) -> CostReconcile {
        let mut reconcile = self.inner.cost_estimator.reconcile(
            cmd_kind,
            estimated_cost,
            actual_write_bytes,
            actual_key_count,
        );
        if !charge_debt {
            reconcile.debt = 0;
        }
        reconcile
    }

    pub fn pressure_monitor(&self) -> Arc<PressureMonitor> {
        Arc::clone(&self.inner.pressure_monitor)
    }

    pub fn resource_attribution(&self) -> Arc<ResourceAttributionCollector> {
        Arc::clone(&self.inner.resource_attribution)
    }

    pub fn max_admission_wait(&self) -> Duration {
        self.config().max_admission_wait.0
    }

    pub fn admission_tick_interval(&self) -> Duration {
        let config = self.config();
        config.refill_interval.0.min(config.max_admission_wait.0)
    }

    pub fn record_keyspace_attribution(&self, keyspace_id: u32, attribution: KeyspaceAttribution) {
        self.inner.resource_attribution.record(
            HottestResource::SchedulerCpu,
            keyspace_id,
            attribution.scheduler_key_count,
        );
        self.inner.resource_attribution.record(
            HottestResource::RaftWorkerCpu,
            keyspace_id,
            attribution.raft_msg_count,
        );
        self.inner.resource_attribution.record(
            HottestResource::Wal,
            keyspace_id,
            attribution.wal_write_bytes,
        );
        self.inner.resource_attribution.record(
            HottestResource::ApplyWorkerCpu,
            keyspace_id,
            attribution.apply_memtable_key_count,
        );
        self.inner.resource_attribution.record(
            HottestResource::Memtable,
            keyspace_id,
            attribution.memtable_bytes,
        );
    }

    pub fn global_cost_bucket(&self) -> Arc<WriteTokenBucket> {
        Arc::clone(&self.inner.global_cost_bucket)
    }

    pub fn current_cost_multiplier(&self) -> f64 {
        f64::from_bits(self.inner.cost_multiplier.load(Ordering::Acquire))
    }

    pub fn current_cost_refill_rate(&self) -> u64 {
        let base = self.inner.base_cost_refill_rate.load(Ordering::Acquire);
        f64_to_u64_saturating(base as f64 * self.current_cost_multiplier())
    }

    pub fn global_pending_cost(&self) -> u64 {
        self.inner.global_pending_cost.load(Ordering::Acquire)
    }

    pub fn keyspace_state(&self, keyspace_id: u32) -> Option<Arc<KeyspaceAdmissionState>> {
        self.inner
            .keyspace_states
            .get(&keyspace_id)
            .map(|entry| Arc::clone(entry.value()))
    }

    fn pass_through_permit(
        &self,
        keyspace_id: u32,
        cmd_kind: CommandKind,
        estimated_cost: u64,
        estimated_write_bytes: u64,
        estimated_key_count: u64,
    ) -> WriteAdmissionPermit {
        WriteAdmissionPermit::pass_through(
            self.clone(),
            keyspace_id,
            cmd_kind,
            estimated_cost,
            estimated_write_bytes,
            estimated_key_count,
        )
    }

    fn get_or_create_keyspace_state(&self, keyspace_id: u32) -> Arc<KeyspaceAdmissionState> {
        if let Some(state) = self.inner.keyspace_states.get(&keyspace_id) {
            state.touch();
            return Arc::clone(state.value());
        }
        let state = Arc::new(KeyspaceAdmissionState::new(keyspace_id));
        let entry = self
            .inner
            .keyspace_states
            .entry(keyspace_id)
            .or_insert_with(|| {
                self.inner
                    .governor
                    .on_keyspace_active(keyspace_id, self.current_cost_refill_rate());
                self.inner
                    .dispatch_order
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner())
                    .push_back(keyspace_id);
                Arc::clone(&state)
            });
        Arc::clone(entry.value())
    }

    fn try_fast_path(
        &self,
        state: &Arc<KeyspaceAdmissionState>,
        cmd_kind: CommandKind,
        estimated_cost: u64,
        estimated_write_bytes: u64,
        estimated_key_count: u64,
    ) -> Option<WriteAdmissionPermit> {
        let config = self.config();
        if self.inner.pressure_monitor.smoothed_pressure() >= config.low_watermark {
            return None;
        }
        if state.pending_cost() != 0 {
            return None;
        }
        if self.inner.global_cost_bucket.debt() != 0 {
            return None;
        }
        if estimated_cost
            > f64_to_u64_saturating(
                self.current_cost_refill_rate() as f64 * config.fast_path_max_request_share,
            )
        {
            return None;
        }
        let local_bucket = self.inner.governor.local_bucket(state.keyspace_id);
        if local_bucket.debt() != 0 {
            return None;
        }
        let global_charge = self.inner.global_cost_bucket.try_consume(estimated_cost)?;
        let Some(local_charge) = local_bucket.try_consume(estimated_cost) else {
            global_charge.rollback();
            return None;
        };
        if state
            .try_add_inflight(
                estimated_cost,
                estimated_write_bytes,
                estimated_key_count,
                config.max_keyspace_inflight_cost.0,
                false,
            )
            .is_err()
        {
            global_charge.rollback();
            local_charge.rollback();
            return None;
        }
        Some(WriteAdmissionPermit::admitted(
            self.clone(),
            state.keyspace_id,
            cmd_kind,
            estimated_cost,
            estimated_write_bytes,
            estimated_key_count,
            global_charge,
            local_charge,
            Arc::clone(state),
        ))
    }

    fn check_enqueue_limits(
        &self,
        state: &KeyspaceAdmissionState,
        estimated_cost: u64,
    ) -> Result<(), AdmissionError> {
        let config = self.config();
        if estimated_cost > self.overdraft_limit_for_keyspace(state.keyspace_id) {
            return Err(AdmissionError::new(
                AdmissionRejectReason::Oversized,
                "request exceeds bounded overdraft limit",
            ));
        }
        if estimated_cost > config.max_keyspace_inflight_cost.0 && state.inflight_cost() > 0 {
            return Err(AdmissionError::new(
                AdmissionRejectReason::OversizedInflight,
                "oversized request must run as the only keyspace inflight request",
            ));
        }
        if estimated_cost
            > config
                .max_keyspace_pending_cost
                .0
                .saturating_sub(state.pending_cost())
        {
            return Err(AdmissionError::new(
                AdmissionRejectReason::KeyspacePendingLimit,
                "keyspace pending cost limit exceeded",
            ));
        }
        if estimated_cost
            > config
                .max_global_pending_cost
                .0
                .saturating_sub(self.global_pending_cost())
        {
            return Err(AdmissionError::new(
                AdmissionRejectReason::GlobalPendingLimit,
                "global pending cost limit exceeded",
            ));
        }
        Ok(())
    }

    fn dispatch_queued_requests(&self) {
        let keys = self.rotate_dispatch_order();
        for keyspace_id in keys {
            let Some(state) = self.keyspace_state(keyspace_id) else {
                continue;
            };
            self.dispatch_keyspace_queue(&state);
        }
    }

    fn dispatch_keyspace_queue(&self, state: &Arc<KeyspaceAdmissionState>) {
        let mut dispatched_cost = 0u64;
        loop {
            let action = {
                let mut queue = state.queue();
                loop {
                    let Some(front) = queue.front() else {
                        return;
                    };
                    if let Some(reason) = timeout_reason(front) {
                        let request = queue.pop_front().expect("front exists");
                        drop(queue);
                        self.finish_pending_request(
                            state,
                            request,
                            DispatchResult::Rejected(AdmissionError::new(
                                AdmissionRejectReason::Timeout(reason),
                                "admission wait timed out",
                            )),
                        );
                        queue = state.queue();
                        continue;
                    }
                    break;
                }

                let request = queue.front().expect("front exists");
                let local_bucket = self.inner.governor.local_bucket(state.keyspace_id);
                let config = self.config();
                let Some((global_charge, local_charge)) = self.reserve_global_and_local(
                    &local_bucket,
                    request.estimated_cost,
                    true,
                    config.max_overdraft_ratio,
                ) else {
                    return;
                };
                if state
                    .try_add_inflight(
                        request.estimated_cost,
                        request.estimated_write_bytes,
                        request.estimated_key_count,
                        config.max_keyspace_inflight_cost.0,
                        true,
                    )
                    .is_err()
                {
                    global_charge.rollback();
                    local_charge.rollback();
                    return;
                }
                let request = queue.pop_front().expect("front exists");
                DispatchAction::Admit {
                    request,
                    global_charge,
                    local_charge,
                }
            };

            match action {
                DispatchAction::Admit {
                    request,
                    global_charge,
                    local_charge,
                } => {
                    let cost = request.estimated_cost;
                    let permit = WriteAdmissionPermit::admitted(
                        self.clone(),
                        request.keyspace_id,
                        request.cmd_kind,
                        request.estimated_cost,
                        request.estimated_write_bytes,
                        request.estimated_key_count,
                        global_charge,
                        local_charge,
                        Arc::clone(state),
                    );
                    self.finish_pending_request(state, request, DispatchResult::Admitted(permit));
                    dispatched_cost = dispatched_cost.saturating_add(cost);
                    if dispatched_cost >= self.inner.equal_dispatch_quantum.load(Ordering::Acquire)
                    {
                        return;
                    }
                }
            }
        }
    }

    fn reserve_global_and_local(
        &self,
        local_bucket: &Arc<WriteTokenBucket>,
        estimated_cost: u64,
        allow_overdraft: bool,
        max_overdraft_ratio: f64,
    ) -> Option<(BucketReservation, BucketReservation)> {
        let global_charge = self.inner.global_cost_bucket.try_reserve(
            estimated_cost,
            allow_overdraft,
            max_overdraft_ratio,
        )?;
        let Some(local_charge) =
            local_bucket.try_reserve(estimated_cost, allow_overdraft, max_overdraft_ratio)
        else {
            global_charge.rollback();
            return None;
        };
        Some((global_charge, local_charge))
    }

    fn finish_pending_request(
        &self,
        state: &KeyspaceAdmissionState,
        request: PendingRequest,
        result: DispatchResult,
    ) {
        state.sub_pending_accounting(
            request.estimated_cost,
            request.estimated_write_bytes,
            request.estimated_key_count,
        );
        sub_atomic(&self.inner.global_pending_cost, request.estimated_cost);
        let _ = request.waker.send(result);
    }

    fn rotate_dispatch_order(&self) -> Vec<u32> {
        let mut order = self
            .inner
            .dispatch_order
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let len = order.len();
        let mut keys = Vec::with_capacity(len);
        for _ in 0..len {
            if let Some(keyspace_id) = order.pop_front() {
                keys.push(keyspace_id);
                order.push_back(keyspace_id);
            }
        }
        keys
    }

    fn cleanup_inactive_keyspaces(&self) {
        let config = self.config();
        let candidates: Vec<_> = self
            .inner
            .keyspace_states
            .iter()
            .filter_map(|entry| {
                if entry.value().is_idle_for(config.active_keyspace_ttl.0) {
                    Some(*entry.key())
                } else {
                    None
                }
            })
            .collect();
        if candidates.is_empty() {
            return;
        }
        let mut removed = Vec::new();
        for keyspace_id in candidates {
            if self
                .inner
                .keyspace_states
                .remove_if(&keyspace_id, |_, state| {
                    state.is_idle_for(config.active_keyspace_ttl.0)
                })
                .is_some()
            {
                self.inner.governor.on_keyspace_inactive(keyspace_id);
                removed.push(keyspace_id);
            }
        }
        if removed.is_empty() {
            return;
        }
        let inactive: std::collections::HashSet<_> = removed.into_iter().collect();
        self.inner
            .dispatch_order
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .retain(|keyspace_id| !inactive.contains(keyspace_id));
    }

    fn adjust_cost_multiplier(&self, smoothed_pressure: f64, has_pressure_signal: bool) -> u64 {
        let config = self.config();
        loop {
            let current_bits = self.inner.cost_multiplier.load(Ordering::Acquire);
            let current = f64::from_bits(current_bits);
            let mut next = current;
            if !has_pressure_signal {
                next = next.min(1.0);
            } else if smoothed_pressure > config.high_watermark {
                next = (current * config.md_factor).max(config.min_multiplier);
            } else if smoothed_pressure < config.low_watermark {
                next = (current + config.ai_step).min(config.max_multiplier);
            }
            if (next - current).abs() < f64::EPSILON {
                return self.current_cost_refill_rate();
            }
            if self
                .inner
                .cost_multiplier
                .compare_exchange(
                    current_bits,
                    next.to_bits(),
                    Ordering::AcqRel,
                    Ordering::Acquire,
                )
                .is_ok()
            {
                return self.current_cost_refill_rate();
            }
        }
    }

    fn clamp_cost_multiplier(&self, min_multiplier: f64, max_multiplier: f64) {
        loop {
            let current_bits = self.inner.cost_multiplier.load(Ordering::Acquire);
            let current = f64::from_bits(current_bits);
            let next = current.clamp(min_multiplier, max_multiplier);
            if (next - current).abs() < f64::EPSILON {
                return;
            }
            if self
                .inner
                .cost_multiplier
                .compare_exchange(
                    current_bits,
                    next.to_bits(),
                    Ordering::AcqRel,
                    Ordering::Acquire,
                )
                .is_ok()
            {
                return;
            }
        }
    }

    fn simulate_admission(
        &self,
        keyspace_id: u32,
        estimated_cost: u64,
        estimated_write_bytes: u64,
        estimated_key_count: u64,
    ) {
        let state = self.get_or_create_keyspace_state(keyspace_id);
        let _ = self.check_enqueue_limits(&state, estimated_cost);
        let _ = (
            estimated_write_bytes,
            estimated_key_count,
            self.inner.global_cost_bucket.available_tokens(),
        );
    }

    fn overdraft_limit_for_keyspace(&self, keyspace_id: u32) -> u64 {
        let local_capacity = self.inner.governor.local_bucket(keyspace_id).capacity();
        let config = self.config();
        let global_limit = f64_to_u64_saturating(
            self.inner.global_cost_bucket.capacity() as f64 * config.max_overdraft_ratio,
        );
        let local_limit = f64_to_u64_saturating(local_capacity as f64 * config.max_overdraft_ratio);
        global_limit.min(local_limit)
    }

    fn config(&self) -> WriteAdmissionConfig {
        self.inner
            .config
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone()
    }

    fn refill_elapsed(&self) -> Duration {
        let now = Instant::now();
        let mut last_refill_at = self
            .inner
            .last_refill_at
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let elapsed = now.saturating_duration_since(*last_refill_at);
        *last_refill_at = now;
        elapsed
    }

    fn log_pressure_snapshot_if_needed(
        &self,
        snapshot: &PressureSnapshot,
        config: &WriteAdmissionConfig,
        current_rate: u64,
    ) {
        if !self.pressure_debug_log_due(config) {
            return;
        }
        let hottest_resource = snapshot
            .hottest()
            .map(HottestResource::as_str)
            .unwrap_or("unavailable");
        info!(
            "[write admission] pressure debug snapshot";
            "smoothed_pressure" => snapshot.smoothed_pressure,
            "hottest_resource" => hottest_resource,
            "has_available_signal" => snapshot.has_available_signal,
            "current_cost_refill_rate" => current_rate,
            "cost_multiplier" => self.current_cost_multiplier(),
            "raw_scheduler_cpu" => snapshot.raw_signals.scheduler_cpu,
            "raw_raft_worker_cpu" => snapshot.raw_signals.raft_worker_cpu,
            "raw_wal_pressure" => snapshot.raw_signals.wal_pressure,
            "raw_apply_worker_cpu" => snapshot.raw_signals.apply_worker_cpu,
            "raw_memtable_pressure" => snapshot.raw_signals.memtable_pressure,
            "smoothed_scheduler_cpu" => snapshot.smoothed_signals.scheduler_cpu,
            "smoothed_raft_worker_cpu" => snapshot.smoothed_signals.raft_worker_cpu,
            "smoothed_wal_pressure" => snapshot.smoothed_signals.wal_pressure,
            "smoothed_apply_worker_cpu" => snapshot.smoothed_signals.apply_worker_cpu,
            "smoothed_memtable_pressure" => snapshot.smoothed_signals.memtable_pressure,
            "available_scheduler_cpu" => snapshot.available_signals.scheduler_cpu,
            "available_raft_worker_cpu" => snapshot.available_signals.raft_worker_cpu,
            "available_wal_pressure" => snapshot.available_signals.wal_pressure,
            "available_apply_worker_cpu" => snapshot.available_signals.apply_worker_cpu,
            "available_memtable_pressure" => snapshot.available_signals.memtable_pressure,
        );
    }

    fn pressure_debug_log_due(&self, config: &WriteAdmissionConfig) -> bool {
        if !config.pressure_monitor_enabled || !config.debug {
            return false;
        }
        let now = Instant::now();
        let mut last_log = self
            .inner
            .last_pressure_debug_log
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if last_log
            .map(|last_log| {
                now.checked_duration_since(last_log)
                    .map(|elapsed| elapsed < Duration::from_secs(1))
                    .unwrap_or(true)
            })
            .unwrap_or(false)
        {
            return false;
        }
        *last_log = Some(now);
        true
    }

    #[cfg(test)]
    fn set_last_pressure_debug_log_for_test(&self, last_log: Option<Instant>) {
        *self
            .inner
            .last_pressure_debug_log
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = last_log;
    }

    #[cfg(test)]
    fn last_pressure_debug_log_for_test(&self) -> Option<Instant> {
        *self
            .inner
            .last_pressure_debug_log
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }
}

enum DispatchAction {
    Admit {
        request: PendingRequest,
        global_charge: BucketReservation,
        local_charge: BucketReservation,
    },
}

fn timeout_reason(request: &PendingRequest) -> Option<TimeoutReason> {
    let now = Instant::now();
    let config_expired = now >= request.config_deadline;
    let deadline_expired = request.deadline.check().is_err() || now >= request.request_deadline;
    if !config_expired && !deadline_expired {
        return None;
    }
    if deadline_expired && (!config_expired || request.request_deadline <= request.config_deadline)
    {
        Some(TimeoutReason::Deadline)
    } else {
        Some(TimeoutReason::Config)
    }
}

#[cfg(test)]
mod tests {
    use std::{
        sync::Arc,
        thread,
        time::{Duration, Instant},
    };

    use tikv_util::config::{ReadableDuration, ReadableSize};

    use super::*;

    fn controller_with_config(mut config: WriteAdmissionConfig) -> WriteAdmissionController {
        config.enabled = true;
        config.dry_run = false;
        WriteAdmissionController::new(config)
    }

    #[test]
    fn disabled_mode_returns_pass_through_permit() {
        let mut config = WriteAdmissionConfig::default();
        config.enabled = false;
        let controller = WriteAdmissionController::new(config);

        let result = controller.admit(
            1,
            "prewrite",
            1024,
            1,
            Deadline::from_now(Duration::from_secs(1)),
        );

        match result {
            AdmitResult::Admitted(permit) => assert!(permit.is_pass_through()),
            _ => panic!("expected pass-through admission"),
        }
    }

    #[test]
    fn fast_path_reserves_and_drop_refunds_tokens() {
        let controller = controller_with_config(WriteAdmissionConfig::default());
        let before = controller.global_cost_bucket().available_tokens();

        let permit = match controller.admit(
            1,
            "prewrite",
            1024,
            1,
            Deadline::from_now(Duration::from_secs(1)),
        ) {
            AdmitResult::Admitted(permit) => permit,
            _ => panic!("expected fast-path admission"),
        };
        assert!(!permit.is_pass_through());
        assert!(controller.global_cost_bucket().available_tokens() < before);
        drop(permit);
        assert_eq!(controller.global_cost_bucket().available_tokens(), before);
    }

    #[test]
    fn queued_request_dispatches_on_tick() {
        let mut config = WriteAdmissionConfig::default();
        config.low_watermark = 0.0;
        let controller = controller_with_config(config);
        controller.tick_with_pressure(PressureSignals::new(0.5, 0.0, 0.0, 0.0, 0.0));

        let mut receiver = match controller.admit(
            1,
            "prewrite",
            1024,
            1,
            Deadline::from_now(Duration::from_secs(1)),
        ) {
            AdmitResult::Queued(receiver) => receiver,
            _ => panic!("expected queued admission"),
        };
        controller.tick_with_pressure(PressureSignals::new(0.5, 0.0, 0.0, 0.0, 0.0));
        match receiver.try_recv().unwrap() {
            DispatchResult::Admitted(permit) => assert!(!permit.is_pass_through()),
            DispatchResult::Rejected(err) => panic!("unexpected rejection: {err}"),
        }
    }

    #[test]
    fn unavailable_pressure_does_not_increase_multiplier_above_one() {
        let controller = controller_with_config(WriteAdmissionConfig::default());
        controller.tick_with_pressure(PressureSignals::new(0.0, 0.0, 0.0, 0.0, 0.0));
        assert!(controller.current_cost_multiplier() > 1.0);
        controller.tick();
        assert_eq!(controller.current_cost_multiplier(), 1.0);
    }

    #[test]
    fn tick_decays_resource_attribution() {
        let mut config = WriteAdmissionConfig::default();
        config.resource_attribution_decay_factor = 0.5;
        let controller = controller_with_config(config);
        controller.record_keyspace_attribution(
            1,
            KeyspaceAttribution {
                scheduler_key_count: 100,
                wal_write_bytes: 80,
                ..KeyspaceAttribution::default()
            },
        );

        controller.tick();

        assert_eq!(
            controller
                .resource_attribution()
                .top_k(HottestResource::SchedulerCpu, 1),
            vec![(1, 50)]
        );
        assert_eq!(
            controller
                .resource_attribution()
                .top_k(HottestResource::Wal, 1),
            vec![(1, 40)]
        );
    }

    #[test]
    fn pressure_debug_log_gate_respects_config_and_interval() {
        let controller = controller_with_config(WriteAdmissionConfig::default());
        let mut config = WriteAdmissionConfig::default();

        config.debug = false;
        assert!(!controller.pressure_debug_log_due(&config));

        config.debug = true;
        assert!(controller.pressure_debug_log_due(&config));
        assert!(!controller.pressure_debug_log_due(&config));

        controller
            .set_last_pressure_debug_log_for_test(Some(Instant::now() - Duration::from_secs(2)));
        assert!(controller.pressure_debug_log_due(&config));

        controller
            .set_last_pressure_debug_log_for_test(Some(Instant::now() - Duration::from_secs(2)));
        config.pressure_monitor_enabled = false;
        assert!(!controller.pressure_debug_log_due(&config));
    }

    #[test]
    fn pressure_debug_log_runs_from_tick_by_default_when_monitoring_enabled() {
        let mut config = WriteAdmissionConfig::default();
        config.debug = true;
        let controller = controller_with_config(config);

        controller.tick_with_pressure(PressureSignals::new(0.1, 0.2, 0.3, 0.4, 0.5));
        let first_log = controller.last_pressure_debug_log_for_test();
        assert!(first_log.is_some());

        let mut config = controller.config();
        config.debug = false;
        controller.update_config(&config).unwrap();
        controller.tick_with_pressure(PressureSignals::new(0.2, 0.3, 0.4, 0.5, 0.6));
        assert_eq!(controller.last_pressure_debug_log_for_test(), first_log);
    }

    #[test]
    fn record_keyspace_attribution_covers_all_resources() {
        let controller = controller_with_config(WriteAdmissionConfig::default());
        controller.record_keyspace_attribution(
            7,
            KeyspaceAttribution {
                scheduler_key_count: 1,
                raft_msg_count: 2,
                wal_write_bytes: 3,
                apply_memtable_key_count: 4,
                memtable_bytes: 5,
            },
        );

        assert_eq!(
            controller
                .resource_attribution()
                .top_k(HottestResource::SchedulerCpu, 1),
            vec![(7, 1)]
        );
        assert_eq!(
            controller
                .resource_attribution()
                .top_k(HottestResource::RaftWorkerCpu, 1),
            vec![(7, 2)]
        );
        assert_eq!(
            controller
                .resource_attribution()
                .top_k(HottestResource::Wal, 1),
            vec![(7, 3)]
        );
        assert_eq!(
            controller
                .resource_attribution()
                .top_k(HottestResource::ApplyWorkerCpu, 1),
            vec![(7, 4)]
        );
        assert_eq!(
            controller
                .resource_attribution()
                .top_k(HottestResource::Memtable, 1),
            vec![(7, 5)]
        );
    }

    #[test]
    fn queued_result_owns_pending_accounting_until_dispatch() {
        let mut config = WriteAdmissionConfig::default();
        config.low_watermark = 0.0;
        let controller = controller_with_config(config);
        controller.tick_with_pressure(PressureSignals::new(0.5, 0.0, 0.0, 0.0, 0.0));

        let _receiver = match controller.admit(
            1,
            "prewrite",
            1024,
            1,
            Deadline::from_now(Duration::from_secs(1)),
        ) {
            AdmitResult::Queued(receiver) => receiver,
            _ => panic!("expected queued admission"),
        };

        let state = controller.keyspace_state(1).unwrap();
        assert_eq!(state.pending_cost(), 5376);
        assert_eq!(controller.global_pending_cost(), 5376);
    }

    #[test]
    fn topk_rotation_promotes_hottest_keyspace() {
        let mut config = WriteAdmissionConfig::default();
        config.dominant_top_k = 1;
        config.topk_rotation_interval = ReadableDuration::millis(1);
        config.resource_attribution_decay_factor = 1.0;
        let controller = controller_with_config(config);
        let _permit_1 = match controller.admit(
            1,
            "prewrite",
            1,
            0,
            Deadline::from_now(Duration::from_secs(1)),
        ) {
            AdmitResult::Admitted(permit) => permit,
            _ => panic!("expected first keyspace admitted"),
        };
        let _permit_2 = match controller.admit(
            2,
            "prewrite",
            1,
            0,
            Deadline::from_now(Duration::from_secs(1)),
        ) {
            AdmitResult::Admitted(permit) => permit,
            _ => panic!("expected second keyspace admitted"),
        };
        let keyspace_2_before = controller.inner.governor.local_bucket(2);
        controller.record_keyspace_attribution(
            2,
            KeyspaceAttribution {
                memtable_bytes: 10_000,
                ..KeyspaceAttribution::default()
            },
        );

        thread::sleep(Duration::from_millis(2));
        controller.tick_with_pressure(PressureSignals::new(0.0, 0.0, 0.0, 0.0, 0.9));

        let keyspace_1_after = controller.inner.governor.local_bucket(1);
        let keyspace_2_after = controller.inner.governor.local_bucket(2);
        assert!(Arc::ptr_eq(&keyspace_1_after, &keyspace_2_before));
        assert!(!Arc::ptr_eq(&keyspace_2_after, &keyspace_2_before));
    }

    #[test]
    fn dominant_topk_keyspace_gets_penalized_refill() {
        let mut config = WriteAdmissionConfig::default();
        config.dominant_top_k = 1;
        config.resource_attribution_decay_factor = 1.0;
        config.max_keyspace_share = 0.5;
        config.default_dominant_threshold = 0.1;
        let controller = controller_with_config(config.clone());
        let _permit = match controller.admit(
            1,
            "prewrite",
            1,
            0,
            Deadline::from_now(Duration::from_secs(1)),
        ) {
            AdmitResult::Admitted(permit) => permit,
            _ => panic!("expected admitted request"),
        };
        controller.record_keyspace_attribution(
            1,
            KeyspaceAttribution {
                scheduler_key_count: 10_000,
                ..KeyspaceAttribution::default()
            },
        );

        controller.tick_with_pressure(PressureSignals::new(1.0, 0.0, 0.0, 0.0, 0.0));

        let bucket = controller.inner.governor.local_bucket(1);
        let unpenalized = f64_to_u64_saturating(controller.current_cost_refill_rate() as f64 * 0.5);
        assert!(bucket.current_refill_rate() < unpenalized);
    }

    #[test]
    fn oversized_request_rejected_when_keyspace_has_inflight() {
        let mut config = WriteAdmissionConfig::default();
        config.max_keyspace_inflight_cost = ReadableSize(2_000);
        let controller = controller_with_config(config);
        let _permit = match controller.admit(
            1,
            "prewrite",
            1,
            0,
            Deadline::from_now(Duration::from_secs(1)),
        ) {
            AdmitResult::Admitted(permit) => permit,
            _ => panic!("expected admitted request"),
        };

        match controller.admit(
            1,
            "prewrite",
            4_096,
            0,
            Deadline::from_now(Duration::from_secs(1)),
        ) {
            AdmitResult::Rejected(err) => {
                assert_eq!(err.reason(), AdmissionRejectReason::OversizedInflight);
            }
            _ => panic!("expected oversized inflight rejection"),
        }
    }

    #[test]
    fn reconcile_refund_and_debt_update_buckets_once() {
        let mut config = WriteAdmissionConfig::default();
        config.ewma_min_samples_for_debt = 0;
        let controller = controller_with_config(config);

        let permit = match controller.admit(
            1,
            "prewrite",
            1024,
            1,
            Deadline::from_now(Duration::from_secs(1)),
        ) {
            AdmitResult::Admitted(permit) => permit,
            _ => panic!("expected admitted request"),
        };
        let before_refund = controller.global_cost_bucket().available_tokens();
        let reconcile = permit.reconcile(0, 0).unwrap();
        assert_eq!(reconcile.refund, 5120);
        assert!(controller.global_cost_bucket().available_tokens() > before_refund);
        assert!(permit.reconcile(0, 0).is_none());

        let permit = match controller.admit(
            2,
            "prewrite",
            1,
            0,
            Deadline::from_now(Duration::from_secs(1)),
        ) {
            AdmitResult::Admitted(permit) => permit,
            _ => panic!("expected admitted request"),
        };
        let before_debt = controller.global_cost_bucket().debt();
        let reconcile = permit.reconcile(1024, 1).unwrap();
        assert!(reconcile.debt > 0);
        assert!(controller.global_cost_bucket().debt() > before_debt);
    }

    #[test]
    fn permit_drop_releases_original_state_after_map_removal() {
        let controller = controller_with_config(WriteAdmissionConfig::default());
        let permit = match controller.admit(
            1,
            "prewrite",
            1024,
            1,
            Deadline::from_now(Duration::from_secs(1)),
        ) {
            AdmitResult::Admitted(permit) => permit,
            _ => panic!("expected admitted request"),
        };
        let original_state = controller.keyspace_state(1).unwrap();
        assert_eq!(original_state.inflight_cost(), 5376);

        controller.inner.keyspace_states.remove(&1);
        let recreated_state = controller.get_or_create_keyspace_state(1);
        drop(permit);

        assert_eq!(original_state.inflight_cost(), 0);
        assert_eq!(recreated_state.inflight_cost(), 0);
    }

    #[test]
    fn timeout_reason_prefers_request_deadline_when_it_is_limiting() {
        let (request, _receiver) = PendingRequest::new(
            1,
            "prewrite",
            1,
            1,
            1,
            Deadline::from_now(Duration::from_nanos(1)),
            Duration::from_secs(1),
        );
        thread::sleep(Duration::from_millis(1));

        assert_eq!(timeout_reason(&request), Some(TimeoutReason::Deadline));
    }

    #[test]
    fn timeout_reason_uses_config_when_wait_limit_expires_first() {
        let (request, _receiver) = PendingRequest::new(
            1,
            "prewrite",
            1,
            1,
            1,
            Deadline::from_now(Duration::from_secs(1)),
            Duration::from_nanos(1),
        );
        thread::sleep(Duration::from_millis(1));

        assert_eq!(timeout_reason(&request), Some(TimeoutReason::Config));
    }

    #[test]
    fn pending_cap_rejection_does_not_increment_pending_accounting() {
        let mut config = WriteAdmissionConfig::default();
        config.low_watermark = 0.0;
        config.max_keyspace_pending_cost = ReadableSize(1_000);
        let controller = controller_with_config(config);
        controller.tick_with_pressure(PressureSignals::new(0.5, 0.0, 0.0, 0.0, 0.0));

        match controller.admit(
            1,
            "prewrite",
            1024,
            1,
            Deadline::from_now(Duration::from_secs(1)),
        ) {
            AdmitResult::Rejected(err) => {
                assert_eq!(err.reason(), AdmissionRejectReason::KeyspacePendingLimit);
            }
            _ => panic!("expected pending cap rejection"),
        }
        assert_eq!(controller.global_pending_cost(), 0);
        assert_eq!(controller.keyspace_state(1).unwrap().pending_cost(), 0);
    }

    #[test]
    fn update_config_rejects_invalid_runtime_config() {
        let controller = controller_with_config(WriteAdmissionConfig::default());
        let mut config = WriteAdmissionConfig::default();
        config.low_watermark = 0.9;
        config.high_watermark = 0.8;

        assert!(controller.update_config(&config).is_err());
        assert_eq!(
            controller.config().low_watermark,
            WriteAdmissionConfig::default().low_watermark
        );
    }

    #[test]
    fn update_config_applies_equal_dispatch_quantum() {
        let controller = controller_with_config(WriteAdmissionConfig::default());
        let mut config = WriteAdmissionConfig::default();
        config.enabled = true;
        config.dry_run = false;
        config.equal_dispatch_quantum = ReadableSize(4096);

        controller.update_config(&config).unwrap();

        assert_eq!(
            controller
                .inner
                .equal_dispatch_quantum
                .load(Ordering::Acquire),
            4096
        );
    }
}
