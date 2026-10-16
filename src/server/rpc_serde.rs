// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
// Copyright 2026 PingCAP, Inc.

//! Shared admission for large-body RPC codecs, response copying and sends.

use std::sync::{Arc, Mutex, MutexGuard};

use prometheus::Histogram;
use tikv_util::{
    config::{Tracker, VersionTrack},
    time::Instant,
};
use tokio::sync::{Notify, OwnedSemaphorePermit, Semaphore};

use super::{
    Config,
    metrics::{
        RPC_LARGE_BODY_SEMAPHORE_HOLD_DURATION, RPC_LARGE_BODY_SEMAPHORE_WAIT_DURATION,
        RPC_LARGE_BODY_SIZE,
    },
};

/// Message boundary used to distinguish incoming remote responses from outgoing
/// gRPC responses, without counting remote copying and decoding twice.
pub enum RpcBodyKind {
    GrpcRequest,
    GrpcResponse,
    RemoteResponse,
}

/// One service-wide budget for large protobuf bodies in both directions.
/// Retain the same semaphore across online changes so active operations still
/// count.
pub struct RpcSerdeLimiter {
    semaphore: Arc<Semaphore>,
    unlimited: Notify,
    state: Mutex<LimiterState>,
}

struct LimiterState {
    tracker: Tracker<Config>,
    threshold: u64,
    concurrency: usize,
    response_fairness: bool,
    // Retire these permits as active operations finish or queued acquisitions resume.
    shrink_debt: usize,
}

/// Releases admission on drop, retiring a permit after an online shrink.
pub struct RpcSerdePermit {
    permit: Option<OwnedSemaphorePermit>,
    limiter: Arc<RpcSerdeLimiter>,
    acquired_at: Instant,
    hold_duration: Histogram,
}

impl Drop for RpcSerdePermit {
    fn drop(&mut self) {
        let permit = self.permit.take().unwrap();
        let mut state = self.limiter.state();
        if state.shrink_debt > 0 {
            state.shrink_debt -= 1;
            permit.forget();
        } else {
            drop(permit);
        }
        drop(state);
        self.hold_duration
            .observe(self.acquired_at.saturating_elapsed_secs());
    }
}

impl RpcSerdeLimiter {
    /// Creates one shared budget tracking online server configuration changes.
    pub fn new(config: Arc<VersionTrack<Config>>) -> Self {
        let tracker = config.clone().tracker("grpc-serde-limit".to_owned());
        let config = config.value();
        Self {
            semaphore: Arc::new(Semaphore::new(
                config.grpc_fairness_large_body_max_concurrency,
            )),
            unlimited: Notify::new(),
            state: Mutex::new(LimiterState {
                tracker,
                threshold: config.grpc_fairness_large_body_threshold.0,
                concurrency: config.grpc_fairness_large_body_max_concurrency,
                response_fairness: config.grpc_response_use_fairness_pool,
                shrink_debt: 0,
            }),
        }
    }

    /// Refresh before admission and release, including on existing streams.
    fn state(&self) -> MutexGuard<'_, LimiterState> {
        let mut state = self.state.lock().unwrap();
        let updated = state.tracker.any_new().map(|config| {
            (
                config.grpc_fairness_large_body_threshold.0,
                config.grpc_fairness_large_body_max_concurrency,
                config.grpc_response_use_fairness_pool,
            )
        });
        if let Some((threshold, concurrency, response_fairness)) = updated {
            state.threshold = threshold;
            state.response_fairness = response_fairness;
            if concurrency > state.concurrency {
                let delta = concurrency - state.concurrency;
                let canceled_debt = delta.min(state.shrink_debt);
                state.shrink_debt -= canceled_debt;
                self.semaphore.add_permits(delta - canceled_debt);
            } else {
                let mut delta = state.concurrency - concurrency;
                // Remove free permits in batches. Permits already reserved for
                // waiters are retired after acquisition, before entering a codec.
                while delta > 0 {
                    let count = delta
                        .min(self.semaphore.available_permits())
                        .min(u32::MAX as usize);
                    if count == 0 {
                        break;
                    }
                    let Ok(permit) = self.semaphore.clone().try_acquire_many_owned(count as u32)
                    else {
                        break;
                    };
                    permit.forget();
                    delta -= count;
                }
                state.shrink_debt += delta;
            }
            if concurrency == 0 && state.concurrency != 0 {
                self.unlimited.notify_waiters();
            }
            state.concurrency = concurrency;
        }
        state
    }

    /// Whether the payload exceeds the current online size threshold.
    pub fn is_large(&self, size: u64) -> bool {
        size > self.state().threshold
    }

    /// Records an oversized payload once at its message boundary, even when
    /// concurrency is unlimited. Do not call for each subsequent codec step.
    pub fn observe_body_size(&self, size: u64, keyspace_id: u32, kind: RpcBodyKind) {
        if !self.is_large(size) {
            return;
        }
        let (direction, source) = match kind {
            RpcBodyKind::GrpcRequest => ("request", "grpc"),
            RpcBodyKind::GrpcResponse => ("response", "grpc"),
            RpcBodyKind::RemoteResponse => ("response", "remote_coprocessor"),
        };
        RPC_LARGE_BODY_SIZE
            .with_label_values(&[&keyspace_id.to_string(), direction, source])
            .observe(size as f64);
    }

    fn needs_admission(&self, size: u64) -> bool {
        let state = self.state();
        state.concurrency != 0 && size > state.threshold
    }

    /// Suspend the task instead of blocking a fairness or gRPC worker.
    /// Recheck the policy after waiting so a reduced limit also gates waiters.
    /// Unknown request tenants use keyspace zero, as in request scheduling.
    /// Wait samples include cancellation and threshold changes that bypass
    /// admission.
    pub async fn acquire(self: &Arc<Self>, size: u64, keyspace_id: u32) -> Option<RpcSerdePermit> {
        if !self.needs_admission(size) {
            return None;
        }
        let keyspace_id = keyspace_id.to_string();
        let hold_duration =
            RPC_LARGE_BODY_SEMAPHORE_HOLD_DURATION.with_label_values(&[&keyspace_id]);
        let wait_timer = RPC_LARGE_BODY_SEMAPHORE_WAIT_DURATION
            .with_label_values(&[&keyspace_id])
            .start_timer();
        loop {
            // Register before refreshing policy: notify_waiters also wakes
            // Notified futures created but not yet polled. Disabling admission
            // must release queued tasks without waiting for an active send.
            let unlimited = self.unlimited.notified();
            if !self.needs_admission(size) {
                return None;
            }
            let permit = tokio::select! {
                permit = self.semaphore.clone().acquire_owned() => {
                    permit.expect("RPC serde semaphore is never closed")
                }
                () = unlimited => continue,
            };
            let acquired_at = Instant::now();
            let mut state = self.state();
            if state.shrink_debt > 0 {
                state.shrink_debt -= 1;
                permit.forget();
                continue;
            }
            if state.concurrency == 0 || size <= state.threshold {
                drop(permit);
                return None;
            }
            drop(state);
            wait_timer.observe_duration();
            return Some(RpcSerdePermit {
                permit: Some(permit),
                limiter: self.clone(),
                acquired_at,
                hold_duration,
            });
        }
    }

    /// Admits remote response copying or decoding when response fairness is
    /// enabled. Snapshot the switch before waiting, as for gRPC responses.
    pub async fn acquire_response(
        self: &Arc<Self>,
        size: u64,
        keyspace_id: u32,
    ) -> Option<RpcSerdePermit> {
        let enabled = self.state().response_fairness;
        if !enabled {
            return None;
        }
        self.acquire(size, keyspace_id).await
    }
}
