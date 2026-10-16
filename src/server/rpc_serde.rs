// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
// Copyright 2026 PingCAP, Inc.

//! Shared admission for synchronous large-body RPC codecs and response copying.

use std::sync::{Arc, Mutex, MutexGuard};

use tikv_util::config::{Tracker, VersionTrack};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

use super::Config;

/// One service-wide budget for large protobuf bodies in both directions.
/// Retain the same semaphore across online changes so active codecs still
/// count.
pub struct RpcSerdeLimiter {
    semaphore: Arc<Semaphore>,
    state: Mutex<LimiterState>,
}

struct LimiterState {
    tracker: Tracker<Config>,
    threshold: u64,
    concurrency: usize,
    response_fairness: bool,
    // Retire these permits as active codecs finish or queued acquisitions resume.
    shrink_debt: usize,
}

/// Releases codec admission immediately, retiring a permit after an online
/// shrink.
pub struct RpcSerdePermit {
    permit: Option<OwnedSemaphorePermit>,
    limiter: Arc<RpcSerdeLimiter>,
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
            state.concurrency = concurrency;
        }
        state
    }

    /// Whether the payload exceeds the current online size threshold.
    pub fn is_large(&self, size: u64) -> bool {
        size > self.state().threshold
    }

    /// Suspend the task instead of blocking a fairness or gRPC worker.
    /// Recheck the policy after waiting so a reduced limit also gates waiters.
    pub async fn acquire(self: &Arc<Self>, size: u64) -> Option<RpcSerdePermit> {
        loop {
            if !self.is_large(size) {
                return None;
            }
            let permit = self
                .semaphore
                .clone()
                .acquire_owned()
                .await
                .expect("RPC serde semaphore is never closed");
            let mut state = self.state();
            if state.shrink_debt > 0 {
                state.shrink_debt -= 1;
                permit.forget();
                continue;
            }
            if size <= state.threshold {
                drop(permit);
                return None;
            }
            return Some(RpcSerdePermit {
                permit: Some(permit),
                limiter: self.clone(),
            });
        }
    }

    /// Admits remote response copying or decoding when response fairness is
    /// enabled. Snapshot the switch before waiting, as for gRPC responses.
    pub async fn acquire_response(self: &Arc<Self>, size: u64) -> Option<RpcSerdePermit> {
        let enabled = self.state().response_fairness;
        if !enabled {
            return None;
        }
        self.acquire(size).await
    }
}
