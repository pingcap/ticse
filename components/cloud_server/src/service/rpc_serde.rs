// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
// Copyright 2026 PingCAP, Inc.

use std::{
    pin::Pin,
    sync::{Arc, Mutex, MutexGuard},
    task::{Context, Poll},
};

use futures::{FutureExt, Sink, future::BoxFuture, ready};
use grpcio::{DuplexSink, RpcStatus, UnarySink, UnarySinkResult, WriteFlags};
use kvproto::tikvpb::{
    BatchCommandsResponse, BatchCommandsResponse_Response_oneof_cmd as BatchResponse,
};
use protobuf::Message;
use tikv::server::Config;
use tikv_util::config::{Tracker, VersionTrack};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

/// One service-wide budget for large protobuf bodies in both directions.
/// Retain the same semaphore across online changes so active codecs still
/// count.
pub(super) struct RpcSerdeLimiter {
    semaphore: Arc<Semaphore>,
    state: Mutex<LimiterState>,
}

struct LimiterState {
    tracker: Tracker<Config>,
    threshold: u64,
    concurrency: usize,
    // Retire these permits as active codecs finish or queued acquisitions resume.
    shrink_debt: usize,
}

/// Releases codec admission immediately, retiring a permit after an online
/// shrink.
pub(super) struct RpcSerdePermit {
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
            )
        });
        if let Some((threshold, concurrency)) = updated {
            state.threshold = threshold;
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
}

/// Acquire before grpcio's synchronous serialization and release before IO.
pub(super) struct LimitedUnarySink<T> {
    sink: UnarySink<T>,
    limiter: Option<Arc<RpcSerdeLimiter>>,
}

impl<T> LimitedUnarySink<T> {
    pub fn new(sink: UnarySink<T>, limiter: Option<Arc<RpcSerdeLimiter>>) -> Self {
        Self { sink, limiter }
    }

    pub fn fail(self, status: RpcStatus) -> UnarySinkResult {
        self.sink.fail(status)
    }
}

impl<T: Message> LimitedUnarySink<T> {
    pub async fn success(self, response: T) -> grpcio::Result<()> {
        let permit = match &self.limiter {
            Some(limiter) => limiter.acquire(u64::from(response.compute_size())).await,
            None => None,
        };
        let send = self.sink.success(response);
        drop(permit);
        send.await
    }
}

/// Buffer at most one response while waiting for the shared serde budget.
/// Each message snapshots the online response-fairness switch.
pub(super) struct LimitedBatchSink {
    sink: DuplexSink<BatchCommandsResponse>,
    limiter: Option<(Arc<RpcSerdeLimiter>, Tracker<Config>)>,
    response_fairness: bool,
    pending: Option<(BatchCommandsResponse, WriteFlags)>,
    acquire: Option<BoxFuture<'static, Option<RpcSerdePermit>>>,
}

impl LimitedBatchSink {
    pub fn new(
        sink: DuplexSink<BatchCommandsResponse>,
        limiter: Option<(Arc<RpcSerdeLimiter>, Arc<VersionTrack<Config>>)>,
    ) -> Self {
        let mut response_fairness = false;
        let limiter = limiter.map(|(limiter, config)| {
            let tracker = config.clone().tracker("grpc-serde-batch-encode".to_owned());
            response_fairness = config.value().grpc_response_use_fairness_pool;
            (limiter, tracker)
        });
        Self {
            sink,
            limiter,
            response_fairness,
            pending: None,
            acquire: None,
        }
    }

    pub fn enhance_batch(&mut self, enabled: bool) {
        self.sink.enhance_batch(enabled);
    }

    fn poll_pending(&mut self, cx: &mut Context<'_>) -> Poll<grpcio::Result<()>> {
        if self.pending.is_none() {
            return Poll::Ready(Ok(()));
        }
        // Do not retain a CPU permit while waiting for transport readiness.
        ready!(Pin::new(&mut self.sink).poll_ready(cx))?;
        let permit = match &mut self.acquire {
            Some(acquire) => ready!(acquire.as_mut().poll(cx)),
            None => None,
        };
        self.acquire = None;
        let result = Pin::new(&mut self.sink).start_send(self.pending.take().unwrap());
        drop(permit);
        Poll::Ready(result)
    }
}

impl Sink<(BatchCommandsResponse, WriteFlags)> for LimitedBatchSink {
    type Error = grpcio::Error;

    fn poll_ready(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<grpcio::Result<()>> {
        ready!(self.poll_pending(cx))?;
        Pin::new(&mut self.sink).poll_ready(cx)
    }

    fn start_send(
        mut self: Pin<&mut Self>,
        item: (BatchCommandsResponse, WriteFlags),
    ) -> grpcio::Result<()> {
        debug_assert!(self.pending.is_none());
        let this = &mut *self;
        if let Some((limiter, tracker)) = &mut this.limiter {
            if let Some(config) = tracker.any_new() {
                this.response_fairness = config.grpc_response_use_fairness_pool;
            }
            // Only coprocessor and BatchGet payloads need an encoding size check.
            let check_size = this.response_fairness
                && item.0.get_responses().iter().any(|response| {
                    matches!(
                        response.cmd.as_ref(),
                        Some(BatchResponse::Coprocessor(_) | BatchResponse::BatchGet(_))
                    )
                });
            if check_size {
                let size = u64::from(item.0.compute_size());
                if limiter.is_large(size) {
                    let limiter = limiter.clone();
                    this.acquire = Some(async move { limiter.acquire(size).await }.boxed());
                }
            }
        }
        self.pending = Some(item);
        Ok(())
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<grpcio::Result<()>> {
        ready!(self.poll_pending(cx))?;
        Pin::new(&mut self.sink).poll_flush(cx)
    }

    fn poll_close(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<grpcio::Result<()>> {
        ready!(self.poll_pending(cx))?;
        Pin::new(&mut self.sink).poll_close(cx)
    }
}
