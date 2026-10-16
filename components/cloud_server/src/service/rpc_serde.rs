// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
// Copyright 2026 PingCAP, Inc.

use std::{
    pin::Pin,
    sync::Arc,
    task::{Context, Poll},
};

use futures::{FutureExt, Sink, future::BoxFuture, ready};
use grpcio::{DuplexSink, RpcStatus, UnarySink, UnarySinkResult, WriteFlags};
use kvproto::tikvpb::{
    BatchCommandsResponse, BatchCommandsResponse_Response_oneof_cmd as BatchResponse,
};
use protobuf::Message;
use tikv::server::{
    Config,
    rpc_serde::{RpcSerdeLimiter, RpcSerdePermit},
};
use tikv_util::config::{Tracker, VersionTrack};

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
