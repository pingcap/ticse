// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
// Copyright 2026 PingCAP, Inc.

use std::{
    pin::Pin,
    sync::Arc,
    task::{Context, Poll},
    time::Duration,
};

use futures::{
    FutureExt, Sink, SinkExt, Stream, StreamExt,
    compat::Future01CompatExt,
    future::{BoxFuture, Either, poll_fn, select},
    ready,
    stream::FuturesUnordered,
};
use grpcio::{DuplexSink, RpcStatus, RpcStatusCode, UnarySink, UnarySinkResult, WriteFlags};
use kvproto::tikvpb::BatchCommandsResponse;
use protobuf::Message;
use tikv::server::{
    Config,
    rpc_serde::{RpcBodyKind, RpcSerdeLimiter, RpcSerdePermit},
};
use tikv_util::{
    config::{Tracker, VersionTrack},
    timer::SteadyTimer,
};

use super::rpc_context::BatchKeyspace;

const LARGE_BODY_SEND_TIMEOUT: Duration = Duration::from_secs(60);
const MAX_PENDING_BATCH_RESPONSES: usize = 16;
const MAX_PENDING_BATCH_RESPONSE_BYTES: u64 = 64 * 1024 * 1024;

// Bind every logical response to the outer send/admission span. The grpcio
// encode span is nested inside the synchronous send call on the same thread.
fn trace_batch_response(
    response: &BatchCommandsResponse,
    begin: &'static str,
    end: &'static str,
    binding: &'static str,
) -> Option<grpcio::diagnostics::Span> {
    if !grpcio::diagnostics::enabled() {
        return None;
    }
    let diagnostic = grpcio::diagnostics::Request::current();
    let mut span = grpcio::diagnostics::Span::new(begin, end, diagnostic.call);
    span.set_value(response.get_request_ids().len() as u64);
    for id in response.get_request_ids() {
        grpcio::diagnostics::record(grpcio::diagnostics::Event {
            call: diagnostic.call,
            request: *id,
            operation: span.operation_id(),
            ..grpcio::diagnostics::Event::new(binding)
        });
    }
    Some(span)
}

/// Holds large-body admission through send completion, with a bounded wait.
struct PendingSend {
    _permit: RpcSerdePermit,
    timeout: BoxFuture<'static, ()>,
}

impl PendingSend {
    fn new(permit: RpcSerdePermit) -> Self {
        Self {
            _permit: permit,
            timeout: SteadyTimer::default()
                .delay(LARGE_BODY_SEND_TIMEOUT)
                .compat()
                .map(|_| ())
                .boxed(),
        }
    }
}

fn send_timeout_error() -> grpcio::Error {
    grpcio::Error::RpcFailure(RpcStatus::with_message(
        RpcStatusCode::DEADLINE_EXCEEDED,
        "large-body response send timed out after 60s".to_owned(),
    ))
}

/// Acquire before serialization and hold admission until sending completes or
/// the large-body send timeout expires.
pub(super) struct LimitedUnarySink<T> {
    sink: UnarySink<T>,
    limiter: Option<Arc<RpcSerdeLimiter>>,
    keyspace_id: u32,
    limit_response: bool,
}

impl<T> LimitedUnarySink<T> {
    pub fn new(
        sink: UnarySink<T>,
        limiter: Option<Arc<RpcSerdeLimiter>>,
        keyspace_id: u32,
        limit_response: bool,
    ) -> Self {
        Self {
            sink,
            limiter,
            keyspace_id,
            limit_response,
        }
    }

    pub fn fail(self, status: RpcStatus) -> UnarySinkResult {
        self.sink.fail(status)
    }
}

impl<T: Message> LimitedUnarySink<T> {
    pub async fn success(self, response: T) -> grpcio::Result<()> {
        let permit = match &self.limiter {
            Some(limiter) => {
                let size = u64::from(response.compute_size());
                limiter.observe_body_size(size, self.keyspace_id, RpcBodyKind::GrpcResponse);
                if self.limit_response {
                    let mut span = grpcio::diagnostics::Span::new(
                        "rpc_response_admission_begin",
                        "rpc_response_admission_end",
                        grpcio::diagnostics::Request::current().call,
                    );
                    span.set_value(size);
                    let permit = limiter.acquire(size, self.keyspace_id).await;
                    drop(span);
                    permit
                } else {
                    None
                }
            }
            None => None,
        };
        let pending_send = permit.map(PendingSend::new);
        let send = self.sink.success(response);
        match pending_send {
            Some(mut pending) => {
                let result = match select(send, pending.timeout.as_mut()).await {
                    Either::Left((result, _)) => result,
                    Either::Right(((), _send)) => {
                        // grpcio exposes no cancellation handle for an already
                        // submitted unary send; bound the admission lifetime.
                        Err(send_timeout_error())
                    }
                };
                drop(pending);
                result
            }
            None => send.await,
        }
    }
}

/// Owns the stream's single writer. Each message snapshots the online
/// response-fairness switch before waiting for admission.
pub(super) struct LimitedBatchSink {
    sink: DuplexSink<BatchCommandsResponse>,
    keyspace: Arc<BatchKeyspace>,
    limiter: Option<(Arc<RpcSerdeLimiter>, Tracker<Config>)>,
    response_fairness: bool,
    pending: Option<(BatchCommandsResponse, WriteFlags)>,
    acquire: Option<BoxFuture<'static, Option<RpcSerdePermit>>>,
    sending: Option<PendingSend>,
    send_trace: Option<grpcio::diagnostics::Span>,
}

impl LimitedBatchSink {
    pub fn new(
        sink: DuplexSink<BatchCommandsResponse>,
        limiter: Option<(Arc<RpcSerdeLimiter>, Arc<VersionTrack<Config>>)>,
        keyspace: Arc<BatchKeyspace>,
    ) -> Self {
        let mut response_fairness = false;
        let limiter = limiter.map(|(limiter, config)| {
            let tracker = config.clone().tracker("grpc-serde-batch-encode".to_owned());
            response_fairness = config.value().grpc_response_use_fairness_pool;
            (limiter, tracker)
        });
        Self {
            sink,
            keyspace,
            limiter,
            response_fairness,
            pending: None,
            acquire: None,
            sending: None,
            send_trace: None,
        }
    }

    /// Shares the online size threshold with the response batcher,
    /// independently of whether response fairness currently gates send
    /// admission.
    pub fn response_limiter(&self) -> Option<Arc<RpcSerdeLimiter>> {
        self.limiter.as_ref().map(|(limiter, _)| limiter.clone())
    }

    pub fn enhance_batch(&mut self, enabled: bool) {
        self.sink.enhance_batch(enabled);
    }

    /// Lets ready responses bypass large responses waiting for admission.
    /// Admission futures belong to this send task, so cancellation drops both
    /// queued responses and their permits. Read-ahead stops at 16 responses or
    /// 64 MiB; the last response may exceed the byte budget on its own.
    pub async fn send_responses<S>(&mut self, mut responses: S) -> grpcio::Result<()>
    where
        S: Stream<Item = BatchCommandsResponse> + Unpin,
    {
        let mut waiting = FuturesUnordered::new();
        let mut pending_bytes = 0;
        let mut input_closed = false;
        loop {
            let next = poll_fn(|cx| -> Poll<grpcio::Result<_>> {
                // Register for peer cancellation even while every response is
                // waiting for admission and no write is in flight.
                ready!(Pin::new(&mut self.sink).poll_ready(cx))?;
                loop {
                    // Prefer admitted responses so a continuous stream of
                    // small responses cannot starve a large response.
                    if let Poll::Ready(Some((response, permit, size))) = waiting.poll_next_unpin(cx)
                    {
                        pending_bytes -= size;
                        return Poll::Ready(Ok(Some((response, permit))));
                    }
                    if input_closed {
                        return if waiting.is_empty() {
                            Poll::Ready(Ok(None))
                        } else {
                            Poll::Pending
                        };
                    }
                    if waiting.len() >= MAX_PENDING_BATCH_RESPONSES
                        || pending_bytes >= MAX_PENDING_BATCH_RESPONSE_BYTES
                    {
                        return Poll::Pending;
                    }
                    let response = match ready!(responses.poll_next_unpin(cx)) {
                        Some(response) => response,
                        None => {
                            input_closed = true;
                            continue;
                        }
                    };
                    match self.response_admission(&response) {
                        Some((size, acquire)) => {
                            pending_bytes += size;
                            waiting.push(async move { (response, acquire.await, size) });
                        }
                        None => return Poll::Ready(Ok(Some((response, None)))),
                    }
                }
            })
            .await?;
            let Some((response, permit)) = next else {
                return Ok(());
            };
            self.sending = permit.map(PendingSend::new);
            self.send_trace = trace_batch_response(
                &response,
                "rpc_response_send_begin",
                "rpc_response_send_end",
                "rpc_response_send_bind",
            );
            if let Err(err) = self
                .sink
                .start_send_unpin((response, WriteFlags::default().buffer_hint(false)))
            {
                self.sending = None;
                self.send_trace = None;
                return Err(err);
            }
            // No other task writes this sink. Flushing also holds admission
            // until write completion or the existing send timeout.
            self.flush().await?;
        }
    }

    fn response_admission(
        &mut self,
        response: &BatchCommandsResponse,
    ) -> Option<(u64, BoxFuture<'static, Option<RpcSerdePermit>>)> {
        let (limiter, tracker) = self.limiter.as_mut()?;
        if let Some(config) = tracker.any_new() {
            self.response_fairness = config.grpc_response_use_fairness_pool;
        }
        let size = u64::from(response.compute_size());
        let keyspace_id = self.keyspace.get().unwrap_or(0);
        limiter.observe_body_size(size, keyspace_id, RpcBodyKind::GrpcResponse);
        if !self.response_fairness || !limiter.is_large(size) {
            return None;
        }
        let limiter = limiter.clone();
        let span = trace_batch_response(
            response,
            "rpc_response_admission_begin",
            "rpc_response_admission_end",
            "rpc_response_admission_bind",
        );
        Some((
            size,
            async move {
                let permit = limiter.acquire(size, keyspace_id).await;
                drop(span);
                permit
            }
            .boxed(),
        ))
    }

    fn poll_sending(&mut self, cx: &mut Context<'_>) -> Poll<grpcio::Result<()>> {
        let Some(sending) = &mut self.sending else {
            return Poll::Ready(Ok(()));
        };
        let result = match Pin::new(&mut self.sink).poll_flush(cx) {
            Poll::Ready(result) => result,
            Poll::Pending => {
                ready!(sending.timeout.as_mut().poll(cx));
                // Propagate the error so the send task drops the sink and
                // cancels the stream rather than accumulating more writes.
                Err(send_timeout_error())
            }
        };
        self.sending = None;
        if result.is_err() {
            self.send_trace = None;
        }
        Poll::Ready(result)
    }

    fn poll_pending(&mut self, cx: &mut Context<'_>) -> Poll<grpcio::Result<()>> {
        ready!(self.poll_sending(cx))?;
        if self.pending.is_none() {
            return Poll::Ready(Ok(()));
        }
        // Wait for the previous write before acquiring the next permit.
        ready!(Pin::new(&mut self.sink).poll_ready(cx))?;
        let permit = match &mut self.acquire {
            Some(acquire) => ready!(acquire.as_mut().poll(cx)),
            None => None,
        };
        self.acquire = None;
        let mut item = self.pending.take().unwrap();
        self.send_trace = trace_batch_response(
            &item.0,
            "rpc_response_send_begin",
            "rpc_response_send_end",
            "rpc_response_send_bind",
        );
        if let Some(permit) = permit {
            // Flush every admitted message, including under enhanced batching,
            // so a buffered message cannot hold the last permit indefinitely.
            item.1 = item.1.buffer_hint(false);
            self.sending = Some(PendingSend::new(permit));
        }
        if let Err(err) = Pin::new(&mut self.sink).start_send(item) {
            self.sending = None;
            self.send_trace = None;
            return Poll::Ready(Err(err));
        }
        self.poll_sending(cx)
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
        self.acquire = self.response_admission(&item.0).map(|(_, acquire)| acquire);
        self.pending = Some(item);
        Ok(())
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<grpcio::Result<()>> {
        ready!(self.poll_pending(cx))?;
        let result = ready!(Pin::new(&mut self.sink).poll_flush(cx));
        self.send_trace = None;
        Poll::Ready(result)
    }

    fn poll_close(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<grpcio::Result<()>> {
        ready!(self.poll_pending(cx))?;
        Pin::new(&mut self.sink).poll_close(cx)
    }
}
