// Copyright 2022 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    cell::Cell,
    future::Future,
    pin::Pin,
    sync::Arc,
    task::{Context, Poll},
};

use pin_project::pin_project;
use trace_event::types::TraceContext;

use crate::{slab::TrackerToken, Tracker, GLOBAL_TRACKERS, INVALID_TRACKER_TOKEN};

thread_local! {
    static TLS_TRACKER_TOKEN: Cell<TrackerToken> = Cell::new(INVALID_TRACKER_TOKEN);
    // TODO: This might be better to be moved to trace_event module and properly referenced by the
    //   `TrackedFuture`.
    static TLS_TRACE_CTX: Cell<TraceContext> = Cell::new(TraceContext::default());
    // Best-effort RPC source address (host:port). Set at gRPC entry and propagated via
    // `TrackedFuture` or `RpcPeerFuture`.
    // Uses Arc<str> so cloning during future polling is a cheap refcount bump.
    static TLS_RPC_PEER: Cell<Option<Arc<str>>> = Cell::new(None);
}

pub fn set_tls_tracker_token(token: TrackerToken) {
    TLS_TRACKER_TOKEN.with(|c| {
        c.set(token);
    })
}

pub fn set_tls_trace_ctx(v: TraceContext) {
    TLS_TRACE_CTX.with(|c| c.set(v))
}

pub fn set_tls_rpc_peer(peer: Option<Arc<str>>) {
    TLS_RPC_PEER.with(|c| {
        c.set(peer);
    })
}

pub fn clear_tls_rpc_peer() {
    set_tls_rpc_peer(None);
}

pub fn get_tls_rpc_peer() -> Option<Arc<str>> {
    TLS_RPC_PEER.with(|c| {
        let v = c.take();
        let ret = v.clone();
        c.set(v);
        ret
    })
}

pub fn clear_tls_tracker_token() {
    set_tls_tracker_token(INVALID_TRACKER_TOKEN);
}

pub fn get_tls_tracker_token() -> TrackerToken {
    TLS_TRACKER_TOKEN.with(|c| c.get())
}

pub fn get_tls_trace_ctx() -> TraceContext {
    TLS_TRACE_CTX.with(|c| {
        let v = c.take();
        let ret = v.clone();
        c.set(v);
        ret
    })
}

pub fn with_tls_tracker<F>(mut f: F)
where
    F: FnMut(&mut Tracker),
{
    TLS_TRACKER_TOKEN.with(|c| {
        GLOBAL_TRACKERS.with_tracker(c.get(), &mut f);
    });
}

#[pin_project]
pub struct TrackedFuture<F> {
    #[pin]
    future: F,
    tracker: TrackerToken,
    trace_ctx: TraceContext,
    rpc_peer: Option<Arc<str>>,
}

impl<F> TrackedFuture<F> {
    pub fn new(future: F) -> TrackedFuture<F> {
        TrackedFuture {
            future,
            tracker: get_tls_tracker_token(),
            trace_ctx: get_tls_trace_ctx(),
            rpc_peer: get_tls_rpc_peer(),
        }
    }
}

impl<F: Future> Future for TrackedFuture<F> {
    type Output = F::Output;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.project();
        TLS_TRACKER_TOKEN.with(|c| {
            c.set(*this.tracker);
        });
        TLS_TRACE_CTX.with(|c| {
            c.set(this.trace_ctx.clone());
        });
        TLS_RPC_PEER.with(|c| {
            c.set(this.rpc_peer.clone());
        });

        let res = this.future.poll(cx);

        TLS_TRACKER_TOKEN.with(|c| c.set(INVALID_TRACKER_TOKEN));
        TLS_TRACE_CTX.with(|c| c.set(TraceContext::from_proto(&[], 0)));
        TLS_RPC_PEER.with(|c| c.set(None));

        res
    }
}

/// A future wrapper that only propagates `rpc_peer` TLS across async
/// boundaries.
///
/// This is intentionally separate from `TrackedFuture`. `TrackedFuture`
/// restores tracker/trace_ctx from a snapshot captured at creation time, which
/// overwrites whatever the inner future has set — making it unsafe to nest.
/// Since `future_*` functions in the gRPC layer manage their own tracker tokens
/// internally, wrapping them in `TrackedFuture` would clobber those per-request
/// tokens with stale values. `RpcPeerFuture` avoids this by only touching
/// `rpc_peer` TLS.
#[pin_project]
pub struct RpcPeerFuture<F> {
    #[pin]
    future: F,
    rpc_peer: Option<Arc<str>>,
}

impl<F> RpcPeerFuture<F> {
    /// Captures only `rpc_peer` from TLS and restores it when polled.
    ///
    /// This is intended for service-layer response futures where we need
    /// `rpc_peer` in downstream logs but must avoid inheriting tracker/trace
    /// TLS from the caller thread. Use `TrackedFuture` only when all three
    /// contexts (tracker/trace/rpc_peer) should be propagated together.
    pub fn new(future: F) -> RpcPeerFuture<F> {
        RpcPeerFuture {
            future,
            rpc_peer: get_tls_rpc_peer(),
        }
    }

    pub fn with_rpc_peer(future: F, rpc_peer: Option<Arc<str>>) -> RpcPeerFuture<F> {
        RpcPeerFuture { future, rpc_peer }
    }
}

impl<F: Future> Future for RpcPeerFuture<F> {
    type Output = F::Output;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.project();
        TLS_RPC_PEER.with(|c| {
            c.set(this.rpc_peer.clone());
        });
        let res = this.future.poll(cx);
        TLS_RPC_PEER.with(|c| c.set(None));
        res
    }
}
