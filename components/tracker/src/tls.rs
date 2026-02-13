// Copyright 2022 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    cell::{Cell, RefCell},
    future::Future,
    pin::Pin,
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
    // Best-effort RPC source address (host:port). Set at gRPC entry and propagated via TrackedFuture.
    static TLS_RPC_PEER: RefCell<Option<String>> = RefCell::new(None);
}

pub fn set_tls_tracker_token(token: TrackerToken) {
    TLS_TRACKER_TOKEN.with(|c| {
        c.set(token);
    })
}

pub fn set_tls_trace_ctx(v: TraceContext) {
    TLS_TRACE_CTX.with(|c| c.set(v))
}

pub fn set_tls_rpc_peer(peer: Option<String>) {
    TLS_RPC_PEER.with(|c| {
        *c.borrow_mut() = peer;
    })
}

pub fn clear_tls_rpc_peer() {
    set_tls_rpc_peer(None);
}

pub fn get_tls_rpc_peer() -> Option<String> {
    TLS_RPC_PEER.with(|c| c.borrow().clone())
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
    rpc_peer: Option<String>,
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
            *c.borrow_mut() = this.rpc_peer.clone();
        });

        let res = this.future.poll(cx);

        TLS_TRACKER_TOKEN.with(|c| c.set(INVALID_TRACKER_TOKEN));
        TLS_TRACE_CTX.with(|c| c.set(TraceContext::from_proto(&[], 0)));
        TLS_RPC_PEER.with(|c| *c.borrow_mut() = None);

        res
    }
}
