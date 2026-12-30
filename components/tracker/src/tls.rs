// Copyright 2022 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2022 PingCAP, Inc.

use std::{
    cell::Cell,
    future::Future,
    pin::Pin,
    task::{Context, Poll},
};

use pin_project::pin_project;
use trace_event::types::TraceContext;

use crate::{GLOBAL_TRACKERS, INVALID_TRACKER_TOKEN, Tracker, slab::TrackerToken};

#[derive(Clone, Copy)]
struct TlsTrackerState {
    token: TrackerToken,
    pending_cache_misses: u64,
}

thread_local! {
    static TLS_TRACKER_STATE: Cell<TlsTrackerState> = const { Cell::new(TlsTrackerState {
        token: INVALID_TRACKER_TOKEN,
        pending_cache_misses: 0,
    }) };
    static TLS_KV_ENGINE_BLOCK_READ_COUNT: Cell<Option<u64>> = const { Cell::new(None) };
    // TODO: This might be better to be moved to trace_event module and properly referenced by the
    //   `TrackedFuture`.
    static TLS_TRACE_CTX: Cell<TraceContext> = Cell::new(TraceContext::default());
}

pub fn set_tls_tracker_token(token: TrackerToken) {
    let previous = get_tls_tracker_token();
    if previous != token {
        flush_pending_cache_misses(previous);
    }
    replace_tls_tracker_token(token);
}

fn replace_tls_tracker_token(token: TrackerToken) {
    TLS_TRACKER_STATE.with(|state| {
        let mut current = state.get();
        current.token = token;
        state.set(current);
    });
}

pub fn set_tls_trace_ctx(v: TraceContext) {
    TLS_TRACE_CTX.with(|c| c.set(v))
}

pub fn clear_tls_tracker_token() {
    set_tls_tracker_token(INVALID_TRACKER_TOKEN);
}

pub fn clear_tls_trace_ctx() {
    set_tls_trace_ctx(TraceContext::default());
}

pub fn get_tls_tracker_token() -> TrackerToken {
    TLS_TRACKER_STATE.with(|state| state.get().token)
}

/// Starts counting KV engine backing block reads on this thread.
///
/// Collection scopes must not be nested on the same thread.
pub fn begin_kv_engine_block_read_collection() {
    TLS_KV_ENGINE_BLOCK_READ_COUNT.with(|count| {
        debug_assert!(count.get().is_none(), "nested block-read collection");
        count.set(Some(0));
    });
}

/// Stops counting KV engine backing block reads and returns the scoped count.
pub fn finish_kv_engine_block_read_collection() -> u64 {
    TLS_KV_ENGINE_BLOCK_READ_COUNT.with(|count| count.replace(None).unwrap_or(0))
}

/// Records one KV engine backing block read when scoped collection is active.
#[inline]
pub fn record_kv_engine_block_read() {
    TLS_KV_ENGINE_BLOCK_READ_COUNT.with(|count| {
        if let Some(value) = count.get() {
            count.set(Some(value.wrapping_add(1)));
        }
    });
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
    GLOBAL_TRACKERS.with_tracker(get_tls_tracker_token(), &mut f);
}

/// Records one kvengine cache miss for the current request's RU v2 metrics.
///
/// Misses are buffered in TLS and merged into the global tracker at tracker
/// boundaries, avoiding a global tracker lock for every cache miss.
/// An active scoped block-read collection is advanced even without a tracker.
#[inline]
pub fn record_kv_engine_cache_miss() {
    record_kv_engine_block_read();
    TLS_TRACKER_STATE.with(|state| {
        let mut current = state.get();
        if current.token == INVALID_TRACKER_TOKEN {
            return;
        }
        current.pending_cache_misses = current.pending_cache_misses.saturating_add(1);
        state.set(current);
    });
}

pub(crate) fn take_pending_cache_misses(token: TrackerToken) -> u64 {
    TLS_TRACKER_STATE.with(|state| {
        let mut current = state.get();
        if token == INVALID_TRACKER_TOKEN || token != current.token {
            return 0;
        }
        let pending = current.pending_cache_misses;
        current.pending_cache_misses = 0;
        state.set(current);
        pending
    })
}

fn flush_pending_cache_misses(token: TrackerToken) {
    if token == INVALID_TRACKER_TOKEN {
        return;
    }
    GLOBAL_TRACKERS.flush_pending_cache_misses(token);
}

struct TlsContextGuard {
    prev_tracker: TrackerToken,
    prev_trace_ctx: TraceContext,
}

impl TlsContextGuard {
    fn install(tracker: TrackerToken, trace_ctx: TraceContext) -> Self {
        let prev_tracker = get_tls_tracker_token();
        let prev_trace_ctx = get_tls_trace_ctx();
        set_tls_tracker_token(tracker);
        set_tls_trace_ctx(trace_ctx);
        Self {
            prev_tracker,
            prev_trace_ctx,
        }
    }
}

impl Drop for TlsContextGuard {
    fn drop(&mut self) {
        flush_pending_cache_misses(get_tls_tracker_token());
        replace_tls_tracker_token(self.prev_tracker);
        set_tls_trace_ctx(std::mem::take(&mut self.prev_trace_ctx));
    }
}

#[pin_project]
pub struct TrackedFuture<F> {
    #[pin]
    future: F,
    tracker: TrackerToken,
    trace_ctx: TraceContext,
}

impl<F> TrackedFuture<F> {
    pub fn new(future: F) -> TrackedFuture<F> {
        TrackedFuture {
            future,
            tracker: get_tls_tracker_token(),
            trace_ctx: get_tls_trace_ctx(),
        }
    }

    /// Wraps a future, capturing the current request context when tracking is
    /// enabled.
    ///
    /// With tracking disabled, each poll starts with an invalid tracker and
    /// the default trace context. Both modes restore the previous thread-local
    /// context after the poll.
    pub fn new_with_tracking(future: F, tracked: bool) -> TrackedFuture<F> {
        // Select only the context in this branch. Moving the future through
        // both branches can reserve a separate stack slot for each move.
        let (tracker, trace_ctx) = if tracked {
            (get_tls_tracker_token(), get_tls_trace_ctx())
        } else {
            (INVALID_TRACKER_TOKEN, TraceContext::default())
        };
        TrackedFuture {
            future,
            tracker,
            trace_ctx,
        }
    }
}

impl<F: Future> Future for TrackedFuture<F> {
    type Output = F::Output;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.project();
        let _tls_guard = TlsContextGuard::install(*this.tracker, this.trace_ctx.clone());
        this.future.poll(cx)
    }
}

#[cfg(test)]
mod tests {
    use std::{
        panic::{AssertUnwindSafe, catch_unwind},
        pin::Pin,
        task::{RawWaker, RawWakerVTable, Waker},
        thread,
    };

    use super::*;
    use crate::{RequestInfo, RequestType};

    fn new_test_tracker(task_id: u64) -> TrackerToken {
        GLOBAL_TRACKERS.insert(Tracker::new(RequestInfo {
            region_id: 1,
            start_ts: 0,
            task_id,
            resource_group_tag: vec![],
            request_type: RequestType::Unknown,
            is_remote: false,
            remote_decision_reason: "",
        }))
    }

    fn noop_waker() -> Waker {
        fn clone(_: *const ()) -> RawWaker {
            RawWaker::new(std::ptr::null(), &VTABLE)
        }
        fn wake(_: *const ()) {}
        fn wake_by_ref(_: *const ()) {}
        fn drop(_: *const ()) {}

        static VTABLE: RawWakerVTable = RawWakerVTable::new(clone, wake, wake_by_ref, drop);

        unsafe { Waker::from_raw(RawWaker::new(std::ptr::null(), &VTABLE)) }
    }

    fn poll_once<F: Future>(future: Pin<&mut F>) -> Poll<F::Output> {
        let waker = noop_waker();
        let mut cx = Context::from_waker(&waker);
        future.poll(&mut cx)
    }

    fn assert_trace_ctx_eq(lhs: TraceContext, rhs: &TraceContext) {
        assert_eq!(lhs.trace_id, rhs.trace_id);
        assert_eq!(lhs.control_flags(), rhs.control_flags());
    }

    fn cache_miss_count(token: TrackerToken) -> u64 {
        GLOBAL_TRACKERS
            .with_tracker(token, |tracker| tracker.metrics.kv_engine_cache_miss)
            .unwrap()
    }

    #[test]
    fn test_cache_misses_are_merged_when_tracker_changes() {
        let first = new_test_tracker(1);
        let second = new_test_tracker(2);

        set_tls_tracker_token(first);
        for _ in 0..3 {
            record_kv_engine_cache_miss();
        }

        set_tls_tracker_token(second);
        for _ in 0..5 {
            record_kv_engine_cache_miss();
        }

        assert_eq!(cache_miss_count(first), 3);
        assert_eq!(cache_miss_count(second), 5);

        clear_tls_tracker_token();
        GLOBAL_TRACKERS.remove(first);
        GLOBAL_TRACKERS.remove(second);
    }

    #[test]
    fn test_cache_misses_are_visible_when_tracker_is_removed() {
        let token = new_test_tracker(1);
        set_tls_tracker_token(token);
        for _ in 0..7 {
            record_kv_engine_cache_miss();
        }

        let tracker = GLOBAL_TRACKERS.remove(token).unwrap();
        assert_eq!(tracker.metrics.kv_engine_cache_miss, 7);

        clear_tls_tracker_token();
    }

    #[test]
    fn test_cache_miss_without_tracker_is_not_carried_to_next_request() {
        clear_tls_tracker_token();
        record_kv_engine_cache_miss();

        let token = new_test_tracker(1);
        set_tls_tracker_token(token);
        record_kv_engine_cache_miss();

        assert_eq!(cache_miss_count(token), 1);

        clear_tls_tracker_token();
        GLOBAL_TRACKERS.remove(token);
    }

    struct CacheMissOnPoll {
        first_poll: bool,
    }

    impl Future for CacheMissOnPoll {
        type Output = ();

        fn poll(mut self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Self::Output> {
            record_kv_engine_cache_miss();
            if self.first_poll {
                Poll::Ready(())
            } else {
                self.first_poll = true;
                Poll::Pending
            }
        }
    }

    #[test]
    fn test_cache_misses_are_flushed_when_tracked_future_moves_threads() {
        let token = new_test_tracker(1);
        set_tls_tracker_token(token);
        let future = Box::pin(TrackedFuture::new(CacheMissOnPoll { first_poll: false }));
        clear_tls_tracker_token();

        let future = thread::spawn(move || {
            let mut future = future;
            assert!(matches!(poll_once(future.as_mut()), Poll::Pending));
            future
        })
        .join()
        .unwrap();

        thread::spawn(move || {
            let mut future = future;
            assert!(matches!(poll_once(future.as_mut()), Poll::Ready(())));
        })
        .join()
        .unwrap();

        assert_eq!(cache_miss_count(token), 2);
        GLOBAL_TRACKERS.remove(token);
    }

    #[test]
    fn test_tracked_future_restores_outer_tls_after_nested_poll() {
        let outer_tracker = new_test_tracker(1);
        let outer_trace_ctx = TraceContext::from_proto(b"outer", 1);
        set_tls_tracker_token(outer_tracker);
        set_tls_trace_ctx(outer_trace_ctx.clone());

        let mut future = std::pin::pin!(TrackedFuture::new({
            let outer_trace_ctx = outer_trace_ctx.clone();
            async move {
                assert_eq!(get_tls_tracker_token(), outer_tracker);
                assert_trace_ctx_eq(get_tls_trace_ctx(), &outer_trace_ctx);

                let inner_trace_ctx = outer_trace_ctx.clone();
                TrackedFuture::new(async move {
                    assert_eq!(get_tls_tracker_token(), outer_tracker);
                    assert_trace_ctx_eq(get_tls_trace_ctx(), &inner_trace_ctx);
                })
                .await;

                assert_eq!(get_tls_tracker_token(), outer_tracker);
                assert_trace_ctx_eq(get_tls_trace_ctx(), &outer_trace_ctx);
            }
        }));

        assert!(matches!(poll_once(future.as_mut()), Poll::Ready(())));
        assert_eq!(get_tls_tracker_token(), outer_tracker);
        assert_trace_ctx_eq(get_tls_trace_ctx(), &outer_trace_ctx);

        clear_tls_tracker_token();
        clear_tls_trace_ctx();
        GLOBAL_TRACKERS.remove(outer_tracker);
    }

    #[test]
    fn test_tracked_future_restores_previous_tls_after_panic() {
        let captured_tracker = new_test_tracker(1);
        let prev_tracker = new_test_tracker(2);
        let captured_trace_ctx = TraceContext::from_proto(b"captured", 1);
        let prev_trace_ctx = TraceContext::from_proto(b"prev", 2);

        set_tls_tracker_token(captured_tracker);
        set_tls_trace_ctx(captured_trace_ctx.clone());
        let mut future = std::pin::pin!(TrackedFuture::new(async {
            record_kv_engine_cache_miss();
            panic!("tracked future panic");
        }));

        set_tls_tracker_token(prev_tracker);
        set_tls_trace_ctx(prev_trace_ctx.clone());

        let result = catch_unwind(AssertUnwindSafe(|| poll_once(future.as_mut())));
        result.unwrap_err();
        assert_eq!(get_tls_tracker_token(), prev_tracker);
        assert_trace_ctx_eq(get_tls_trace_ctx(), &prev_trace_ctx);
        assert_eq!(cache_miss_count(captured_tracker), 1);

        clear_tls_tracker_token();
        clear_tls_trace_ctx();
        GLOBAL_TRACKERS.remove(captured_tracker);
        GLOBAL_TRACKERS.remove(prev_tracker);
    }

    #[test]
    fn test_untracked_future_scopes_tls_without_capturing_outer_context() {
        let outer_tracker = new_test_tracker(1);
        let inner_tracker = new_test_tracker(2);
        let outer_trace_ctx = TraceContext::from_proto(b"outer", 1);
        let inner_trace_ctx = TraceContext::from_proto(b"inner", 2);
        set_tls_tracker_token(outer_tracker);
        set_tls_trace_ctx(outer_trace_ctx.clone());

        let mut future = std::pin::pin!(TrackedFuture::new_with_tracking(
            {
                let inner_trace_ctx = inner_trace_ctx.clone();
                async move {
                    assert_eq!(get_tls_tracker_token(), INVALID_TRACKER_TOKEN);
                    assert_trace_ctx_eq(get_tls_trace_ctx(), &TraceContext::default());

                    // Simulate a BatchCommands helper setting request-local context.
                    set_tls_tracker_token(inner_tracker);
                    set_tls_trace_ctx(inner_trace_ctx);
                }
            },
            false,
        ));
        assert!(matches!(poll_once(future.as_mut()), Poll::Ready(())));

        // The outer context is restored on the worker thread.
        assert_eq!(get_tls_tracker_token(), outer_tracker);
        assert_trace_ctx_eq(get_tls_trace_ctx(), &outer_trace_ctx);

        let mut next_future = std::pin::pin!(TrackedFuture::new_with_tracking(
            async {
                assert_eq!(get_tls_tracker_token(), INVALID_TRACKER_TOKEN);
                assert_trace_ctx_eq(get_tls_trace_ctx(), &TraceContext::default());
            },
            false,
        ));
        assert!(matches!(poll_once(next_future.as_mut()), Poll::Ready(())));

        clear_tls_tracker_token();
        clear_tls_trace_ctx();
        GLOBAL_TRACKERS.remove(outer_tracker);
        GLOBAL_TRACKERS.remove(inner_tracker);
    }

    #[test]
    fn test_record_kv_engine_cache_miss_updates_block_reads_and_request_tracker() {
        let tracker = new_test_tracker(1);
        set_tls_tracker_token(tracker);
        begin_kv_engine_block_read_collection();

        record_kv_engine_cache_miss();

        assert_eq!(finish_kv_engine_block_read_collection(), 1);
        assert_eq!(
            GLOBAL_TRACKERS
                .with_tracker(tracker, |tracker| tracker.metrics.kv_engine_cache_miss)
                .unwrap(),
            1
        );

        clear_tls_tracker_token();
        GLOBAL_TRACKERS.remove(tracker);
    }

    #[test]
    fn test_block_read_collection_ignores_reads_outside_scope() {
        record_kv_engine_block_read();

        begin_kv_engine_block_read_collection();
        record_kv_engine_block_read();
        record_kv_engine_block_read();
        assert_eq!(finish_kv_engine_block_read_collection(), 2);

        record_kv_engine_block_read();
        begin_kv_engine_block_read_collection();
        assert_eq!(finish_kv_engine_block_read_collection(), 0);
    }

    #[test]
    fn test_cache_miss_without_tracker_still_counts_backing_read() {
        clear_tls_tracker_token();
        begin_kv_engine_block_read_collection();

        record_kv_engine_cache_miss();

        assert_eq!(finish_kv_engine_block_read_collection(), 1);
    }
}
