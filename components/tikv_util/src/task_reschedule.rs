// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2026 PingCAP, Inc.

//! Cooperative rescheduling for fairness-enabled read paths.

use std::{
    cell::RefCell,
    convert::TryFrom,
    marker::PhantomData,
    rc::Rc,
    sync::atomic::{AtomicU64, Ordering},
    time::{Duration, Instant},
};

use crate::time::LazyInstant;

const DEFAULT_MAX_TIME_SLICE_MS: u64 = 3;

static MAX_TIME_SLICE_MS: AtomicU64 = AtomicU64::new(DEFAULT_MAX_TIME_SLICE_MS);

struct RescheduleContext {
    poll_started_at: Instant,
    max_time_slice: Duration,
}

impl RescheduleContext {
    fn new(poll_started_at: Instant) -> Self {
        Self {
            poll_started_at,
            max_time_slice: Duration::from_millis(MAX_TIME_SLICE_MS.load(Ordering::Relaxed)),
        }
    }
}

/// Updates the maximum wall-time slice captured by each new read-pool poll.
pub fn set_max_time_slice(max_time_slice: Duration) {
    let max_time_slice_ms = u64::try_from(max_time_slice.as_millis()).unwrap_or(u64::MAX);
    MAX_TIME_SLICE_MS.store(max_time_slice_ms, Ordering::Relaxed);
}

thread_local! {
    static RESCHEDULE_CONTEXT: RefCell<Option<RescheduleContext>> =
        const { RefCell::new(None) };
}

/// Installs cooperative-rescheduling state for one read-pool future poll.
///
/// The guard must cover only the synchronous invocation of [`Future::poll`].
/// Dropping it restores an outer context, if any, so the state cannot follow a
/// future across a `Pending` boundary or to another worker thread.
///
/// [`Future::poll`]: std::future::Future::poll
#[must_use = "the guard must stay alive for the duration of the future poll"]
pub struct PollRescheduleContextGuard {
    previous: Option<RescheduleContext>,
    // A poll context is thread local and must be dropped on the installing
    // thread.
    _not_send: PhantomData<Rc<()>>,
}

impl PollRescheduleContextGuard {
    /// Installs a cooperative-rescheduling context for the current poll.
    pub fn new(poll_started_at: Instant) -> Self {
        let previous = RESCHEDULE_CONTEXT.with(|slot| {
            slot.borrow_mut()
                .replace(RescheduleContext::new(poll_started_at))
        });
        Self {
            previous,
            _not_send: PhantomData,
        }
    }
}

impl Drop for PollRescheduleContextGuard {
    fn drop(&mut self) {
        RESCHEDULE_CONTEXT.with(|slot| {
            let mut slot = slot.borrow_mut();
            debug_assert!(
                slot.is_some(),
                "cooperative reschedule context must remain installed"
            );
            *slot = self.previous.take();
        });
    }
}

/// Returns whether the current read-pool poll supports cooperative
/// rescheduling.
#[inline]
pub fn is_reschedule_context_active() -> bool {
    RESCHEDULE_CONTEXT.with(|slot| slot.borrow().is_some())
}

/// Reschedules the current read-pool future when its poll exceeds the wall-time
/// slice.
///
/// This function is a no-op outside a poll with an active reschedule context.
/// Callers own the cadence at which they invoke this check.
///
/// Returns whether rescheduling was requested. Callers must not reuse `now`
/// after this function returns `true`, because the await may resume in a new
/// poll.
#[inline]
pub async fn reschedule_if_time_slice_exhausted(now: &mut LazyInstant) -> bool {
    if is_time_slice_exhausted_with_now(|| now.now()) {
        yatp::task::future::reschedule().await;
        true
    } else {
        false
    }
}

fn is_time_slice_exhausted_with_now(now: impl FnOnce() -> Instant) -> bool {
    RESCHEDULE_CONTEXT.with(|slot| {
        slot.borrow().as_ref().is_some_and(|context| {
            now().saturating_duration_since(context.poll_started_at) >= context.max_time_slice
        })
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_context_scope_restores_after_unwind_and_no_context_is_inert() {
        assert!(!is_reschedule_context_active());
        assert!(!is_time_slice_exhausted_with_now(|| panic!(
            "a missing context must not sample time"
        )));

        let outer = PollRescheduleContextGuard::new(Instant::now());
        assert!(is_reschedule_context_active());

        let result = std::panic::catch_unwind(|| {
            let _inner = PollRescheduleContextGuard::new(Instant::now());
            assert!(is_reschedule_context_active());
            panic!("exercise context guard unwind");
        });

        assert!(result.is_err());
        assert!(is_reschedule_context_active());
        drop(outer);
        assert!(!is_reschedule_context_active());
    }

    #[test]
    fn test_poll_start_is_fixed_across_checks() {
        let poll_started_at = Instant::now();
        let _guard = PollRescheduleContextGuard::new(poll_started_at);
        let max_time_slice = Duration::from_millis(DEFAULT_MAX_TIME_SLICE_MS);

        assert!(!is_time_slice_exhausted_with_now(|| {
            poll_started_at + max_time_slice - Duration::from_nanos(1)
        }));
        assert!(is_time_slice_exhausted_with_now(|| {
            poll_started_at + max_time_slice
        }));
        // A check never resets the poll start time. The first awaited
        // reschedule returns `Pending`, and the read-pool wrapper installs a
        // fresh context for the next outer poll.
        assert!(is_time_slice_exhausted_with_now(|| {
            poll_started_at + max_time_slice + Duration::from_millis(1)
        }));
    }
}
