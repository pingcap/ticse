// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2026 PingCAP, Inc.

//! Cooperative rescheduling shared by fair-admitted read paths.

use std::{
    cell::RefCell,
    marker::PhantomData,
    rc::Rc,
    time::{Duration, Instant},
};

use crate::yatp_pool::{FairCpuBudgetAction, fair_cpu_checkpoint};

const MAX_TIME_SLICE: Duration = Duration::from_millis(3);
const CHECK_INTERVAL: u64 = 32;

struct RescheduleContext {
    poll_started_at: Instant,
    work_since_check: u64,
    yield_requested: bool,
}

impl RescheduleContext {
    fn new(poll_started_at: Instant) -> Self {
        Self {
            poll_started_at,
            work_since_check: 0,
            yield_requested: false,
        }
    }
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

/// Records one work unit and cooperatively yields when the current poll should
/// be rescheduled.
///
/// The regular check samples CPU and wall time once every 32 accumulated work
/// units. It is a no-op outside an active fair-admitted read-pool poll.
#[inline]
pub async fn check_reschedule_async() {
    check_reschedule_with_work_async(1).await;
}

/// Records `work` units and cooperatively yields when the current poll should
/// be rescheduled.
///
/// Work is accumulated in the poll-scoped context so callers at different
/// read-path layers share one sampling cadence.
#[inline]
pub async fn check_reschedule_with_work_async(work: u64) {
    reschedule_if_needed(false, work).await;
}

/// Immediately checks whether the current poll should cooperatively yield.
///
/// A forced check resets the regular 32-work sampling cadence. It is intended
/// for explicit upper-layer checkpoints after a potentially expensive
/// operation.
#[inline]
pub async fn check_reschedule_now_async() {
    reschedule_if_needed(true, 0).await;
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum RescheduleAction {
    YieldToScheduler,
    Reschedule,
}

async fn reschedule_if_needed(force_check: bool, work: u64) {
    match take_reschedule_action(force_check, work) {
        Some(RescheduleAction::YieldToScheduler) => {
            yatp::task::future::yield_to_scheduler().await;
        }
        Some(RescheduleAction::Reschedule) => {
            yatp::task::future::reschedule().await;
        }
        None => {}
    }
}

fn take_reschedule_action(force_check: bool, work: u64) -> Option<RescheduleAction> {
    take_reschedule_action_with_checkpoint_and_now(
        force_check,
        work,
        fair_cpu_checkpoint,
        Instant::now,
    )
}

fn take_reschedule_action_with_checkpoint_and_now(
    force_check: bool,
    work: u64,
    checkpoint: impl FnOnce() -> FairCpuBudgetAction,
    now: impl FnOnce() -> Instant,
) -> Option<RescheduleAction> {
    let should_check = RESCHEDULE_CONTEXT.with(|slot| {
        let mut slot = slot.borrow_mut();
        let context = slot.as_mut()?;
        if context.yield_requested {
            return None;
        }
        if force_check {
            context.work_since_check = 0;
            return Some(());
        }
        if work == 0 {
            return None;
        }
        context.work_since_check = context.work_since_check.saturating_add(work);
        if context.work_since_check < CHECK_INTERVAL {
            return None;
        }
        context.work_since_check %= CHECK_INTERVAL;
        Some(())
    });
    should_check?;

    // Fair CPU debt takes precedence over the wall-time slice. The permit owns
    // dry-run semantics, so callers must not inspect the token bucket directly.
    let fair_cpu_action = checkpoint();

    RESCHEDULE_CONTEXT.with(|slot| {
        let mut slot = slot.borrow_mut();
        let context = slot.as_mut()?;
        if context.yield_requested {
            return None;
        }

        let action = if matches!(fair_cpu_action, FairCpuBudgetAction::YieldToScheduler) {
            Some(RescheduleAction::YieldToScheduler)
        } else if now().saturating_duration_since(context.poll_started_at) >= MAX_TIME_SLICE {
            Some(RescheduleAction::Reschedule)
        } else {
            None
        };
        if action.is_some() {
            // Set this before awaiting. Resuming after the yield happens in a
            // new outer poll with a fresh context.
            context.yield_requested = true;
        }
        action
    })
}

#[cfg(test)]
mod tests {
    use std::cell::Cell;

    use super::*;

    fn elapsed_poll_start() -> Instant {
        Instant::now()
            .checked_sub(MAX_TIME_SLICE + Duration::from_millis(1))
            .unwrap()
    }

    #[test]
    fn test_poll_reschedule_context_lifecycle() {
        assert!(!is_reschedule_context_active());
        {
            let _guard = PollRescheduleContextGuard::new(Instant::now());
            assert!(is_reschedule_context_active());
            {
                let _nested = PollRescheduleContextGuard::new(Instant::now());
                assert!(is_reschedule_context_active());
            }
            assert!(is_reschedule_context_active());
        }
        assert!(!is_reschedule_context_active());
    }

    #[test]
    fn test_poll_reschedule_context_restores_outer_context_after_panic() {
        assert!(!is_reschedule_context_active());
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
    fn test_checks_are_inert_without_poll_context() {
        assert_eq!(
            take_reschedule_action_with_checkpoint_and_now(
                false,
                CHECK_INTERVAL,
                || panic!("a missing context must not read the fair CPU budget"),
                || panic!("a missing context must not read the wall clock"),
            ),
            None
        );
        assert_eq!(
            take_reschedule_action_with_checkpoint_and_now(
                true,
                0,
                || panic!("a missing context must not read the fair CPU budget"),
                || panic!("a missing context must not read the wall clock"),
            ),
            None
        );
    }

    #[test]
    fn test_regular_check_uses_interval_and_yields_once_per_poll() {
        let _guard = PollRescheduleContextGuard::new(elapsed_poll_start());

        for _ in 0..CHECK_INTERVAL - 1 {
            assert_eq!(
                take_reschedule_action_with_checkpoint_and_now(
                    false,
                    1,
                    || panic!("the fair CPU budget must be sampled only every 32 work units"),
                    || panic!("the wall clock must be sampled only every 32 work units"),
                ),
                None
            );
        }
        assert_eq!(
            take_reschedule_action_with_checkpoint_and_now(
                false,
                1,
                || FairCpuBudgetAction::Continue,
                Instant::now,
            ),
            Some(RescheduleAction::Reschedule)
        );
        assert_eq!(
            take_reschedule_action_with_checkpoint_and_now(
                true,
                0,
                || panic!("a poll that requested a yield must not check again"),
                || panic!("a poll that requested a yield must not check again"),
            ),
            None
        );
    }

    #[test]
    fn test_weighted_work_preserves_remainder() {
        let _guard = PollRescheduleContextGuard::new(Instant::now());
        let checkpoint_calls = Cell::new(0);
        let checkpoint = || {
            checkpoint_calls.set(checkpoint_calls.get() + 1);
            FairCpuBudgetAction::Continue
        };

        assert_eq!(
            take_reschedule_action_with_checkpoint_and_now(false, 0, checkpoint, Instant::now,),
            None
        );
        assert_eq!(
            take_reschedule_action_with_checkpoint_and_now(
                false,
                CHECK_INTERVAL - 1,
                checkpoint,
                Instant::now,
            ),
            None
        );
        assert_eq!(checkpoint_calls.get(), 0);

        // Crossing the interval by one unit leaves a remainder of one.
        assert_eq!(
            take_reschedule_action_with_checkpoint_and_now(false, 2, checkpoint, Instant::now,),
            None
        );
        assert_eq!(checkpoint_calls.get(), 1);
        assert_eq!(
            take_reschedule_action_with_checkpoint_and_now(
                false,
                CHECK_INTERVAL - 2,
                checkpoint,
                Instant::now,
            ),
            None
        );
        assert_eq!(checkpoint_calls.get(), 1);
        assert_eq!(
            take_reschedule_action_with_checkpoint_and_now(false, 1, checkpoint, Instant::now,),
            None
        );
        assert_eq!(checkpoint_calls.get(), 2);
    }

    #[test]
    fn test_forced_check_resets_regular_cadence() {
        let _guard = PollRescheduleContextGuard::new(Instant::now());
        let checkpoint_calls = Cell::new(0);
        let checkpoint = || {
            checkpoint_calls.set(checkpoint_calls.get() + 1);
            FairCpuBudgetAction::Continue
        };

        assert_eq!(
            take_reschedule_action_with_checkpoint_and_now(
                false,
                CHECK_INTERVAL - 1,
                checkpoint,
                Instant::now,
            ),
            None
        );
        assert_eq!(
            take_reschedule_action_with_checkpoint_and_now(true, 0, checkpoint, Instant::now,),
            None
        );
        assert_eq!(checkpoint_calls.get(), 1);

        assert_eq!(
            take_reschedule_action_with_checkpoint_and_now(
                false,
                CHECK_INTERVAL - 1,
                checkpoint,
                Instant::now,
            ),
            None
        );
        assert_eq!(checkpoint_calls.get(), 1);
        assert_eq!(
            take_reschedule_action_with_checkpoint_and_now(false, 1, checkpoint, Instant::now,),
            None
        );
        assert_eq!(checkpoint_calls.get(), 2);
    }

    #[test]
    fn test_fair_cpu_debt_takes_precedence_over_wall_time() {
        let _guard = PollRescheduleContextGuard::new(Instant::now());

        assert_eq!(
            take_reschedule_action_with_checkpoint_and_now(
                true,
                0,
                || FairCpuBudgetAction::YieldToScheduler,
                || panic!("fair CPU debt must be handled before the wall clock"),
            ),
            Some(RescheduleAction::YieldToScheduler)
        );
    }

    #[test]
    fn test_continue_does_not_yield_before_wall_slice() {
        let poll_started_at = Instant::now();
        let _guard = PollRescheduleContextGuard::new(poll_started_at);

        assert_eq!(
            take_reschedule_action_with_checkpoint_and_now(
                true,
                0,
                || FairCpuBudgetAction::Continue,
                || poll_started_at + MAX_TIME_SLICE - Duration::from_nanos(1),
            ),
            None
        );
    }

    #[test]
    fn test_checkpoint_does_not_reset_poll_start() {
        let poll_started_at = Instant::now();
        let _guard = PollRescheduleContextGuard::new(poll_started_at);

        assert_eq!(
            take_reschedule_action_with_checkpoint_and_now(
                true,
                0,
                || FairCpuBudgetAction::Continue,
                || poll_started_at + Duration::from_millis(1),
            ),
            None
        );
        assert_eq!(
            take_reschedule_action_with_checkpoint_and_now(
                true,
                0,
                || FairCpuBudgetAction::Continue,
                || poll_started_at + MAX_TIME_SLICE,
            ),
            Some(RescheduleAction::Reschedule)
        );
    }

    #[test]
    fn test_new_poll_resets_yield_state() {
        {
            let _guard = PollRescheduleContextGuard::new(elapsed_poll_start());
            assert_eq!(
                take_reschedule_action_with_checkpoint_and_now(
                    true,
                    0,
                    || FairCpuBudgetAction::Continue,
                    Instant::now,
                ),
                Some(RescheduleAction::Reschedule)
            );
            assert_eq!(
                take_reschedule_action_with_checkpoint_and_now(
                    true,
                    0,
                    || panic!("one poll must request at most one yield"),
                    || panic!("one poll must request at most one yield"),
                ),
                None
            );
        }

        let _guard = PollRescheduleContextGuard::new(elapsed_poll_start());
        assert_eq!(
            take_reschedule_action_with_checkpoint_and_now(
                true,
                0,
                || FairCpuBudgetAction::Continue,
                Instant::now,
            ),
            Some(RescheduleAction::Reschedule)
        );
    }
}
