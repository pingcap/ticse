// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2026 PingCAP, Inc.

//! Runtime context for the task currently dispatched by a YATP worker.
//!
//! The context is installed immediately before `Runner::handle` and remains
//! available through thread-local storage until that dispatch finishes. A task
//! can therefore have multiple contexts during its lifetime, one for each
//! dispatch.

use std::{
    cell::{Cell, RefCell},
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::{Duration, Instant},
};

use yatp::{queue::TaskCell as _, task::future::TaskCell};

use super::KeyspaceGroupKey;

thread_local! {
    static YATP_DISPATCH_CONTEXT: RefCell<Option<YatpDispatchTlsState>> = const { RefCell::new(None) };
}

/// Intermediate and installed states of the dispatch context.
///
/// The optional prepare state lets code attach supplementary information, such
/// as fair-queue observations, before the complete context is initialized in
/// `Runner::handle`. A context can still be installed without this state; when
/// present, it makes the resulting dispatch information more complete.
enum YatpDispatchTlsState {
    /// Optional supplementary information captured before context
    /// initialization.
    Prepare(YatpDispatchPrepareContext),
    /// Complete context available while the worker handles the task.
    Context(YatpDispatchContext),
}

/// Optional dispatch information available before `Runner::handle` starts.
#[derive(Default)]
pub(super) struct YatpDispatchPrepareContext {
    /// Number of task slices dispatched ahead of this task while it waited in
    /// the fair queue.
    pub fair_queue_waited_task_slices: Option<u64>,
    /// Keyspace fair-queue group the task was popped from.
    pub fair_queue_group: Option<KeyspaceGroupKey>,
}

/// Where to record how long a task keeps its threads.
struct Holds {
    longest_ns: Arc<AtomicU64>,
    /// Since when the task has kept this thread for what is recorded here.
    since: Instant,
}

impl Holds {
    fn record(&self, now: Instant) {
        let held = now.saturating_duration_since(self.since).as_nanos() as u64;
        self.longest_ns.fetch_max(held, Ordering::Relaxed);
    }
}

/// Information associated with the current task dispatch on a YATP worker.
pub struct YatpDispatchContext {
    /// When the task was scheduled into the YATP queue for this dispatch.
    ///
    /// This has the same semantics as `Extras::schedule_time`: it records the
    /// enqueue time, not when the task is popped from the queue.
    schedule_time: Option<Instant>,
    /// When the YATP worker started handling the task after it was popped from
    /// the queue.
    ///
    /// This is captured at the beginning of `Runner::handle`, immediately
    /// before the task is dispatched to the wrapped runner.
    dispatch_start_time: Instant,
    /// How long the task may keep the thread, if other kinds of work need it
    /// too.
    max_slice: Option<Duration>,
    /// See [`YatpDispatchContext::record_holds`].
    holds: RefCell<Option<Holds>>,
    /// See [`YatpDispatchContext::charge`].
    charged: Cell<Duration>,
    /// Number of task slices dispatched ahead of this task while it waited in
    /// the fair queue.
    fair_queue_waited_task_slices: Option<u64>,
    /// Keyspace fair-queue group the task was popped from.
    fair_queue_group: Option<KeyspaceGroupKey>,
}

impl YatpDispatchContext {
    /// Stores optional information collected before the worker installs the
    /// complete dispatch context.
    pub(super) fn prepare(ctx: YatpDispatchPrepareContext) {
        YATP_DISPATCH_CONTEXT.with(|current| {
            let previous = current
                .borrow_mut()
                .replace(YatpDispatchTlsState::Prepare(ctx));
            if let Some(YatpDispatchTlsState::Context(_)) = previous {
                debug_assert!(false, "YATP task dispatch must not be nested");
            }
        });
    }

    /// Installs the context for one task dispatch on the current worker.
    ///
    /// This reads the current scheduling time from the task's YATP extras and
    /// merges any supplementary information previously stored by `prepare`.
    pub(super) fn install(task_cell: &mut TaskCell) -> YatpDispatchContextGuard {
        let prepared = YATP_DISPATCH_CONTEXT.with(|current| match current.borrow_mut().take() {
            Some(YatpDispatchTlsState::Prepare(prepared)) => prepared,
            Some(YatpDispatchTlsState::Context(_)) => {
                debug_assert!(false, "YATP task dispatch must not be nested");
                Default::default()
            }
            None => Default::default(),
        });
        let schedule_time = task_cell.mut_extras().schedule_time();
        Self::install_at(schedule_time, Instant::now(), None, prepared)
    }

    /// Installs the context for one poll of a task, wherever it runs.
    pub(super) fn install_at(
        schedule_time: Option<Instant>,
        dispatch_start_time: Instant,
        max_slice: Option<Duration>,
        prepared: YatpDispatchPrepareContext,
    ) -> YatpDispatchContextGuard {
        YATP_DISPATCH_CONTEXT.set(Some(YatpDispatchTlsState::Context(YatpDispatchContext {
            schedule_time,
            dispatch_start_time,
            max_slice,
            holds: RefCell::default(),
            charged: Cell::default(),
            fair_queue_waited_task_slices: prepared.fair_queue_waited_task_slices,
            fair_queue_group: prepared.fair_queue_group,
        })));
        YatpDispatchContextGuard
    }

    /// Runs `f` with the task dispatch context installed on the current thread.
    ///
    /// The argument is `None` before installation, after the dispatch guard is
    /// dropped, and while only a prepare context is installed.
    pub fn with_tls<R>(f: impl FnOnce(Option<&YatpDispatchContext>) -> R) -> R {
        YATP_DISPATCH_CONTEXT.with(|current| {
            let current = current.borrow();
            let ctx = match current.as_ref() {
                Some(YatpDispatchTlsState::Context(ctx)) => Some(ctx),
                Some(YatpDispatchTlsState::Prepare(_)) | None => None,
            };
            f(ctx)
        })
    }

    /// Returns when the task was scheduled into the YATP queue for this
    /// dispatch, or `None` if the queue did not record the enqueue time.
    ///
    /// This does not represent when the task is popped from the queue.
    #[inline]
    pub fn schedule_time(&self) -> Option<Instant> {
        self.schedule_time
    }

    /// Returns the identifier for this task dispatch.
    ///
    /// The dispatch start time currently serves as the identifier. Callers
    /// should use this method instead of depending on that representation so
    /// the identifier can change independently in the future.
    #[inline]
    pub fn dispatch_id(&self) -> Instant {
        self.dispatch_start_time
    }

    /// Returns when the YATP worker started handling the task after it was
    /// popped from the queue.
    #[inline]
    pub fn dispatch_start_time(&self) -> Instant {
        self.dispatch_start_time
    }

    /// Returns when the task on this thread started and how long it may keep
    /// the thread, or `None` if only its pool's settings limit that.
    #[inline]
    pub fn current_slice() -> Option<(Instant, Duration)> {
        Self::with_tls(|ctx| ctx.and_then(|ctx| Some((ctx.dispatch_start_time, ctx.max_slice?))))
    }

    /// From now on, records in `longest_ns` the longest time that the task on
    /// this thread keeps a thread without a break, also in its later
    /// dispatches. This ends the recording that was started before, so a task
    /// can find out which of its steps are long.
    ///
    /// Returns how long the task may keep a thread, or `None`, and records
    /// nothing, if only its pool's settings limit that.
    pub fn record_holds(longest_ns: &Arc<AtomicU64>) -> Option<Duration> {
        Self::with_tls(|ctx| {
            let ctx = ctx?;
            let max_slice = ctx.max_slice?;
            let now = Instant::now();
            let previous = ctx.holds.borrow_mut().replace(Holds {
                longest_ns: longest_ns.clone(),
                since: now,
            });
            if let Some(previous) = previous {
                previous.record(now);
            }
            Some(max_slice)
        })
    }

    /// Continues what `pause_recording` returned at the end of the task's last
    /// dispatch.
    pub(super) fn resume_recording(longest_ns: Option<Arc<AtomicU64>>) {
        let Some(longest_ns) = longest_ns else { return };
        Self::with_tls(|ctx| {
            if let Some(ctx) = ctx {
                let since = ctx.dispatch_start_time;
                *ctx.holds.borrow_mut() = Some(Holds { longest_ns, since });
            }
        })
    }

    /// Records the end of a dispatch.
    pub(super) fn pause_recording() -> Option<Arc<AtomicU64>> {
        let holds = Self::with_tls(|ctx| ctx?.holds.take())?;
        holds.record(Instant::now());
        Some(holds.longest_ns)
    }

    /// Counts `cpu_time`, which another thread spent for the task on this
    /// thread, as the CPU time of this dispatch.
    pub fn charge(cpu_time: Duration) {
        Self::with_tls(|ctx| {
            if let Some(ctx) = ctx {
                ctx.charged.set(ctx.charged.get() + cpu_time);
            }
        })
    }

    /// Returns the CPU time that other threads spent for this dispatch.
    pub fn charged() -> Duration {
        Self::with_tls(|ctx| ctx.map_or(Duration::ZERO, |ctx| ctx.charged.get()))
    }

    /// Returns the time from entering the YATP queue until the worker starts
    /// handling this dispatch.
    ///
    /// Returns `None` when this dispatch has no scheduling timestamp.
    #[inline]
    pub fn ready_to_dispatch_duration(&self) -> Option<Duration> {
        self.schedule_time.map(|schedule_time| {
            self.dispatch_start_time
                .saturating_duration_since(schedule_time)
        })
    }

    /// Returns the number of task slices dispatched ahead of this task while
    /// it waited in the fair queue.
    ///
    /// `Some(0)` means the task was dispatched directly from the fair queue
    /// without waiting for another slice. `None` means fair-queue information
    /// is unavailable for this dispatch.
    #[inline]
    pub fn fair_queue_waited_task_slices(&self) -> Option<u64> {
        self.fair_queue_waited_task_slices
    }

    /// Returns the keyspace fair-queue group the task was popped from, or
    /// `None` if the task was not dispatched by a keyspace fair queue.
    #[inline]
    pub fn fair_queue_group(&self) -> Option<KeyspaceGroupKey> {
        self.fair_queue_group
    }
}

/// Uninstalls the current task dispatch context when the dispatch finishes.
///
/// Keeping this guard alive for the whole `Runner::handle` call ensures the
/// context is also removed on early returns or unwinding.
#[must_use]
pub(super) struct YatpDispatchContextGuard;

impl Drop for YatpDispatchContextGuard {
    fn drop(&mut self) {
        YATP_DISPATCH_CONTEXT.with(|current| {
            let installed = current.borrow_mut().take();
            debug_assert!(installed.is_some());
        });
    }
}

#[cfg(test)]
mod tests {
    use yatp::{queue::Extras, task::future::TaskCell};

    use super::*;

    fn new_test_task_cell(task_id: u64) -> TaskCell {
        TaskCell::new(
            std::future::pending::<()>(),
            Extras::new_multilevel(task_id, None),
        )
    }

    #[test]
    fn test_yatp_dispatch_context_lifecycle_and_prepare_merge() {
        YatpDispatchContext::with_tls(|ctx| assert!(ctx.is_none()));

        YatpDispatchContext::prepare(YatpDispatchPrepareContext {
            fair_queue_waited_task_slices: Some(0),
            fair_queue_group: Some(KeyspaceGroupKey::Lane(3)),
        });
        // The prepare state is supplementary and must not be exposed as a
        // complete dispatch context.
        YatpDispatchContext::with_tls(|ctx| assert!(ctx.is_none()));

        let mut task_cell = new_test_task_cell(1);
        let before_install = Instant::now();
        let guard = YatpDispatchContext::install(&mut task_cell);
        let after_install = Instant::now();
        YatpDispatchContext::with_tls(|ctx| {
            let ctx = ctx.unwrap();
            assert!(ctx.schedule_time().is_none());
            assert!(ctx.ready_to_dispatch_duration().is_none());
            assert!(ctx.dispatch_start_time() >= before_install);
            assert!(ctx.dispatch_start_time() <= after_install);
            assert_eq!(ctx.fair_queue_waited_task_slices(), Some(0));
            assert_eq!(ctx.fair_queue_group(), Some(KeyspaceGroupKey::Lane(3)));
        });
        drop(guard);
        YatpDispatchContext::with_tls(|ctx| assert!(ctx.is_none()));

        let mut task_cell = new_test_task_cell(2);
        let guard = YatpDispatchContext::install(&mut task_cell);
        YatpDispatchContext::with_tls(|ctx| {
            let ctx = ctx.unwrap();
            assert_eq!(ctx.fair_queue_waited_task_slices(), None);
            assert_eq!(ctx.fair_queue_group(), None);
        });
        drop(guard);
        YatpDispatchContext::with_tls(|ctx| assert!(ctx.is_none()));
    }
}
