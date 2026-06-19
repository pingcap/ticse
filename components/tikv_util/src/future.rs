// Copyright 2018 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    borrow::Cow,
    cell::UnsafeCell,
    pin::Pin,
    sync::{
        Arc,
        atomic::{AtomicU8, AtomicU64, Ordering},
    },
    time::{Duration, Instant},
};

use cpu_time::ThreadTime;
use futures::{
    channel::{mpsc, oneshot as futures_oneshot},
    future::{self, BoxFuture, Future, FutureExt, TryFutureExt},
    stream::{Stream, StreamExt},
    task::{self, ArcWake, Context, Poll},
};
use pin_project::pin_project;
use prometheus::{Histogram, HistogramVec};

use crate::{callback::must_call, timer::GLOBAL_TIMER_HANDLE};

/// Generates a paired future and callback so that when callback is being
/// called, its result is automatically passed as a future result.
pub fn paired_future_callback<T>() -> (Box<dyn FnOnce(T) + Send>, futures_oneshot::Receiver<T>)
where
    T: Send + 'static,
{
    let (tx, future) = futures_oneshot::channel::<T>();
    let callback = Box::new(move |result| {
        let r = tx.send(result);
        if r.is_err() {
            warn!("paired_future_callback: Failed to send result to the future rx, discarded.");
        }
    });
    (callback, future)
}

pub fn paired_must_called_future_callback<T>(
    arg_on_drop: impl FnOnce() -> T + Send + 'static,
) -> (Box<dyn FnOnce(T) + Send>, futures_oneshot::Receiver<T>)
where
    T: Send + 'static,
{
    let (tx, future) = futures_oneshot::channel::<T>();
    let callback = must_call(
        move |result| {
            let r = tx.send(result);
            if r.is_err() {
                warn!("paired_future_callback: Failed to send result to the future rx, discarded.");
            }
        },
        arg_on_drop,
    );
    (callback, future)
}

/// Create a stream proxy with buffer representing the remote stream. The
/// returned task will receive messages from the remote stream as much as
/// possible.
pub fn create_stream_with_buffer<T, S>(
    s: S,
    size: usize,
) -> (
    impl Stream<Item = T> + Send + 'static,
    impl Future<Output = ()> + Send + 'static,
)
where
    S: Stream<Item = T> + Send + 'static,
    T: Send + 'static,
{
    let (tx, rx) = mpsc::channel::<T>(size);
    let driver = s
        .then(future::ok::<T, mpsc::SendError>)
        .forward(tx)
        .map_err(|e| warn!("stream with buffer send error"; "error" => %e))
        .map(|_| ());
    (rx, driver)
}

/// Polls the provided future immediately. If the future is not ready,
/// it will register the waker. When the event is ready, the waker will
/// be notified, then the internal future is immediately polled in the
/// thread calling `wake()`.
pub fn poll_future_notify<F: Future<Output = ()> + Send + 'static>(f: F) {
    let f: BoxFuture<'static, ()> = Box::pin(f);
    let poller = Arc::new(PollAtWake {
        f: UnsafeCell::new(Some(f)),
        state: AtomicU8::new(IDLE),
    });
    PollAtWake::poll(&poller)
}

/// The future is not processed by any one.
const IDLE: u8 = 0;
/// The future is being polled by some thread.
const POLLING: u8 = 1;
/// The future is woken when being polled.
const NOTIFIED: u8 = 2;

/// A waker that will poll the future immediately when waking up.
struct PollAtWake {
    f: UnsafeCell<Option<BoxFuture<'static, ()>>>,
    state: AtomicU8,
}

impl PollAtWake {
    fn poll(arc_self: &Arc<PollAtWake>) {
        let mut state = arc_self.state.load(Ordering::Relaxed);
        loop {
            match state {
                IDLE => {
                    match arc_self.state.compare_exchange_weak(
                        IDLE,
                        POLLING,
                        Ordering::SeqCst,
                        Ordering::SeqCst,
                    ) {
                        Ok(_) => break,
                        Err(s) => state = s,
                    }
                }
                POLLING => {
                    match arc_self.state.compare_exchange_weak(
                        POLLING,
                        NOTIFIED,
                        Ordering::SeqCst,
                        Ordering::SeqCst,
                    ) {
                        // The polling thread should poll the future again.
                        Ok(_) => return,
                        Err(s) => state = s,
                    }
                }
                NOTIFIED => {
                    // It will be polled again, so we don't need to do anything here.
                    return;
                }
                _ => panic!("unexpected state {}", state),
            }
        }

        let f = unsafe { &mut *arc_self.f.get() };
        let fut = match f {
            Some(f) => f,
            None => {
                // It can't be `None` for the moment. But it's not a big mistake, just ignore.
                return;
            }
        };

        let waker = task::waker_ref(arc_self);
        let cx = &mut Context::from_waker(&waker);
        loop {
            match fut.as_mut().poll(cx) {
                // Likely pending
                Poll::Pending => (),
                Poll::Ready(()) => {
                    // We skip updating states here as all future wake should be ignored once
                    // a future is resolved.
                    f.take();
                    return;
                }
            }
            match arc_self
                .state
                .compare_exchange(POLLING, IDLE, Ordering::SeqCst, Ordering::SeqCst)
            {
                Ok(_) => return,
                Err(s) => {
                    if s == NOTIFIED {
                        // Only this thread can change the state from NOTIFIED, so it has to
                        // succeed.
                        match arc_self.state.compare_exchange(
                            NOTIFIED,
                            POLLING,
                            Ordering::SeqCst,
                            Ordering::SeqCst,
                        ) {
                            Ok(_) => continue,
                            Err(s) => panic!("unexpected state {}", s),
                        }
                    } else {
                        panic!("unexpcted state {}", s);
                    }
                }
            }
        }
    }
}

// `BoxFuture` is Send, so `PollAtWake` is Send and Sync.
unsafe impl Send for PollAtWake {}
unsafe impl Sync for PollAtWake {}

impl ArcWake for PollAtWake {
    #[inline]
    fn wake_by_ref(arc_self: &Arc<Self>) {
        PollAtWake::poll(arc_self)
    }
}

use task::{RawWaker, RawWakerVTable};
static DUMMY_V_TABLE: RawWakerVTable = RawWakerVTable::new(dummy_clone, no_op, no_op, no_op);
fn no_op(_: *const ()) {}
fn dummy_clone(_: *const ()) -> task::RawWaker {
    RawWaker::new(std::ptr::null(), &DUMMY_V_TABLE)
}

fn new_dummy_waker() -> task::Waker {
    unsafe { task::Waker::from_raw(dummy_clone(std::ptr::null())) }
}

/// Poll the future immediately. If the future is ready, returns the result.
/// Otherwise just ignore the future.
#[inline]
pub fn try_poll<T>(mut f: impl Future<Output = T>) -> Option<T> {
    let waker = new_dummy_waker();
    let mut cx = Context::from_waker(&waker);
    let pinned_fut = unsafe { std::pin::Pin::new_unchecked(&mut f) };
    match pinned_fut.poll(&mut cx) {
        Poll::Ready(output) => Some(output),
        Poll::Pending => None,
    }
}

struct WakeObserveState {
    base: Instant,
    // 0 means no wake has been recorded. Otherwise it stores
    // `base.elapsed().as_nanos() + 1`.
    wake_nanos: AtomicU64,
}

impl Default for WakeObserveState {
    fn default() -> Self {
        Self {
            base: Instant::now(),
            wake_nanos: AtomicU64::new(0),
        }
    }
}

impl WakeObserveState {
    fn elapsed_nanos_since_base(&self) -> u64 {
        self.base.elapsed().as_nanos().min(u64::MAX as u128 - 1) as u64
    }

    fn mark_first_wake(&self) {
        let wake_nanos = self.elapsed_nanos_since_base() + 1;
        let _ =
            self.wake_nanos
                .compare_exchange(0, wake_nanos, Ordering::Relaxed, Ordering::Relaxed);
    }

    fn take_wake_to_poll_delay(&self) -> Option<Duration> {
        let wake_nanos = self.wake_nanos.swap(0, Ordering::Relaxed);
        if wake_nanos == 0 {
            return None;
        }
        let wake_nanos = wake_nanos - 1;
        let now_nanos = self.elapsed_nanos_since_base();
        Some(Duration::from_nanos(now_nanos.saturating_sub(wake_nanos)))
    }
}

struct ObservedWaker {
    inner: task::Waker,
    state: Arc<WakeObserveState>,
}

impl ArcWake for ObservedWaker {
    fn wake_by_ref(arc_self: &Arc<Self>) {
        arc_self.state.mark_first_wake();
        arc_self.inner.wake_by_ref();
    }
}

/// Observed event emitted by [`PoolObserveFuture`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PoolObserveEvent {
    /// Time from wrapper creation, or the supplied spawn time, to the first
    /// poll.
    FirstPollDelay(Duration),
    /// Time from the first wake before this poll to this poll.
    WakeToPollDelay(Duration),
    /// Time spent inside one poll call.
    PollDuration {
        /// Wall-clock time spent inside the poll.
        duration: Duration,
        /// Thread CPU time spent inside the poll when CPU observation is
        /// enabled.
        cpu_time: Option<Duration>,
    },
}

lazy_static::lazy_static! {
    /// Time from pool task submission to the first poll.
    pub static ref POOL_FIRST_POLL_DELAY_HISTOGRAM_VEC: HistogramVec =
        prometheus::register_histogram_vec!(
            "tikv_pool_task_first_poll_delay_seconds",
            "Bucketed histogram of per-task time from pool task submission to the first poll.",
            &["pool", "keyspace", "task_source", "task_type"],
            prometheus::exponential_buckets(0.000001, 2.0, 26).unwrap()
        )
        .unwrap();
    /// Total time from wakes to following polls for one task.
    pub static ref POOL_WAKE_TO_POLL_DELAY_HISTOGRAM_VEC: HistogramVec =
        prometheus::register_histogram_vec!(
            "tikv_pool_task_wake_to_poll_delay_seconds",
            "Bucketed histogram of per-task total time from wakes to following polls.",
            &["pool", "keyspace", "task_source", "task_type"],
            prometheus::exponential_buckets(0.000001, 2.0, 26).unwrap()
        )
        .unwrap();
    /// Total time waiting to be polled for one task.
    pub static ref POOL_SCHEDULE_DELAY_HISTOGRAM_VEC: HistogramVec =
        prometheus::register_histogram_vec!(
            "tikv_pool_task_schedule_delay_seconds",
            "Bucketed histogram of per-task total time waiting to be polled, including submission-to-first-poll and wake-to-poll delays.",
            &["pool", "keyspace", "task_source", "task_type"],
            prometheus::exponential_buckets(0.000001, 2.0, 26).unwrap()
        )
        .unwrap();
    /// Total wall-clock time spent inside poll calls for one task.
    pub static ref POOL_POLL_DURATION_HISTOGRAM_VEC: HistogramVec =
        prometheus::register_histogram_vec!(
            "tikv_pool_task_poll_duration_seconds",
            "Bucketed histogram of per-task total wall-clock time spent inside pool task polls.",
            &["pool", "keyspace", "task_source", "task_type"],
            prometheus::exponential_buckets(0.000001, 2.0, 26).unwrap()
        )
        .unwrap();
    /// Wall-clock time spent inside one poll slice.
    pub static ref POOL_POLL_SLICE_DURATION_HISTOGRAM_VEC: HistogramVec =
        prometheus::register_histogram_vec!(
            "tikv_pool_poll_slice_duration_seconds",
            "Bucketed histogram of wall-clock time spent inside one pool task poll slice.",
            &["pool", "keyspace", "task_source", "task_type"],
            prometheus::exponential_buckets(0.000001, 2.0, 26).unwrap()
        )
        .unwrap();
    /// Total thread CPU time spent inside poll calls for one task.
    pub static ref POOL_POLL_CPU_TIME_HISTOGRAM_VEC: HistogramVec =
        prometheus::register_histogram_vec!(
            "tikv_pool_task_poll_cpu_time_seconds",
            "Bucketed histogram of per-task total thread CPU time spent inside pool task polls.",
            &["pool", "keyspace", "task_source", "task_type"],
            prometheus::exponential_buckets(0.000001, 2.0, 26).unwrap()
        )
        .unwrap();
}

/// Consumer for events emitted by [`PoolObserveFuture`].
///
/// This trait intentionally knows nothing about Prometheus. The caller can keep
/// keyspace/pool labels in the observer implementation and translate events to
/// metrics later.
pub trait PoolObserver {
    /// Handles one observed event.
    fn observe(&mut self, event: PoolObserveEvent);

    /// Finishes observing the task.
    fn finish(&mut self) {}
}

struct PoolObserverGuard<O: PoolObserver> {
    observer: O,
    observed: bool,
    finished: bool,
}

impl<O: PoolObserver> PoolObserverGuard<O> {
    fn new(observer: O) -> Self {
        Self {
            observer,
            observed: false,
            finished: false,
        }
    }

    fn observe(&mut self, event: PoolObserveEvent) {
        self.observed = true;
        self.observer.observe(event);
    }

    fn finish(&mut self) {
        if self.observed && !self.finished {
            self.finished = true;
            self.observer.finish();
        }
    }
}

impl<O: PoolObserver> Drop for PoolObserverGuard<O> {
    fn drop(&mut self) {
        self.finish();
    }
}

impl<F> PoolObserver for F
where
    F: FnMut(PoolObserveEvent),
{
    fn observe(&mut self, event: PoolObserveEvent) {
        self(event);
    }
}

/// Metadata attached to a pool-observed future.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PoolObserveMetadata {
    /// Name of the pool that executes the future.
    pub pool_name: Cow<'static, str>,
    /// Logical source of the task, such as `coprocessor` or `scheduler`.
    pub task_source: Cow<'static, str>,
    /// Concrete task type within the source, such as `scan` or `prewrite`.
    pub task_type: Cow<'static, str>,
    /// Keyspace id associated with the task, if known.
    pub keyspace_id: Option<u32>,
    /// Keyspace name associated with the task, if it has been resolved.
    pub keyspace_name: Option<Cow<'static, str>>,
}

impl PoolObserveMetadata {
    /// Creates pool observation metadata with an unresolved keyspace name.
    pub fn new(
        pool_name: impl Into<Cow<'static, str>>,
        task_source: impl Into<Cow<'static, str>>,
        task_type: impl Into<Cow<'static, str>>,
        keyspace_id: Option<u32>,
    ) -> Self {
        Self {
            pool_name: pool_name.into(),
            task_source: task_source.into(),
            task_type: task_type.into(),
            keyspace_id,
            keyspace_name: None,
        }
    }

    /// Creates pool observation metadata with both keyspace id and name.
    pub fn new_with_keyspace_name(
        pool_name: impl Into<Cow<'static, str>>,
        task_source: impl Into<Cow<'static, str>>,
        task_type: impl Into<Cow<'static, str>>,
        keyspace_id: Option<u32>,
        keyspace_name: impl Into<Cow<'static, str>>,
    ) -> Self {
        Self {
            pool_name: pool_name.into(),
            task_source: task_source.into(),
            task_type: task_type.into(),
            keyspace_id,
            keyspace_name: Some(keyspace_name.into()),
        }
    }

    /// Returns the preferred display label for keyspace metrics.
    pub fn keyspace_label(&self) -> Cow<'_, str> {
        if let Some(keyspace_name) = &self.keyspace_name {
            Cow::Borrowed(keyspace_name.as_ref())
        } else if let Some(keyspace_id) = self.keyspace_id {
            Cow::Owned(keyspace_id.to_string())
        } else {
            Cow::Borrowed("unknown")
        }
    }
}

impl Default for PoolObserveMetadata {
    fn default() -> Self {
        Self::new("unknown", "unknown", "unknown", None)
    }
}

#[derive(Clone)]
struct PoolMetrics {
    first_poll_delay: Histogram,
    wake_to_poll_delay: Histogram,
    schedule_delay: Histogram,
    poll_duration: Histogram,
    poll_slice_duration: Histogram,
    poll_cpu_time: Histogram,
}

impl PoolMetrics {
    fn new(metadata: &PoolObserveMetadata) -> Self {
        let keyspace = metadata.keyspace_label();
        let labels = [
            metadata.pool_name.as_ref(),
            keyspace.as_ref(),
            metadata.task_source.as_ref(),
            metadata.task_type.as_ref(),
        ];
        Self {
            first_poll_delay: POOL_FIRST_POLL_DELAY_HISTOGRAM_VEC.with_label_values(&labels),
            wake_to_poll_delay: POOL_WAKE_TO_POLL_DELAY_HISTOGRAM_VEC.with_label_values(&labels),
            schedule_delay: POOL_SCHEDULE_DELAY_HISTOGRAM_VEC.with_label_values(&labels),
            poll_duration: POOL_POLL_DURATION_HISTOGRAM_VEC.with_label_values(&labels),
            poll_slice_duration: POOL_POLL_SLICE_DURATION_HISTOGRAM_VEC.with_label_values(&labels),
            poll_cpu_time: POOL_POLL_CPU_TIME_HISTOGRAM_VEC.with_label_values(&labels),
        }
    }
}

/// Observer that records pool timing events into Prometheus histograms.
#[derive(Clone)]
pub struct PoolMetricsObserver {
    pub metadata: PoolObserveMetadata,
    metrics: PoolMetrics,
    first_poll_delay: Option<Duration>,
    wake_to_poll_delay: Duration,
    poll_duration: Duration,
    poll_cpu_time: Option<Duration>,
}

impl PoolMetricsObserver {
    pub fn new(metadata: PoolObserveMetadata) -> Self {
        let metrics = PoolMetrics::new(&metadata);
        Self {
            metadata,
            metrics,
            first_poll_delay: None,
            wake_to_poll_delay: Duration::ZERO,
            poll_duration: Duration::ZERO,
            poll_cpu_time: None,
        }
    }
}

impl PoolObserver for PoolMetricsObserver {
    fn observe(&mut self, event: PoolObserveEvent) {
        match event {
            PoolObserveEvent::FirstPollDelay(duration) => {
                self.first_poll_delay = Some(duration);
            }
            PoolObserveEvent::WakeToPollDelay(duration) => {
                self.wake_to_poll_delay += duration;
            }
            PoolObserveEvent::PollDuration { duration, cpu_time } => {
                self.metrics
                    .poll_slice_duration
                    .observe(duration.as_secs_f64());
                self.poll_duration += duration;
                if let Some(cpu_time) = cpu_time {
                    self.poll_cpu_time = Some(self.poll_cpu_time.unwrap_or_default() + cpu_time);
                }
            }
        }
    }

    fn finish(&mut self) {
        if let Some(first_poll_delay) = self.first_poll_delay {
            self.metrics
                .first_poll_delay
                .observe(first_poll_delay.as_secs_f64());
            self.metrics.schedule_delay.observe(
                first_poll_delay
                    .saturating_add(self.wake_to_poll_delay)
                    .as_secs_f64(),
            );
        }
        self.metrics
            .wake_to_poll_delay
            .observe(self.wake_to_poll_delay.as_secs_f64());
        self.metrics
            .poll_duration
            .observe(self.poll_duration.as_secs_f64());
        if let Some(poll_cpu_time) = self.poll_cpu_time {
            self.metrics
                .poll_cpu_time
                .observe(poll_cpu_time.as_secs_f64());
        }
    }
}

/// A future wrapper that observes pool scheduling and poll execution timings.
///
/// It records:
/// * time from spawn to first poll;
/// * time from wake to the next poll;
/// * wall-clock time spent in each poll, with optional thread CPU time.
#[pin_project]
pub struct PoolObserveFuture<F, O: PoolObserver> {
    #[pin]
    future: F,
    state: Arc<WakeObserveState>,
    observer: PoolObserverGuard<O>,
    spawn_at: Instant,
    first_poll: bool,
    observe_poll_cpu_time: bool,
    waker_cache: Option<Arc<ObservedWaker>>,
}

impl<F, O: PoolObserver> PoolObserveFuture<F, O> {
    /// Creates an observed future using `Instant::now()` as the spawn time.
    pub fn new(future: F, observer: O) -> Self {
        Self::new_with_spawn_at(future, observer, Instant::now())
    }

    /// Creates an observed future using an explicit spawn time.
    pub fn new_with_spawn_at(future: F, observer: O, spawn_at: Instant) -> Self {
        Self {
            future,
            state: Arc::default(),
            observer: PoolObserverGuard::new(observer),
            spawn_at,
            first_poll: true,
            observe_poll_cpu_time: false,
            waker_cache: None,
        }
    }

    /// Enables or disables per-poll thread CPU time observation.
    ///
    /// CPU observation calls into OS thread CPU accounting on every poll, so it
    /// is kept opt-in.
    pub fn with_poll_cpu_time_observed(mut self, observe: bool) -> Self {
        self.observe_poll_cpu_time = observe;
        self
    }
}

/// Wraps a future with a pool metrics observer carrying pool/task metadata.
pub fn observe_pool<F>(
    future: F,
    metadata: PoolObserveMetadata,
) -> PoolObserveFuture<F, PoolMetricsObserver> {
    PoolObserveFuture::new(future, PoolMetricsObserver::new(metadata))
}

impl<F, O> Future for PoolObserveFuture<F, O>
where
    F: Future,
    O: PoolObserver,
{
    type Output = F::Output;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.project();
        if *this.first_poll {
            *this.first_poll = false;
            this.observer
                .observe(PoolObserveEvent::FirstPollDelay(this.spawn_at.elapsed()));
        }

        if let Some(delay) = this.state.take_wake_to_poll_delay() {
            this.observer
                .observe(PoolObserveEvent::WakeToPollDelay(delay));
        }

        if this
            .waker_cache
            .as_ref()
            .map_or(true, |waker| !waker.inner.will_wake(cx.waker()))
        {
            *this.waker_cache = Some(Arc::new(ObservedWaker {
                inner: cx.waker().clone(),
                state: this.state.clone(),
            }));
        }
        let observed_waker = this.waker_cache.as_ref().unwrap();
        let waker = task::waker_ref(observed_waker);
        let cx = &mut Context::from_waker(&waker);
        let poll_begin = Instant::now();
        let cpu_timer = (*this.observe_poll_cpu_time).then(ThreadTime::now);
        let res = this.future.poll(cx);
        let cpu_time = cpu_timer.map(|timer| timer.elapsed());
        this.observer.observe(PoolObserveEvent::PollDuration {
            duration: poll_begin.elapsed(),
            cpu_time,
        });
        if res.is_ready() {
            this.observer.finish();
        }
        res
    }
}

/// Observer adapter used by [`observe_wake_to_poll`].
pub struct WakeToPollObserver<O> {
    on_wake_to_poll: O,
}

impl<O> PoolObserver for WakeToPollObserver<O>
where
    O: FnMut(Duration),
{
    fn observe(&mut self, event: PoolObserveEvent) {
        if let PoolObserveEvent::WakeToPollDelay(delay) = event {
            (self.on_wake_to_poll)(delay);
        }
    }
}

/// A compatibility alias for observing only wake-to-poll delay.
pub type WakeObserveFuture<F, O> = PoolObserveFuture<F, WakeToPollObserver<O>>;

/// Wraps a future and calls `on_wake_to_poll` before each poll that follows a
/// wake.
pub fn observe_wake_to_poll<F, O>(future: F, on_wake_to_poll: O) -> WakeObserveFuture<F, O>
where
    O: FnMut(Duration),
{
    PoolObserveFuture::new(future, WakeToPollObserver { on_wake_to_poll })
}

// Run a future with a timeout on the current thread. Returns Err if times out.
#[allow(clippy::result_unit_err)]
pub fn block_on_timeout<F>(fut: F, dur: std::time::Duration) -> Result<F::Output, ()>
where
    F: std::future::Future,
{
    use futures_util::compat::Future01CompatExt;

    let mut timeout = GLOBAL_TIMER_HANDLE
        .delay(std::time::Instant::now() + dur)
        .compat()
        .fuse();
    futures::pin_mut!(fut);
    let mut f = fut.fuse();
    futures::executor::block_on(async {
        futures::select! {
            _ = timeout => Err(()),
            item = f => Ok(item),
        }
    })
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::AtomicUsize;

    use futures::task::Poll;
    use parking_lot::Mutex;

    use super::*;

    struct TestPoolObserver {
        events: Arc<Mutex<Vec<PoolObserveEvent>>>,
        finishes: Arc<AtomicUsize>,
    }

    impl PoolObserver for TestPoolObserver {
        fn observe(&mut self, event: PoolObserveEvent) {
            self.events.lock().push(event);
        }

        fn finish(&mut self) {
            self.finishes.fetch_add(1, Ordering::SeqCst);
        }
    }

    #[test]
    fn test_in_place_wake() {
        let poll_times = Arc::new(AtomicUsize::new(0));
        let times = poll_times.clone();
        let f = futures::future::poll_fn(move |cx| {
            cx.waker().wake_by_ref();
            let last_time = times.fetch_add(1, Ordering::SeqCst);
            if last_time == 0 {
                Poll::Pending
            } else {
                Poll::Ready(())
            }
        });
        poll_future_notify(f);
        // The future will be woken twice, but only polled twice.
        // The sequence should be:
        // 1. future gets polled
        //   1.1 future gets woken
        //      1.1.1 future marks NOTIFIED
        //   1.2 future returns Poll::Pending
        // 2. future finishes polling, then re-poll
        //   2.1 future gets woken
        //     2.1.1 future marks NOTIFIED
        //   2.2 future returns Poll::Ready
        // 3. future gets ready, ignore NOTIFIED
        assert_eq!(poll_times.load(Ordering::SeqCst), 2);
    }

    #[test]
    fn test_try_poll() {
        let f = futures::future::ready(1);
        assert_eq!(try_poll(f), Some(1));
        let f = futures::future::pending::<()>();
        assert_eq!(try_poll(f), None);
    }

    #[test]
    fn test_observe_wake_to_poll() {
        let saved_waker = Arc::new(Mutex::new(None));
        let waker_for_future = saved_waker.clone();
        let mut polls = 0;
        let f = futures::future::poll_fn(move |cx| {
            polls += 1;
            if polls == 1 {
                *waker_for_future.lock() = Some(cx.waker().clone());
                Poll::Pending
            } else {
                Poll::Ready(())
            }
        });

        let observed_delays = Arc::new(Mutex::new(Vec::new()));
        let delays = observed_delays.clone();
        let mut f = Box::pin(observe_wake_to_poll(f, move |delay| {
            delays.lock().push(delay);
        }));
        let waker = new_dummy_waker();
        let mut cx = Context::from_waker(&waker);

        assert!(matches!(f.as_mut().poll(&mut cx), Poll::Pending));
        assert!(observed_delays.lock().is_empty());

        let waker = saved_waker.lock().take().unwrap();
        waker.wake_by_ref();

        assert!(matches!(f.as_mut().poll(&mut cx), Poll::Ready(())));
        assert_eq!(observed_delays.lock().len(), 1);
    }

    #[test]
    fn test_observe_first_wake_to_poll() {
        let saved_waker = Arc::new(Mutex::new(None));
        let waker_for_future = saved_waker.clone();
        let mut polls = 0;
        let f = futures::future::poll_fn(move |cx| {
            polls += 1;
            if polls == 1 {
                *waker_for_future.lock() = Some(cx.waker().clone());
                Poll::Pending
            } else {
                Poll::Ready(())
            }
        });

        let observed_delays = Arc::new(Mutex::new(Vec::new()));
        let delays = observed_delays.clone();
        let mut f = Box::pin(observe_wake_to_poll(f, move |delay| {
            delays.lock().push(delay);
        }));
        let waker = new_dummy_waker();
        let mut cx = Context::from_waker(&waker);

        assert!(matches!(f.as_mut().poll(&mut cx), Poll::Pending));
        let waker = saved_waker.lock().as_ref().unwrap().clone();
        waker.wake_by_ref();
        std::thread::sleep(Duration::from_millis(10));
        waker.wake_by_ref();

        assert!(matches!(f.as_mut().poll(&mut cx), Poll::Ready(())));
        let delays = observed_delays.lock();
        assert_eq!(delays.len(), 1);
        assert!(delays[0] >= Duration::from_millis(1));
    }

    #[test]
    fn test_pool_observe_future_reports_poll_events() {
        let saved_waker = Arc::new(Mutex::new(None));
        let waker_for_future = saved_waker.clone();
        let mut polls = 0;
        let f = futures::future::poll_fn(move |cx| {
            polls += 1;
            if polls == 1 {
                *waker_for_future.lock() = Some(cx.waker().clone());
                Poll::Pending
            } else {
                Poll::Ready(())
            }
        });

        let events = Arc::new(Mutex::new(Vec::new()));
        let events_for_observer = events.clone();
        let mut f = Box::pin(
            PoolObserveFuture::new(f, move |event| {
                events_for_observer.lock().push(event);
            })
            .with_poll_cpu_time_observed(true),
        );
        let waker = new_dummy_waker();
        let mut cx = Context::from_waker(&waker);

        assert!(matches!(f.as_mut().poll(&mut cx), Poll::Pending));
        let waker = saved_waker.lock().take().unwrap();
        waker.wake_by_ref();
        assert!(matches!(f.as_mut().poll(&mut cx), Poll::Ready(())));

        let events = events.lock();
        assert!(matches!(events[0], PoolObserveEvent::FirstPollDelay(_)));
        assert_eq!(
            events
                .iter()
                .filter(|event| matches!(event, PoolObserveEvent::WakeToPollDelay(_)))
                .count(),
            1
        );
        assert_eq!(
            events
                .iter()
                .filter(|event| matches!(event, PoolObserveEvent::PollDuration { .. }))
                .count(),
            2
        );
        assert_eq!(
            events
                .iter()
                .filter(|event| matches!(
                    event,
                    PoolObserveEvent::PollDuration {
                        cpu_time: Some(_),
                        ..
                    }
                ))
                .count(),
            2
        );
    }

    #[test]
    fn test_pool_observe_future_reuses_waker_cache() {
        let f = futures::future::poll_fn(|_| Poll::<()>::Pending);
        let mut f = Box::pin(PoolObserveFuture::new(f, |_| {}));
        let waker = new_dummy_waker();
        let mut cx = Context::from_waker(&waker);

        assert!(matches!(f.as_mut().poll(&mut cx), Poll::Pending));
        let cached_waker = f.as_ref().get_ref().waker_cache.as_ref().unwrap().clone();

        assert!(matches!(f.as_mut().poll(&mut cx), Poll::Pending));
        assert!(Arc::ptr_eq(
            &cached_waker,
            f.as_ref().get_ref().waker_cache.as_ref().unwrap()
        ));
    }

    #[test]
    fn test_pool_observe_future_finishes_on_drop() {
        let events = Arc::new(Mutex::new(Vec::new()));
        let finishes = Arc::new(AtomicUsize::new(0));
        {
            let observer = TestPoolObserver {
                events: events.clone(),
                finishes: finishes.clone(),
            };
            let mut f = Box::pin(PoolObserveFuture::new(
                futures::future::pending::<()>(),
                observer,
            ));
            let waker = new_dummy_waker();
            let mut cx = Context::from_waker(&waker);

            assert!(matches!(f.as_mut().poll(&mut cx), Poll::Pending));
            assert_eq!(finishes.load(Ordering::SeqCst), 0);
        }

        assert_eq!(finishes.load(Ordering::SeqCst), 1);
        let events = events.lock();
        assert!(
            events
                .iter()
                .any(|event| matches!(event, PoolObserveEvent::FirstPollDelay(_)))
        );
        assert!(
            events
                .iter()
                .any(|event| matches!(event, PoolObserveEvent::PollDuration { .. }))
        );
    }

    #[test]
    fn test_pool_observe_future_finishes_once_when_ready() {
        let events = Arc::new(Mutex::new(Vec::new()));
        let finishes = Arc::new(AtomicUsize::new(0));
        {
            let observer = TestPoolObserver {
                events,
                finishes: finishes.clone(),
            };
            let mut f = Box::pin(PoolObserveFuture::new(futures::future::ready(()), observer));
            let waker = new_dummy_waker();
            let mut cx = Context::from_waker(&waker);

            assert!(matches!(f.as_mut().poll(&mut cx), Poll::Ready(())));
            assert_eq!(finishes.load(Ordering::SeqCst), 1);
        }

        assert_eq!(finishes.load(Ordering::SeqCst), 1);
    }
}
