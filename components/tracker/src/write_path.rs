// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Opt-in write diagnostics. Histograms describe individual stage visits (or
//! future polls), not an additive breakdown of request percentiles. Metric
//! handles outlive the RPC tracker, including for pipelined writes.

use std::{
    array,
    future::Future,
    pin::Pin,
    sync::{
        Arc, OnceLock,
        atomic::{AtomicBool, Ordering},
    },
    task::{Context, Poll, Waker},
    time::{Duration, Instant},
};

use cpu_time::ThreadTime;
use futures_util::task::{ArcWake, waker_ref};
use lazy_static::lazy_static;
use parking_lot::Mutex;
use pin_project::{pin_project, pinned_drop};
use prometheus::{Histogram, HistogramVec, IntCounter, IntCounterVec, exponential_buckets};

use crate::{GLOBAL_TRACKERS, RequestType, TrackerToken};

/// A fixed allowlist bounds diagnostic series even under tenant churn.
pub const MAX_KEYSPACES: usize = 16;

static ENABLED: AtomicBool = AtomicBool::new(false);

/// Whether any storage instance enabled diagnostics at startup. Used only to
/// bypass extra request lookups on the default-off path, never for attribution.
pub fn enabled() -> bool {
    ENABLED.load(Ordering::Relaxed)
}

macro_rules! stages {
    ($($name:ident => $label:literal),+ $(,)?) => {
        /// Independently measured stage visits. CPU and wall measurements overlap.
        #[derive(Clone, Copy, Debug)]
        pub enum Stage { $($name),+ }
        impl Stage {
            fn label(self) -> &'static str {
                match self { $(Self::$name => $label),+ }
            }
        }
        const STAGES: &[Stage] = &[$(Stage::$name),+];
    };
}

stages! {
    Rpc => "rpc",
    ResponseQueue => "response_queue",
    AdmissionWait => "admission_wait",
    AdmissionPrepare => "admission_prepare",
    AdmissionQueue => "admission_enqueue_to_grant",
    AdmissionDispatch => "admission_grant_to_dispatch",
    AdmissionSchedule => "admission_dispatch",
    AdmissionRejectWait => "admission_reject_wait",
    SchedulerFirstPoll => "scheduler_first_poll",
    SchedulerWake => "scheduler_wake",
    SchedulerPollWall => "scheduler_poll_wall",
    SchedulerPollCpu => "scheduler_poll_cpu",
    Latch => "latch",
    Snapshot => "snapshot",
    Prepare => "prepare",
    EncodeWall => "encode_wall",
    EncodeCpu => "encode_cpu",
    RaftChannel => "raft_channel",
    RaftDispatch => "raft_dispatch",
    RaftQueue => "raft_queue",
    ProposeWall => "propose_wall",
    ProposeCpu => "propose_cpu",
    RaftToIo => "raft_to_io",
    IoQueue => "io_queue",
    IoBatch => "io_batch",
    Persist => "persist",
    ApplyQueue => "apply_queue",
    ApplyFinish => "apply_finish",
}

/// Payload boundary for one bounded diagnostic size series.
#[derive(Clone, Copy)]
pub enum SizeUnit {
    RpcBytes,
    Keys,
    RaftBytes,
}

impl SizeUnit {
    fn label(self) -> &'static str {
        match self {
            Self::RpcBytes => "rpc_bytes",
            Self::Keys => "keys",
            Self::RaftBytes => "raft_bytes",
        }
    }
}

/// Lifecycle counters are coverage signals, not success/error counters.
#[derive(Clone, Copy)]
pub enum Event {
    RpcStarted,
    RpcResponse,
    WriteStarted,
    WriteApplied,
    AdmissionGranted,
    AdmissionRejected,
}

impl Event {
    fn label(self) -> &'static str {
        match self {
            Self::RpcStarted => "rpc_started",
            Self::RpcResponse => "rpc_response",
            Self::WriteStarted => "write_started",
            Self::WriteApplied => "write_applied",
            Self::AdmissionGranted => "admission_granted",
            Self::AdmissionRejected => "admission_rejected",
        }
    }
}

lazy_static! {
    static ref DURATIONS: HistogramVec = prometheus::register_histogram_vec!(
        "tikv_write_path_duration_seconds",
        "Write stage visits or scheduler polls; overlapping stages are not additive",
        &["keyspace_id", "type", "stage"],
        // Keep resolution around the 8-10ms interference seen in small writes.
        vec![0.00005, 0.0001, 0.00025, 0.0005, 0.001, 0.002, 0.004,
             0.006, 0.008, 0.01, 0.015, 0.02, 0.03, 0.05, 0.1, 0.25,
             0.5, 1.0, 2.0, 5.0, 10.0, 30.0]
    ).unwrap();
    static ref SIZES: HistogramVec = prometheus::register_histogram_vec!(
        "tikv_write_path_size",
        "Write request or encoded raft command size, by unit",
        &["keyspace_id", "type", "unit"],
        exponential_buckets(1.0, 4.0, 15).unwrap()
    ).unwrap();
    static ref EVENTS: IntCounterVec = prometheus::register_int_counter_vec!(
        "tikv_write_path_events_total",
        "Write diagnostic coverage and lifecycle events",
        &["keyspace_id", "type", "event"]
    ).unwrap();
}

/// Cached metric handles for one allowed keyspace and RPC type. Histograms are
/// created on first observation, so an unvisited stage has no series.
#[derive(Debug)]
pub struct WritePathMetrics {
    keyspace: String,
    kind: &'static str,
    durations: [OnceLock<Histogram>; STAGES.len()],
    sizes: [OnceLock<Histogram>; 3],
    events: [OnceLock<IntCounter>; 6],
}

impl WritePathMetrics {
    fn new(keyspace: u32, kind: &'static str) -> Self {
        Self {
            keyspace: keyspace.to_string(),
            kind,
            durations: array::from_fn(|_| OnceLock::new()),
            sizes: array::from_fn(|_| OnceLock::new()),
            events: array::from_fn(|_| OnceLock::new()),
        }
    }

    /// Records one stage visit. A measured zero is distinct from an absent
    /// stage.
    pub fn observe(&self, stage: Stage, duration: Duration) {
        self.durations[stage as usize]
            .get_or_init(|| {
                DURATIONS.with_label_values(&[&self.keyspace, self.kind, stage.label()])
            })
            .observe(duration.as_secs_f64());
    }

    /// Records the payload size at RPC ingress or the encoded command size.
    pub fn observe_size(&self, unit: SizeUnit, size: usize) {
        self.sizes[unit as usize]
            .get_or_init(|| SIZES.with_label_values(&[&self.keyspace, self.kind, unit.label()]))
            .observe(size as f64);
    }

    /// Records a lifecycle event for coverage checks.
    pub fn event(&self, event: Event) {
        self.events[event as usize]
            .get_or_init(|| EVENTS.with_label_values(&[&self.keyspace, self.kind, event.label()]))
            .inc();
    }

    /// Starts a wall span that can safely cross awaits and scheduler threads.
    pub fn timer(metrics: Option<&Arc<Self>>, wall: Stage) -> Option<StageTimer> {
        metrics.map(|metrics| StageTimer {
            metrics: metrics.clone(),
            wall,
            start: Instant::now(),
        })
    }

    /// Starts a synchronous wall and thread CPU span. The returned timer is
    /// deliberately not Send: it must never cross an await or thread boundary.
    pub fn cpu_timer(
        metrics: Option<&Arc<Self>>,
        wall: Stage,
        cpu: Stage,
    ) -> Option<CpuStageTimer> {
        metrics.map(|metrics| CpuStageTimer {
            metrics: metrics.clone(),
            wall,
            wall_start: Instant::now(),
            cpu,
            cpu_start: ThreadTime::now(),
        })
    }
}

/// A wall timer whose drop records the stage, including early error exits.
pub struct StageTimer {
    metrics: Arc<WritePathMetrics>,
    wall: Stage,
    start: Instant,
}

impl Drop for StageTimer {
    fn drop(&mut self) {
        self.metrics.observe(self.wall, self.start.elapsed());
    }
}

/// A synchronous CPU timer; its wall span is recorded on drop as well.
pub struct CpuStageTimer {
    metrics: Arc<WritePathMetrics>,
    wall: Stage,
    wall_start: Instant,
    cpu: Stage,
    cpu_start: ThreadTime,
}

impl Drop for CpuStageTimer {
    fn drop(&mut self) {
        let cpu = self.cpu_start.elapsed();
        let wall = self.wall_start.elapsed();
        self.metrics.observe(self.cpu, cpu);
        self.metrics.observe(self.wall, wall);
    }
}

/// Per-storage, immutable diagnostic allowlist. Empty means no per-request
/// allocation or CPU-clock reads. Unknown tenants never create metric labels.
#[derive(Default)]
pub struct WritePathRegistry {
    keyspaces: Vec<(u32, [Arc<WritePathMetrics>; 3])>,
}

impl WritePathRegistry {
    /// Builds the startup allowlist; the storage config validates its size.
    pub fn new(keyspaces: &[u32]) -> Self {
        assert!(keyspaces.len() <= MAX_KEYSPACES);
        if !keyspaces.is_empty() {
            ENABLED.store(true, Ordering::Relaxed);
        }
        let mut ids = keyspaces.to_vec();
        ids.sort_unstable();
        ids.dedup();
        Self {
            keyspaces: ids
                .into_iter()
                .map(|id| {
                    (
                        id,
                        ["pessimistic_lock", "prewrite", "commit"]
                            .map(|kind| Arc::new(WritePathMetrics::new(id, kind))),
                    )
                })
                .collect(),
        }
    }

    /// Whether the default-off path can bypass all diagnostic request work.
    pub fn is_empty(&self) -> bool {
        self.keyspaces.is_empty()
    }

    /// Selects only the three foreground write RPCs supported by this observer.
    pub fn get(&self, keyspace: u32, kind: RequestType) -> Option<Arc<WritePathMetrics>> {
        let index = match kind {
            RequestType::KvPessimisticLock => 0,
            RequestType::KvPrewrite => 1,
            RequestType::KvCommit => 2,
            _ => return None,
        };
        let pos = self
            .keyspaces
            .binary_search_by_key(&keyspace, |(id, _)| *id)
            .ok()?;
        Some(self.keyspaces[pos].1[index].clone())
    }
}

/// Copies the diagnostic handle before the request's RPC tracker can disappear.
pub fn from_tracker(token: TrackerToken) -> Option<Arc<WritePathMetrics>> {
    if !enabled() {
        return None;
    }
    GLOBAL_TRACKERS
        .with_tracker(token, |t| t.write_path.clone())
        .flatten()
}

/// Events in a single physical write attempt. Repeated notifications, split
/// apply batches, and cloned IO trackers must not duplicate stage samples.
#[derive(Clone, Copy, Debug)]
pub enum WriteEvent {
    Enqueued,
    Dequeued,
    HandleStarted,
    IoEnqueued,
    IoDequeued,
    PersistStarted,
    Persisted,
    ApplyEnqueued,
    ApplyStarted,
    Applied,
}

/// Shared across a write callback and its IO copies, independently of the RPC
/// lifetime. No wire format or replication metadata is changed.
#[derive(Debug)]
pub struct WriteAttempt {
    pub metrics: Arc<WritePathMetrics>,
    times: Mutex<[Option<Instant>; 10]>,
}

impl WriteAttempt {
    /// Starts one physical write attempt, preserving the request's metric
    /// labels.
    pub fn new(metrics: Arc<WritePathMetrics>) -> Self {
        metrics.event(Event::WriteStarted);
        Self {
            metrics,
            times: Mutex::new([None; 10]),
        }
    }

    /// Records each event once and measures only edges with both endpoints.
    pub fn mark(&self, event: WriteEvent, now: Instant) {
        use WriteEvent::*;
        let mut times = self.times.lock();
        if times[event as usize].is_some() {
            return;
        }
        times[event as usize] = Some(now);
        let edge = match event {
            Enqueued => None,
            Dequeued => Some((Enqueued, Stage::RaftChannel)),
            HandleStarted => Some((Enqueued, Stage::RaftQueue)),
            IoEnqueued => Some((HandleStarted, Stage::RaftToIo)),
            IoDequeued => Some((IoEnqueued, Stage::IoQueue)),
            PersistStarted => Some((IoDequeued, Stage::IoBatch)),
            Persisted => Some((PersistStarted, Stage::Persist)),
            ApplyEnqueued => None,
            ApplyStarted => Some((ApplyEnqueued, Stage::ApplyQueue)),
            Applied => Some((ApplyStarted, Stage::ApplyFinish)),
        };
        if let Some((start, stage)) = edge {
            if let Some(start) = times[start as usize] {
                self.metrics
                    .observe(stage, now.saturating_duration_since(start));
            }
        }
        if matches!(event, HandleStarted) {
            if let Some(start) = times[Dequeued as usize] {
                self.metrics
                    .observe(Stage::RaftDispatch, now.saturating_duration_since(start));
            }
        }
        if matches!(event, Applied) {
            self.metrics.event(Event::WriteApplied);
        }
    }
}

#[derive(Default)]
struct WakeState {
    ready_at: Option<Instant>,
    parent: Option<Waker>,
}

struct WakeObserver {
    state: Mutex<WakeState>,
}

impl ArcWake for WakeObserver {
    fn wake_by_ref(this: &Arc<Self>) {
        let parent = {
            let mut state = this.state.lock();
            state.ready_at.get_or_insert_with(Instant::now);
            state.parent.clone()
        };
        if let Some(parent) = parent {
            parent.wake();
        }
    }
}

/// Observes scheduler dispatch and every poll on either Tokio or YATP. Pending
/// time before a wake is excluded from runnable wait. This wrapper never
/// changes admission, priority, or scheduling decisions.
#[pin_project(PinnedDrop)]
pub struct ObserveWriteFuture<F> {
    #[pin]
    future: F,
    metrics: Option<Arc<WritePathMetrics>>,
    wake: Option<Arc<WakeObserver>>,
    first_poll: bool,
}

impl<F> ObserveWriteFuture<F> {
    /// Construct immediately before submitting a task to its scheduler pool.
    pub fn new(future: F, metrics: Option<Arc<WritePathMetrics>>) -> Self {
        let wake = metrics.as_ref().map(|_| {
            Arc::new(WakeObserver {
                state: Mutex::new(WakeState {
                    ready_at: Some(Instant::now()),
                    parent: None,
                }),
            })
        });
        Self {
            future,
            metrics,
            wake,
            first_poll: true,
        }
    }
}

impl<F: Future> Future for ObserveWriteFuture<F> {
    type Output = F::Output;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.project();
        let (Some(metrics), Some(wake)) = (this.metrics, this.wake) else {
            return this.future.poll(cx);
        };
        let now = Instant::now();
        {
            let mut state = wake.state.lock();
            if let Some(ready_at) = state.ready_at.take() {
                let stage = if *this.first_poll {
                    Stage::SchedulerFirstPoll
                } else {
                    Stage::SchedulerWake
                };
                metrics.observe(stage, now.saturating_duration_since(ready_at));
            }
            if state
                .parent
                .as_ref()
                .is_none_or(|w| !w.will_wake(cx.waker()))
            {
                state.parent = Some(cx.waker().clone());
            }
        }
        *this.first_poll = false;
        let waker = waker_ref(wake);
        let mut context = Context::from_waker(&waker);
        let wall_start = Instant::now();
        let cpu_start = ThreadTime::now();
        let result = this.future.poll(&mut context);
        let cpu = cpu_start.elapsed();
        let end = Instant::now();
        {
            let mut state = wake.state.lock();
            if result.is_ready() {
                state.parent = None;
                state.ready_at = None;
            } else if let Some(ready_at) = &mut state.ready_at {
                // A self-wake during a poll cannot be waiting on the queue until
                // that poll ends. Do not double-count the poll's execution.
                *ready_at = (*ready_at).max(end);
            }
        }
        metrics.observe(Stage::SchedulerPollCpu, cpu);
        metrics.observe(
            Stage::SchedulerPollWall,
            end.saturating_duration_since(wall_start),
        );
        result
    }
}

#[pinned_drop]
impl<F> PinnedDrop for ObserveWriteFuture<F> {
    fn drop(self: Pin<&mut Self>) {
        if let Some(wake) = &self.wake {
            // External futures can retain our waker after cancellation.
            wake.state.lock().parent = None;
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use futures_util::{future::poll_fn, task::noop_waker};

    use super::*;
    use crate::{RequestInfo, Tracker};

    fn metrics() -> Arc<WritePathMetrics> {
        static KEYSPACE: AtomicUsize = AtomicUsize::new(8_000_000);
        let keyspace = KEYSPACE.fetch_add(1, Ordering::Relaxed) as u32;
        WritePathRegistry::new(&[keyspace])
            .get(keyspace, RequestType::KvPrewrite)
            .unwrap()
    }

    fn sample(metrics: &WritePathMetrics, stage: Stage) -> (u64, f64) {
        metrics.durations[stage as usize]
            .get()
            .map_or((0, 0.0), |h| (h.get_sample_count(), h.get_sample_sum()))
    }

    #[test]
    fn test_allowlist_excludes_unknown_keyspaces_and_read_requests() {
        let registry = WritePathRegistry::new(&[3, 1, 3]);
        assert_eq!(registry.keyspaces.len(), 2);
        assert!(registry.get(1, RequestType::KvCommit).is_some());
        assert!(registry.get(2, RequestType::KvPrewrite).is_none());
        assert!(registry.get(1, RequestType::KvGet).is_none());
        assert!(
            WritePathRegistry::default()
                .get(1, RequestType::KvPrewrite)
                .is_none()
        );
    }

    #[test]
    fn test_write_attempt_survives_rpc_removal_and_deduplicates_events() {
        let metrics = metrics();
        let mut rpc = Tracker::new(RequestInfo::default());
        rpc.write_path = Some(metrics.clone());
        let token = GLOBAL_TRACKERS.insert(rpc);
        let attempt = Arc::new(WriteAttempt::new(from_tracker(token).unwrap()));
        let io_copy = attempt.clone();
        GLOBAL_TRACKERS.remove(token);
        assert!(from_tracker(token).is_none());
        let now = Instant::now();
        attempt.mark(WriteEvent::IoEnqueued, now);
        drop(attempt);
        io_copy.mark(WriteEvent::IoDequeued, now + Duration::from_millis(9));
        io_copy.mark(WriteEvent::IoDequeued, now + Duration::from_millis(20));
        assert_eq!(sample(&metrics, Stage::IoQueue), (1, 0.009));
        assert_eq!(sample(&metrics, Stage::Persist), (0, 0.0));
    }

    #[test]
    fn test_mixed_io_batch_retains_each_request_queue_wait() {
        let small = metrics();
        let large = metrics();
        let small_attempt = WriteAttempt::new(small.clone());
        let large_attempt = WriteAttempt::new(large.clone());
        let now = Instant::now();
        small_attempt.mark(WriteEvent::IoEnqueued, now);
        large_attempt.mark(WriteEvent::IoEnqueued, now + Duration::from_millis(8));
        for attempt in [&small_attempt, &large_attempt] {
            attempt.mark(WriteEvent::IoDequeued, now + Duration::from_millis(10));
            attempt.mark(WriteEvent::PersistStarted, now + Duration::from_millis(12));
            attempt.mark(WriteEvent::Persisted, now + Duration::from_millis(13));
        }
        assert_eq!(sample(&small, Stage::IoQueue), (1, 0.010));
        assert_eq!(sample(&large, Stage::IoQueue), (1, 0.002));
        assert_eq!(sample(&small, Stage::IoBatch), (1, 0.002));
        assert_eq!(sample(&large, Stage::Persist), (1, 0.001));
    }

    #[test]
    fn test_raft_queue_splits_channel_and_dispatch_wait() {
        let metrics = metrics();
        let attempt = WriteAttempt::new(metrics.clone());
        let now = Instant::now();
        attempt.mark(WriteEvent::Enqueued, now);
        attempt.mark(WriteEvent::Dequeued, now + Duration::from_millis(2));
        // Forwarding through the idle worker must retain the first dequeue.
        attempt.mark(WriteEvent::Dequeued, now + Duration::from_millis(4));
        attempt.mark(WriteEvent::HandleStarted, now + Duration::from_millis(10));
        assert_eq!(sample(&metrics, Stage::RaftChannel), (1, 0.002));
        assert_eq!(sample(&metrics, Stage::RaftDispatch), (1, 0.008));
        assert_eq!(sample(&metrics, Stage::RaftQueue), (1, 0.010));
    }

    #[test]
    fn test_unvisited_apply_is_not_reported_as_zero() {
        let metrics = metrics();
        let attempt = WriteAttempt::new(metrics.clone());
        // A callback may be rejected before any apply task is scheduled.
        attempt.mark(WriteEvent::Applied, Instant::now());
        assert_eq!(sample(&metrics, Stage::ApplyQueue), (0, 0.0));
        assert_eq!(sample(&metrics, Stage::ApplyFinish), (0, 0.0));
    }

    #[test]
    fn test_scheduler_excludes_pending_time_and_preserves_first_wake() {
        let metrics = metrics();
        let saved_waker = Arc::new(Mutex::new(None));
        let saved = saved_waker.clone();
        let mut polls = 0;
        let future = poll_fn(move |cx| {
            polls += 1;
            *saved.lock() = Some(cx.waker().clone());
            if polls == 3 {
                Poll::Ready(())
            } else {
                Poll::Pending
            }
        });
        let mut future = Box::pin(ObserveWriteFuture::new(future, Some(metrics.clone())));
        struct WakeCounter(AtomicUsize);
        impl ArcWake for WakeCounter {
            fn wake_by_ref(this: &Arc<Self>) {
                this.0.fetch_add(1, Ordering::Relaxed);
            }
        }
        let counter = Arc::new(WakeCounter(AtomicUsize::new(0)));
        let waker = futures_util::task::waker(counter.clone());
        let mut cx = Context::from_waker(&waker);
        assert!(future.as_mut().poll(&mut cx).is_pending());
        assert!(
            future
                .wake
                .as_ref()
                .unwrap()
                .state
                .lock()
                .ready_at
                .is_none()
        );
        assert_eq!(sample(&metrics, Stage::SchedulerWake).0, 0);
        saved_waker.lock().as_ref().unwrap().wake_by_ref();
        let first = future.wake.as_ref().unwrap().state.lock().ready_at.unwrap();
        saved_waker.lock().as_ref().unwrap().wake_by_ref();
        assert_eq!(
            future.wake.as_ref().unwrap().state.lock().ready_at,
            Some(first)
        );
        assert!(future.as_mut().poll(&mut cx).is_pending());
        saved_waker.lock().as_ref().unwrap().wake_by_ref();
        assert!(future.as_mut().poll(&mut cx).is_ready());
        assert_eq!(counter.0.load(Ordering::Relaxed), 3);
        // A child retaining the waker after completion cannot wake the parent.
        saved_waker.lock().as_ref().unwrap().wake_by_ref();
        assert_eq!(counter.0.load(Ordering::Relaxed), 3);
        assert_eq!(sample(&metrics, Stage::SchedulerFirstPoll).0, 1);
        assert_eq!(sample(&metrics, Stage::SchedulerWake).0, 2);
        assert_eq!(sample(&metrics, Stage::SchedulerPollCpu).0, 3);
        assert_eq!(sample(&metrics, Stage::SchedulerPollWall).0, 3);
        assert!(future.wake.as_ref().unwrap().state.lock().parent.is_none());
    }

    #[test]
    fn test_scheduler_cancellation_releases_parent_waker() {
        let metrics = metrics();
        let mut future = Box::pin(ObserveWriteFuture::new(
            std::future::pending::<()>(),
            Some(metrics),
        ));
        let wake = future.wake.as_ref().unwrap().clone();
        let waker = noop_waker();
        assert!(
            future
                .as_mut()
                .poll(&mut Context::from_waker(&waker))
                .is_pending()
        );
        assert!(wake.state.lock().parent.is_some());
        drop(future);
        assert!(wake.state.lock().parent.is_none());
    }

    #[test]
    fn test_disabled_observer_forwards_original_waker() {
        let original = noop_waker();
        let expected = original.clone();
        let mut future = Box::pin(ObserveWriteFuture::new(
            poll_fn(move |cx| {
                assert!(cx.waker().will_wake(&expected));
                Poll::Ready(42)
            }),
            None,
        ));
        assert!(future.wake.is_none());
        assert_eq!(
            future.as_mut().poll(&mut Context::from_waker(&original)),
            Poll::Ready(42)
        );
    }
}
