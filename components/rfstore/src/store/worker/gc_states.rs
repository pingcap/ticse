// Copyright 2026 PingCAP, Inc.

//! Store-owned GC state synchronization. Only this loop publishes in Watch
//! mode; candidate subscriptions and unary requests never publish
//! independently.

use std::{
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    task::Poll,
    time::{Duration, Instant},
};

use futures::{
    FutureExt, StreamExt,
    channel::mpsc,
    compat::Future01CompatExt,
    future::{self, AbortHandle, Abortable, BoxFuture, Fuse, FusedFuture},
    task::AtomicWaker,
};
use pd_client::{GcStatesStream, PdClient, PdFuture};
use rand::Rng;
use tikv_util::{
    box_err, error, sys::thread::StdThreadBuildWrapper, timer::GLOBAL_TIMER_HANDLE, warn,
};
use txn_types::{ClusterGcStates, GcStateChange};
use yatp::{Remote, task::future::TaskCell};

use super::metrics::*;

#[cfg(not(test))]
const PROBE_INTERVAL: Duration = Duration::from_secs(600);
#[cfg(test)]
const PROBE_INTERVAL: Duration = Duration::from_millis(100);
#[cfg(not(test))]
const PROBE_TIMEOUT: Duration = Duration::from_secs(30);
#[cfg(test)]
const PROBE_TIMEOUT: Duration = Duration::from_secs(1);
const STABLE_WATCH_DURATION: Duration = Duration::from_secs(30);

#[derive(Clone, Copy, Debug, PartialEq)]
enum Source {
    Watch,
    GetAll,
    Legacy,
}

impl Source {
    fn report(self) {
        GC_STATES_SOURCE.set(match self {
            Self::Watch => 0,
            Self::GetAll => 1,
            Self::Legacy => 2,
        });
    }
}

/// Cancels all pending receives, probes and backoff timers when the store
/// exits. The generation fence is installed synchronously before cancellation.
pub(super) struct GcStatesSync {
    task: Arc<Mutex<Option<BoxFuture<'static, ()>>>>,
    waker: Arc<AtomicWaker>,
    legacy_abort: Arc<Mutex<Option<AbortHandle>>>,
    ticks: mpsc::Sender<()>,
    engine: kvengine::Engine,
    shutdown: Arc<AtomicBool>,
}

impl GcStatesSync {
    pub(super) fn start(
        pd: Arc<dyn PdClient>,
        engine: kvengine::Engine,
        enable_safe_point_v2: bool,
        remote: &Remote<TaskCell>,
    ) -> Self {
        let generation = engine.new_gc_states_generation();
        let (ticks, receiver) = mpsc::channel(1);
        let legacy_abort = Arc::new(Mutex::new(None));
        let shutdown = Arc::new(AtomicBool::new(false));
        let task = Arc::new(Mutex::new(Some(
            run(
                pd,
                engine.clone(),
                generation,
                enable_safe_point_v2,
                legacy_abort.clone(),
                receiver,
                shutdown.clone(),
            )
            .boxed(),
        )));
        let waker = Arc::new(AtomicWaker::new());
        let polled_task = task.clone();
        let task_waker = waker.clone();
        // Keep the actual future in the owner, so shutdown can drop its network
        // receivers even if the executor has already stopped polling tasks.
        remote.spawn(future::poll_fn(move |cx| {
            task_waker.register(cx.waker());
            let mut task = polled_task.lock().unwrap();
            let result = match task.as_mut() {
                Some(future) => future.as_mut().poll(cx),
                None => Poll::Ready(()),
            };
            let finished = result.is_ready().then(|| task.take());
            drop(task);
            drop(finished);
            result
        }));
        Self {
            task,
            waker,
            legacy_abort,
            ticks,
            engine,
            shutdown,
        }
    }

    pub(super) fn tick(&mut self) {
        // Coalesce ticks while a request is in flight; there is no event queue.
        let _ = self.ticks.try_send(());
    }
}

impl Drop for GcStatesSync {
    fn drop(&mut self) {
        // An in-flight operation may see the fence before cancellation obtains
        // the task lock. Mark shutdown first so that rejection stays silent.
        self.shutdown.store(true, Ordering::Release);
        self.engine.new_gc_states_generation();
        let task = self.task.lock().unwrap().take();
        drop(task);
        let legacy_abort = self.legacy_abort.lock().unwrap().take();
        if let Some(abort) = legacy_abort {
            // Legacy has synchronous RPCs: signal cancellation but do not join.
            // Its thread exits once the current RPC returns to an await point.
            abort.abort();
        }
        self.waker.wake();
    }
}

fn delay(duration: Duration) -> BoxFuture<'static, ()> {
    async move {
        let _ = GLOBAL_TIMER_HANDLE
            .delay(Instant::now() + duration)
            .compat()
            .await;
    }
    .boxed()
}

fn jitter(duration: Duration) -> Duration {
    duration.mul_f64(rand::thread_rng().gen_range(0.8..1.2))
}

fn unsupported(error: &pd_client::Error) -> bool {
    matches!(error, pd_client::Error::Incompatible) || pd_client::grpc_error_is_unimplemented(error)
}

type Subscription = (GcStatesStream, Vec<GcStateChange>);

fn subscribe(pd: Arc<dyn PdClient>, probe: bool) -> PdFuture<Subscription> {
    async move {
        let first_response = async move {
            let mut stream = pd.watch_gc_states().await?;
            let first = stream.next().await.ok_or_else(|| -> pd_client::Error {
                box_err!("GC state watch ended before its first response")
            })??;
            Ok((stream, first))
        }
        .boxed();
        if !probe {
            return first_response.await;
        }
        // Bound only capability detection, never the lifetime of an accepted stream.
        match future::select(first_response, delay(PROBE_TIMEOUT)).await {
            future::Either::Left((result, _)) => result,
            future::Either::Right(_) => Err(box_err!("GC state capability probe timed out")),
        }
    }
    .boxed()
}

struct ActiveSubscription(bool);
impl ActiveSubscription {
    fn set(&mut self, active: bool) {
        if active != self.0 {
            GC_STATES_ACTIVE_WATCHES.add(if active { 1 } else { -1 });
            self.0 = active;
        }
    }
}
impl Drop for ActiveSubscription {
    fn drop(&mut self) {
        self.set(false);
    }
}

async fn run(
    pd: Arc<dyn PdClient>,
    engine: kvengine::Engine,
    mut generation: u64,
    enable_safe_point_v2: bool,
    legacy_abort: Arc<Mutex<Option<AbortHandle>>>,
    mut ticks: mpsc::Receiver<()>,
    shutdown: Arc<AtomicBool>,
) {
    let mut source = Source::Watch;
    source.report();
    let mut active = ActiveSubscription(false);
    let mut stream: Option<GcStatesStream> = None;
    let mut subscription: Fuse<PdFuture<Subscription>> = Fuse::terminated();
    let mut retry = delay(Duration::ZERO).fuse();
    let mut snapshot: Fuse<PdFuture<ClusterGcStates>> = Fuse::terminated();
    let mut legacy_poll: Fuse<PdFuture<u64>> = Fuse::terminated();
    let mut legacy_watch_started = false;
    let mut last_snapshot_probe = Instant::now();
    let mut failures = 0u32;
    let mut connected_at = None;
    let rejected_operation = loop {
        enum Event {
            Tick(Option<()>),
            Retry,
            Subscribed(pd_client::Result<Subscription>),
            Change(Option<pd_client::Result<Vec<GcStateChange>>>),
            Snapshot(pd_client::Result<ClusterGcStates>),
            Legacy(pd_client::Result<u64>),
        }
        // End the stream borrow before changing source or replacing the receiver.
        let event = {
            let next = async {
                match stream.as_mut() {
                    Some(stream) => stream.next().await,
                    None => future::pending().await,
                }
            }
            .fuse();
            futures::pin_mut!(next);
            futures::select! {
                tick = ticks.next() => Event::Tick(tick),
                _ = retry => Event::Retry,
                result = subscription => Event::Subscribed(result),
                change = next => Event::Change(change),
                result = snapshot => Event::Snapshot(result),
                result = legacy_poll => Event::Legacy(result),
            }
        };
        // Bound each executor poll, including when PD has a continuous backlog.
        // This also bounds how long synchronous cancellation waits for the task.
        let mut yielded = false;
        future::poll_fn(|cx| {
            if yielded {
                return Poll::Ready(());
            }
            yielded = true;
            cx.waker().wake_by_ref();
            Poll::Pending
        })
        .await;
        match event {
            Event::Tick(None) => return,
            Event::Tick(Some(())) => {
                if source == Source::GetAll && snapshot.is_terminated() {
                    snapshot = pd.get_all_keyspaces_gc_states().fuse();
                } else if source == Source::Legacy {
                    if enable_safe_point_v2 && !legacy_watch_started {
                        legacy_watch_started = start_legacy_watch(pd.clone(), &legacy_abort);
                    }
                    if legacy_poll.is_terminated() {
                        legacy_poll = pd.get_gc_safe_point().fuse();
                    }
                    if snapshot.is_terminated() && last_snapshot_probe.elapsed() >= PROBE_INTERVAL {
                        last_snapshot_probe = Instant::now();
                        snapshot = pd.get_all_keyspaces_gc_states().fuse();
                    }
                }
            }
            Event::Retry => {
                subscription = subscribe(pd.clone(), source != Source::Watch).fuse();
            }
            Event::Subscribed(Ok((next, first))) => {
                // A stream handle alone does not prove support. Accept only after
                // validating a response, and drop in-flight polling at takeover.
                let Some(next_generation) = engine.advance_gc_states_generation(generation) else {
                    break "advance_generation";
                };
                generation = next_generation;
                if !apply(&engine, generation, true, first) {
                    break "apply_initial_state";
                }
                snapshot = Fuse::terminated();
                legacy_poll = Fuse::terminated();
                stream = Some(next);
                source = Source::Watch;
                source.report();
                active.set(true);
                connected_at = Some(Instant::now());
            }
            Event::Subscribed(Err(error)) => {
                let incompatible = unsupported(&error);
                GC_STATES_RECONNECTS
                    .with_label_values(&[if incompatible {
                        "unsupported"
                    } else {
                        "connect"
                    }])
                    .inc();
                warn!("GC state subscription failed"; "error" => ?error, "unsupported" => incompatible);
                if source == Source::Watch && incompatible {
                    source = Source::GetAll;
                    source.report();
                    snapshot = pd.get_all_keyspaces_gc_states().fuse();
                }
                if source == Source::Watch {
                    let (next_failures, wait) =
                        retry_after_failure(failures, connected_at.take(), Instant::now(), false);
                    failures = next_failures;
                    retry = delay(wait).fuse();
                } else {
                    retry = delay(jitter(PROBE_INTERVAL)).fuse();
                }
            }
            Event::Change(Some(Ok(changes))) => {
                if !apply(&engine, generation, false, changes) {
                    break "apply_changes";
                }
            }
            Event::Change(result) => {
                stream = None;
                active.set(false);
                let connected_at = connected_at.take();
                let incompatible = result
                    .as_ref()
                    .is_some_and(|r| r.as_ref().is_err_and(unsupported));
                let reason = if incompatible {
                    "unsupported"
                } else if result.is_none() {
                    "eof"
                } else {
                    "receive"
                };
                GC_STATES_RECONNECTS.with_label_values(&[reason]).inc();
                warn!("GC state subscription interrupted"; "reason" => reason, "result" => ?result);
                let (next_failures, wait) =
                    retry_after_failure(failures, connected_at, Instant::now(), incompatible);
                failures = next_failures;
                if incompatible {
                    source = Source::GetAll;
                    source.report();
                    snapshot = pd.get_all_keyspaces_gc_states().fuse();
                }
                retry = delay(wait).fuse();
            }
            Event::Snapshot(Ok(states)) => {
                if !engine.replace_gc_states_cache(generation, states) {
                    break "replace_snapshot";
                }
                source = Source::GetAll;
                source.report();
                legacy_poll = Fuse::terminated();
                GC_STATES_CACHE_ENTRIES.set(engine.gc_states_cache_len() as i64);
            }
            Event::Snapshot(Err(error)) if unsupported(&error) => {
                if !engine.use_legacy_gc_states(generation) {
                    break "select_legacy";
                }
                source = Source::Legacy;
                source.report();
                last_snapshot_probe = Instant::now();
                if legacy_poll.is_terminated() {
                    legacy_poll = pd.get_gc_safe_point().fuse();
                }
                if enable_safe_point_v2 && !legacy_watch_started {
                    legacy_watch_started = start_legacy_watch(pd.clone(), &legacy_abort);
                }
            }
            Event::Snapshot(Err(error)) => warn!("GC state polling failed"; "error" => ?error),
            Event::Legacy(Ok(ts)) => {
                if !engine.update_legacy_gc_safe_point(generation, ts) {
                    break "publish_legacy_safe_point";
                }
                raftstore::store::metrics::AUTO_GC_SAFE_POINT_GAUGE.set(ts as i64);
            }
            Event::Legacy(Err(error)) => warn!("legacy GC polling failed"; "error" => ?error),
        }
    };
    if !shutdown.load(Ordering::Acquire) {
        error!("GC state synchronization stopped after generation rejection";
            "generation" => generation, "source" => ?source, "operation" => rejected_operation);
    }
}

// The legacy client's initial load and reconnection use synchronous RPCs.
// Isolate them from both the Watch loop and its (possibly single-threaded)
// executor. Legacy updates only its own cache, hidden after modern takeover.
fn start_legacy_watch(pd: Arc<dyn PdClient>, owner_abort: &Mutex<Option<AbortHandle>>) -> bool {
    // Legacy sync_request itself uses futures::executor::block_on. A Tokio
    // driver permits that nested call without entering the same executor twice.
    let runtime = match tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
    {
        Ok(runtime) => runtime,
        Err(error) => {
            warn!("failed to create legacy GC watcher runtime"; "error" => ?error);
            return false;
        }
    };
    let (abort, registration) = AbortHandle::new_pair();
    match std::thread::Builder::new()
        .name("legacy-gc-watch".to_owned())
        .spawn_wrapper(move || {
            let watch = async move {
                pd.watch_gc_safepoint_v2().await;
            };
            let _ = runtime.block_on(Abortable::new(watch, registration));
        }) {
        Ok(_) => {
            *owner_abort.lock().unwrap() = Some(abort);
            true
        }
        Err(error) => {
            warn!("failed to start legacy GC watcher"; "error" => ?error);
            false
        }
    }
}

fn reconnect_delay(failures: u32) -> Duration {
    #[cfg(not(test))]
    let base = Duration::from_secs(1);
    #[cfg(test)]
    let base = Duration::from_millis(10);
    jitter((base * (1 << failures.min(5))).min(Duration::from_secs(30)))
}

/// Counts a failure and selects its retry delay, resetting backoff only after a
/// stable accepted watch.
/// Silent periods count toward stability; a first response alone must not let
/// repeatedly short-lived watches reload initial state at the shortest
/// interval.
fn retry_after_failure(
    mut failures: u32,
    connected_at: Option<Instant>,
    disconnected_at: Instant,
    incompatible: bool,
) -> (u32, Duration) {
    if connected_at
        .is_some_and(|start| disconnected_at.duration_since(start) >= STABLE_WATCH_DURATION)
    {
        failures = 0;
    }
    failures = failures.saturating_add(1);
    let wait = if incompatible {
        jitter(PROBE_INTERVAL)
    } else {
        reconnect_delay(failures)
    };
    (failures, wait)
}

fn apply(
    engine: &kvengine::Engine,
    generation: u64,
    reset: bool,
    changes: Vec<GcStateChange>,
) -> bool {
    let count = changes.len();
    let timer = GC_STATES_APPLY_DURATION.start_timer();
    let applied = engine.apply_gc_states_changes(generation, reset, changes);
    timer.observe_duration();
    if applied {
        GC_STATES_CHANGES.inc_by(count as u64);
        GC_STATES_CACHE_ENTRIES.set(engine.gc_states_cache_len() as i64);
    }
    applied
}

#[cfg(test)]
mod tests {
    use std::{
        io::{self, Write},
        process::Command,
        sync::atomic::{AtomicUsize, Ordering},
    };

    use security::GetSecurityManager;
    use slog::Drain;
    use txn_types::{GcState, NULL_KEYSPACE_ID};

    use super::*;

    #[derive(Clone, Default)]
    struct CapturedLogs(Arc<Mutex<Vec<u8>>>);

    impl Write for CapturedLogs {
        fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
            self.0.lock().unwrap().write(bytes)
        }

        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    #[derive(Default)]
    struct GenerationPdClient {
        watch: Mutex<Option<GcStatesStream>>,
        snapshot: Mutex<Option<PdFuture<ClusterGcStates>>>,
        legacy: Mutex<Option<PdFuture<u64>>>,
        watch_calls: AtomicUsize,
    }

    impl GetSecurityManager for GenerationPdClient {}

    impl PdClient for GenerationPdClient {
        fn watch_gc_states(&self) -> PdFuture<GcStatesStream> {
            self.watch_calls.fetch_add(1, Ordering::SeqCst);
            let watch = self.watch.lock().unwrap().take();
            async move { watch.ok_or(pd_client::Error::Incompatible) }.boxed()
        }

        fn get_all_keyspaces_gc_states(&self) -> PdFuture<ClusterGcStates> {
            self.snapshot
                .lock()
                .unwrap()
                .take()
                .unwrap_or_else(|| future::pending().boxed())
        }

        fn get_gc_safe_point(&self) -> PdFuture<u64> {
            self.legacy
                .lock()
                .unwrap()
                .take()
                .unwrap_or_else(|| future::pending().boxed())
        }
    }

    fn state(point: u64) -> GcState {
        GcState::new(
            NULL_KEYSPACE_ID,
            false,
            point.into(),
            point.into(),
            vec![],
            tikv_util::time::Instant::now(),
        )
    }

    #[test]
    fn test_gc_watch_generation_rejection_logs_once() {
        const CHILD_ENV: &str = "RFSTORE_GC_GENERATION_LOG_CHILD";
        if std::env::var_os(CHILD_ENV).is_none() {
            // Logger replacement stays inside a child process, isolated from
            // other tests and their background engine threads.
            let output = Command::new(std::env::current_exe().unwrap())
                .args([
                    "--exact",
                    "store::worker::gc_states::tests::test_gc_watch_generation_rejection_logs_once",
                    "--nocapture",
                ])
                .env(CHILD_ENV, "1")
                .output()
                .unwrap();
            assert!(
                output.status.success(),
                "child failed:\n{}\n{}",
                String::from_utf8_lossy(&output.stdout),
                String::from_utf8_lossy(&output.stderr),
            );
            return;
        }

        let logs = CapturedLogs::default();
        slog_global::set_global(slog::Logger::root(
            Mutex::new(tikv_util::logger::text_format(logs.clone(), false)).fuse(),
            slog::o!(),
        ));
        let (engines, _dir) = crate::store::tests::new_test_engines();
        let engine = engines.kv;
        for (operation, source, expected_point) in [
            ("advance_generation", "Watch", 10),
            ("apply_changes", "Watch", 20),
            ("replace_snapshot", "GetAll", 10),
            ("select_legacy", "GetAll", 10),
            ("publish_legacy_safe_point", "Legacy", 0),
        ] {
            let generation = engine.new_gc_states_generation();
            assert!(engine.apply_gc_states_changes(
                generation,
                true,
                vec![GcStateChange::Upsert(state(10))],
            ));
            let pd = Arc::new(GenerationPdClient::default());
            let invalidated = engine.clone();
            let mut expected_generation = generation;
            match operation {
                "advance_generation" | "apply_changes" => {
                    let rejected = futures::stream::once(async move {
                        invalidated.new_gc_states_generation();
                        Ok(vec![GcStateChange::Upsert(state(30))])
                    });
                    *pd.watch.lock().unwrap() = Some(if operation == "apply_changes" {
                        expected_generation += 1;
                        Box::pin(
                            futures::stream::once(async {
                                Ok(vec![GcStateChange::Upsert(state(20))])
                            })
                            .chain(rejected),
                        )
                    } else {
                        Box::pin(rejected)
                    });
                }
                "replace_snapshot" | "select_legacy" => {
                    *pd.snapshot.lock().unwrap() = Some(
                        async move {
                            invalidated.new_gc_states_generation();
                            if operation == "select_legacy" {
                                return Err(pd_client::Error::Incompatible);
                            }
                            let state = state(30);
                            Ok(ClusterGcStates::new(
                                std::iter::once((NULL_KEYSPACE_ID, state)).collect(),
                                tikv_util::time::Instant::now(),
                            ))
                        }
                        .boxed(),
                    );
                }
                "publish_legacy_safe_point" => {
                    *pd.snapshot.lock().unwrap() =
                        Some(async { Err(pd_client::Error::Incompatible) }.boxed());
                    *pd.legacy.lock().unwrap() = Some(
                        async move {
                            invalidated.new_gc_states_generation();
                            Ok(30)
                        }
                        .boxed(),
                    );
                }
                _ => unreachable!(),
            }
            logs.0.lock().unwrap().clear();
            let (_ticks, receiver) = mpsc::channel(1);
            let task = run(
                pd.clone(),
                engine.clone(),
                generation,
                false,
                Arc::new(Mutex::new(None)),
                receiver,
                Arc::new(AtomicBool::new(false)),
            )
            .boxed();
            futures::executor::block_on(async {
                assert!(matches!(
                    future::select(task, delay(Duration::from_secs(5))).await,
                    future::Either::Left(_)
                ));
            });
            assert_eq!(pd.watch_calls.load(Ordering::SeqCst), 1);
            assert_eq!(
                engine.get_gc_safe_point(NULL_KEYSPACE_ID).into_inner(),
                expected_point
            );
            let output = String::from_utf8(logs.0.lock().unwrap().clone()).unwrap();
            let errors: Vec<_> = output
                .lines()
                .filter(|line| line.contains("[ERROR]"))
                .collect();
            assert_eq!(errors.len(), 1, "{operation}: {output}");
            assert!(errors[0].contains(&format!("generation={expected_generation}")));
            assert!(errors[0].contains(&format!("source={source}")));
            assert!(errors[0].contains(&format!("operation={operation}")));
        }

        // A closed tick channel exits normally without the rejection error.
        logs.0.lock().unwrap().clear();
        let (ticks, receiver) = mpsc::channel(1);
        drop(ticks);
        futures::executor::block_on(run(
            Arc::new(GenerationPdClient::default()),
            engine.clone(),
            engine.new_gc_states_generation(),
            false,
            Arc::new(Mutex::new(None)),
            receiver,
            Arc::new(AtomicBool::new(false)),
        ));
        assert!(!String::from_utf8_lossy(&logs.0.lock().unwrap()).contains("[ERROR]"));

        // Poll a real owner while holding its task lock, leaving an accepted
        // update between receive and apply when Drop installs its fence.
        let pd = Arc::new(GenerationPdClient::default());
        let (updates, mut receiver) = mpsc::unbounded();
        let (accepted, wait_accepted) = std::sync::mpsc::sync_channel(1);
        let mut accepted = Some(accepted);
        *pd.watch.lock().unwrap() = Some(Box::pin(
            futures::stream::once(async { Ok(vec![GcStateChange::Upsert(state(20))]) }).chain(
                futures::stream::poll_fn(move |cx| {
                    if let Some(accepted) = accepted.take() {
                        // Polling the next response proves initial apply finished.
                        accepted.send(()).unwrap();
                    }
                    receiver.poll_next_unpin(cx)
                }),
            ),
        ));
        let pool = yatp::Builder::new("test-gc-generation")
            .max_thread_count(1)
            .build_future_pool();
        let previous_generation = engine.new_gc_states_generation();
        let owner = GcStatesSync::start(pd.clone(), engine.clone(), false, pool.remote());
        wait_accepted.recv_timeout(Duration::from_secs(5)).unwrap();
        let generation = previous_generation + 2;
        let task_state = owner.task.clone();
        let mut task = task_state.lock().unwrap();
        let mut cx = std::task::Context::from_waker(futures::task::noop_waker_ref());
        updates
            .unbounded_send(Ok(vec![GcStateChange::Upsert(state(30))]))
            .unwrap();
        assert!(task.as_mut().unwrap().as_mut().poll(&mut cx).is_pending());
        logs.0.lock().unwrap().clear();
        std::thread::scope(|scope| {
            let dropping = scope.spawn(move || drop(owner));
            let deadline = Instant::now() + Duration::from_secs(5);
            // Empty batches preserve the accepted view while witnessing the
            // synchronous fence. Drop cannot cancel until we release task_state.
            while engine.apply_gc_states_changes(generation, false, vec![])
                && Instant::now() < deadline
            {
                std::thread::yield_now();
            }
            let fenced = !engine.apply_gc_states_changes(generation, false, vec![]);
            let finished = task.as_mut().unwrap().as_mut().poll(&mut cx).is_ready();
            task.take();
            let receiver_closed = updates.is_closed();
            drop(task);
            dropping.join().unwrap();
            assert!(fenced, "shutdown did not install its fence");
            assert!(finished, "rejected update did not end the loop");
            assert!(receiver_closed);
        });
        assert_eq!(engine.get_gc_safe_point(NULL_KEYSPACE_ID).into_inner(), 20);
        assert_eq!(pd.watch_calls.load(Ordering::SeqCst), 1);
        assert!(!String::from_utf8_lossy(&logs.0.lock().unwrap()).contains("[ERROR]"));

        // Cancellation also drops an unaccepted receiver without an error.
        let pd = Arc::new(GenerationPdClient::default());
        let (updates, receiver) = mpsc::unbounded();
        *pd.watch.lock().unwrap() = Some(Box::pin(receiver));
        let owner = GcStatesSync::start(pd, engine.clone(), false, pool.remote());
        drop(owner);
        assert!(updates.is_closed());
        assert!(!String::from_utf8_lossy(&logs.0.lock().unwrap()).contains("[ERROR]"));
    }

    #[test]
    fn test_gc_watch_reconnect_failures_accumulate_before_first_response() {
        let now = Instant::now();
        let mut failures = 0;
        for expected in [1, 2, 3, 4] {
            failures = retry_after_failure(failures, None, now, false).0;
            assert_eq!(failures, expected);
        }
    }

    #[test]
    fn test_gc_watch_reconnect_failures_reset_only_at_stable_duration() {
        let connected_at = Instant::now();
        for incompatible in [false, true] {
            for (duration, expected) in [
                (Duration::from_secs(30) - Duration::from_nanos(1), 5),
                (Duration::from_secs(30), 1),
                (Duration::from_secs(60), 1),
            ] {
                // No additional messages are needed for a connection to be stable.
                let (failures, _) = retry_after_failure(
                    4,
                    Some(connected_at),
                    connected_at + duration,
                    incompatible,
                );
                assert_eq!(
                    failures, expected,
                    "watch lifetime: {duration:?}, incompatible: {incompatible}",
                );
            }
        }
    }

    #[test]
    fn test_gc_watch_stable_unsupported_disconnect_resets_backoff() {
        let connected_at = Instant::now();
        let disconnected_at = connected_at + Duration::from_secs(30);
        let (failures, wait) = retry_after_failure(4, Some(connected_at), disconnected_at, true);
        assert_eq!(failures, 1);
        assert!((Duration::from_millis(80)..=Duration::from_millis(120)).contains(&wait));

        // A recovered watch that ends quickly starts from the cleared history.
        let next_connected_at = disconnected_at + Duration::from_secs(1);
        let (failures, wait) = retry_after_failure(
            failures,
            Some(next_connected_at),
            next_connected_at + Duration::from_secs(1),
            false,
        );
        assert_eq!(failures, 2);
        assert!((Duration::from_millis(32)..=Duration::from_millis(48)).contains(&wait));
    }
}
