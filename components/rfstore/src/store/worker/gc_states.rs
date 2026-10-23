// Copyright 2026 PingCAP, Inc.

//! Store-owned Watch-only GC state synchronization. Only this loop publishes
//! streamed state; unsupported APIs and transient errors retry Watch.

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
    compat::Future01CompatExt,
    future::{self, BoxFuture, Fuse},
    task::AtomicWaker,
};
use pd_client::{GcStatesStream, PdClient, PdFuture};
use rand::Rng;
use tikv_util::{box_err, error, timer::GLOBAL_TIMER_HANDLE, warn};
use txn_types::GcStateChange;
use yatp::{Remote, task::future::TaskCell};

use super::metrics::*;

const STABLE_WATCH_DURATION: Duration = Duration::from_secs(30);

/// Cancels all pending receives and backoff timers when the store
/// exits. The generation fence is installed synchronously before cancellation.
pub(super) struct GcStatesSync {
    task: Arc<Mutex<Option<BoxFuture<'static, ()>>>>,
    waker: Arc<AtomicWaker>,
    engine: kvengine::Engine,
    shutdown: Arc<AtomicBool>,
}

impl GcStatesSync {
    pub(super) fn start(
        pd: Arc<dyn PdClient>,
        engine: kvengine::Engine,
        remote: &Remote<TaskCell>,
    ) -> Self {
        let generation = engine.new_gc_states_generation();
        let shutdown = Arc::new(AtomicBool::new(false));
        let task = Arc::new(Mutex::new(Some(
            run(pd, engine.clone(), generation, shutdown.clone()).boxed(),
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
            if result.is_ready() {
                // Break the cycle between the completed task and its saved waker.
                drop(task_waker.take());
            }
            result
        }));
        Self {
            task,
            waker,
            engine,
            shutdown,
        }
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

fn subscribe(pd: Arc<dyn PdClient>) -> PdFuture<Subscription> {
    async move {
        let mut stream = pd.watch_gc_states().await?;
        let first = stream.next().await.ok_or_else(|| -> pd_client::Error {
            box_err!("GC state watch ended before its first response")
        })??;
        Ok((stream, first))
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
    shutdown: Arc<AtomicBool>,
) {
    GC_STATES_SOURCE.set(0);
    let mut active = ActiveSubscription(false);
    let mut stream: Option<GcStatesStream> = None;
    let mut subscription: Fuse<PdFuture<Subscription>> = Fuse::terminated();
    let mut retry = delay(Duration::ZERO).fuse();
    let mut failures = 0u32;
    let mut connected_at = None;
    let rejected_operation = loop {
        enum Event {
            Retry,
            Subscribed(pd_client::Result<Subscription>),
            Change(Option<pd_client::Result<Vec<GcStateChange>>>),
        }
        // End the stream borrow before replacing the receiver.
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
                _ = retry => Event::Retry,
                result = subscription => Event::Subscribed(result),
                change = next => Event::Change(change),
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
            Event::Retry => {
                subscription = subscribe(pd.clone()).fuse();
            }
            Event::Subscribed(Ok((next, first))) => {
                // A stream handle alone does not prove support. Accept only after
                // validating a response.
                let Some(next_generation) = engine.advance_gc_states_generation(generation) else {
                    break "advance_generation";
                };
                generation = next_generation;
                if !apply(&engine, generation, true, first) {
                    break "apply_initial_state";
                }
                stream = Some(next);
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
                if incompatible {
                    error!("GC state subscription failed"; "error" => ?error, "unsupported" => true);
                } else {
                    warn!("GC state subscription failed"; "error" => ?error, "unsupported" => false);
                }
                let (next_failures, wait) =
                    retry_after_failure(failures, connected_at.take(), Instant::now());
                failures = next_failures;
                retry = delay(wait).fuse();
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
                if incompatible {
                    error!("GC state subscription interrupted"; "reason" => reason, "result" => ?result);
                } else {
                    warn!("GC state subscription interrupted"; "reason" => reason, "result" => ?result);
                }
                let (next_failures, wait) =
                    retry_after_failure(failures, connected_at, Instant::now());
                failures = next_failures;
                retry = delay(wait).fuse();
            }
        }
    };
    if !shutdown.load(Ordering::Acquire) {
        error!("GC state synchronization stopped after generation rejection";
            "generation" => generation, "source" => "Watch", "operation" => rejected_operation);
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
) -> (u32, Duration) {
    if connected_at
        .is_some_and(|start| disconnected_at.duration_since(start) >= STABLE_WATCH_DURATION)
    {
        failures = 0;
    }
    failures = failures.saturating_add(1);
    (failures, reconnect_delay(failures))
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

    use futures::channel::mpsc;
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
        watch: Mutex<Option<pd_client::Result<GcStatesStream>>>,
        watch_calls: AtomicUsize,
    }

    impl GetSecurityManager for GenerationPdClient {}

    impl PdClient for GenerationPdClient {
        fn watch_gc_states(&self) -> PdFuture<GcStatesStream> {
            self.watch_calls.fetch_add(1, Ordering::SeqCst);
            let watch = self.watch.lock().unwrap().take();
            watch.map_or_else(
                || future::pending().boxed(),
                |watch| async move { watch }.boxed(),
            )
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
    fn test_gc_watch_cancellation_releases_task_and_waker() {
        #[derive(Clone)]
        struct ObservedRunner {
            inner: yatp::task::future::Runner,
            handled: std::sync::mpsc::Sender<bool>,
        }

        impl yatp::pool::Runner for ObservedRunner {
            type TaskCell = TaskCell;

            fn handle(&mut self, local: &mut yatp::pool::Local<TaskCell>, task: TaskCell) -> bool {
                let finished = self.inner.handle(local, task);
                self.handled.send(finished).unwrap();
                finished
            }
        }

        let (handled, wait_handled) = std::sync::mpsc::channel();
        let pool = yatp::Builder::new("test-gc-cancellation")
            .max_thread_count(1)
            .build_with_queue_and_runner(
                yatp::queue::QueueType::SingleLevel,
                yatp::pool::CloneRunnerBuilder(ObservedRunner {
                    inner: yatp::task::future::Runner::default(),
                    handled,
                }),
            );
        let (engines, _dir) = crate::store::tests::new_test_engines();
        let engine = engines.kv;
        for accepted in [false, true] {
            let pd = Arc::new(GenerationPdClient::default());
            let (updates, receiver) = mpsc::unbounded();
            if accepted {
                updates
                    .unbounded_send(Ok(vec![GcStateChange::Upsert(state(20))]))
                    .unwrap();
            }
            *pd.watch.lock().unwrap() = Some(Ok(Box::pin(receiver)));
            let owner = GcStatesSync::start(pd.clone(), engine.clone(), pool.remote());
            let task = Arc::downgrade(&owner.task);
            let waker = Arc::downgrade(&owner.waker);

            // Wait until the subscription is pending, before or after its first response.
            loop {
                assert!(!wait_handled.recv_timeout(Duration::from_secs(5)).unwrap());
                if pd.watch_calls.load(Ordering::SeqCst) > 0
                    && (!accepted || engine.get_gc_safe_point(NULL_KEYSPACE_ID).into_inner() == 20)
                {
                    break;
                }
            }
            drop(owner);

            // The real executor has returned from the terminal poll and released
            // its task reference. Keep the pool alive while checking for cycles.
            while !wait_handled.recv_timeout(Duration::from_secs(5)).unwrap() {}
            assert!(updates.is_closed());
            // The mock sender also owns the receiver's registered waker.
            drop(updates);
            assert!(task.upgrade().is_none(), "completed GC task was retained");
            assert!(waker.upgrade().is_none(), "completed GC waker was retained");
        }
        pool.shutdown();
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
        for (operation, expected_point) in [("advance_generation", 10), ("apply_changes", 20)] {
            let generation = engine.new_gc_states_generation();
            assert!(engine.apply_gc_states_changes(
                generation,
                true,
                vec![GcStateChange::Upsert(state(10))],
            ));
            let pd = Arc::new(GenerationPdClient::default());
            let invalidated = engine.clone();
            let mut expected_generation = generation;
            let rejected = futures::stream::once(async move {
                invalidated.new_gc_states_generation();
                Ok(vec![GcStateChange::Upsert(state(30))])
            });
            *pd.watch.lock().unwrap() = Some(Ok(if operation == "apply_changes" {
                expected_generation += 1;
                Box::pin(
                    futures::stream::once(async { Ok(vec![GcStateChange::Upsert(state(20))]) })
                        .chain(rejected),
                )
            } else {
                Box::pin(rejected)
            }));
            logs.0.lock().unwrap().clear();
            let task = run(
                pd.clone(),
                engine.clone(),
                generation,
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
            assert!(errors[0].contains("source=Watch"));
            assert!(errors[0].contains(&format!("operation={operation}")));
        }

        // Each failure logs at its classified severity and retries Watch. The
        // next call remains pending, so no later error can satisfy this check.
        let pool = yatp::Builder::new("test-gc-generation")
            .max_thread_count(1)
            .build_future_pool();
        for stage in ["call", "first", "accepted", "transient", "eof"] {
            logs.0.lock().unwrap().clear();
            let pd = Arc::new(GenerationPdClient::default());
            let expected_error = !matches!(stage, "transient" | "eof");
            let failure = if stage == "call" {
                pd_client::Error::Incompatible
            } else {
                pd_client::Error::Grpc(grpcio::Error::RpcFailure(grpcio::RpcStatus::new(
                    if expected_error {
                        grpcio::RpcStatusCode::UNIMPLEMENTED
                    } else {
                        grpcio::RpcStatusCode::UNAVAILABLE
                    },
                )))
            };
            *pd.watch.lock().unwrap() = Some(if stage == "call" {
                Err(failure)
            } else {
                let mut responses = vec![];
                if stage != "first" {
                    responses.push(Ok(vec![GcStateChange::Upsert(state(20))]));
                }
                if stage != "eof" {
                    responses.push(Err(failure));
                }
                Ok(Box::pin(futures::stream::iter(responses)))
            });
            let owner = GcStatesSync::start(pd.clone(), engine.clone(), pool.remote());
            let deadline = Instant::now() + Duration::from_secs(5);
            while pd.watch_calls.load(Ordering::SeqCst) < 2 && Instant::now() < deadline {
                std::thread::sleep(Duration::from_millis(5));
            }
            assert_eq!(pd.watch_calls.load(Ordering::SeqCst), 2, "{stage}");
            drop(owner);
            let output = String::from_utf8(logs.0.lock().unwrap().clone()).unwrap();
            let diagnostics: Vec<_> = output
                .lines()
                .filter(|line| line.contains("GC state subscription"))
                .collect();
            assert_eq!(diagnostics.len(), 1, "{}: {}", stage, output);
            assert!(
                diagnostics[0].contains(if expected_error { "[ERROR]" } else { "[WARN]" }),
                "{}: {}",
                stage,
                output
            );
            assert!(
                !output.contains("generation rejection"),
                "{}: {}",
                stage,
                output
            );
        }

        // Poll a real owner while holding its task lock, leaving an accepted
        // update between receive and apply when Drop installs its fence.
        let pd = Arc::new(GenerationPdClient::default());
        let (updates, mut receiver) = mpsc::unbounded();
        let (accepted, wait_accepted) = std::sync::mpsc::sync_channel(1);
        let mut accepted = Some(accepted);
        *pd.watch.lock().unwrap() = Some(Ok(Box::pin(
            futures::stream::once(async { Ok(vec![GcStateChange::Upsert(state(20))]) }).chain(
                futures::stream::poll_fn(move |cx| {
                    if let Some(accepted) = accepted.take() {
                        // Polling the next response proves initial apply finished.
                        accepted.send(()).unwrap();
                    }
                    receiver.poll_next_unpin(cx)
                }),
            ),
        )));
        let previous_generation = engine.new_gc_states_generation();
        let owner = GcStatesSync::start(pd.clone(), engine.clone(), pool.remote());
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
        *pd.watch.lock().unwrap() = Some(Ok(Box::pin(receiver)));
        let owner = GcStatesSync::start(pd, engine.clone(), pool.remote());
        drop(owner);
        assert!(updates.is_closed());
        assert!(!String::from_utf8_lossy(&logs.0.lock().unwrap()).contains("[ERROR]"));
    }

    #[test]
    fn test_gc_watch_reconnect_failures_accumulate_before_first_response() {
        let now = Instant::now();
        let mut failures = 0;
        for expected in [1, 2, 3, 4] {
            failures = retry_after_failure(failures, None, now).0;
            assert_eq!(failures, expected);
        }
    }

    #[test]
    fn test_gc_watch_reconnect_failures_reset_only_at_stable_duration() {
        let connected_at = Instant::now();
        for (duration, expected) in [
            (Duration::from_secs(30) - Duration::from_nanos(1), 5),
            (Duration::from_secs(30), 1),
            (Duration::from_secs(60), 1),
        ] {
            // No additional messages are needed for a connection to be stable.
            let (failures, _) = retry_after_failure(4, Some(connected_at), connected_at + duration);
            assert_eq!(failures, expected, "watch lifetime: {duration:?}");
        }
    }

    #[test]
    fn test_gc_watch_stable_disconnect_resets_retry_delay() {
        let connected_at = Instant::now();
        let disconnected_at = connected_at + Duration::from_secs(30);
        let (failures, wait) = retry_after_failure(4, Some(connected_at), disconnected_at);
        assert_eq!(failures, 1);
        assert!((Duration::from_millis(16)..=Duration::from_millis(24)).contains(&wait));

        // A recovered watch that ends quickly starts from the cleared history.
        let next_connected_at = disconnected_at + Duration::from_secs(1);
        let (failures, wait) = retry_after_failure(
            failures,
            Some(next_connected_at),
            next_connected_at + Duration::from_secs(1),
        );
        assert_eq!(failures, 2);
        assert!((Duration::from_millis(32)..=Duration::from_millis(48)).contains(&wait));
    }
}
