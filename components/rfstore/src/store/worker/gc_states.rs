// Copyright 2026 PingCAP, Inc.

//! Store-owned Watch-only GC state synchronization. Only this loop publishes
//! streamed state; unsupported APIs and transient errors retry Watch.

use std::{
    sync::{Arc, Mutex},
    task::Poll,
    time::{Duration, Instant},
};

use futures::{
    FutureExt, StreamExt,
    compat::Future01CompatExt,
    future::{self, BoxFuture},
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
/// exits, including when the executor has already stopped polling tasks.
pub(super) struct GcStatesSync {
    task: Arc<Mutex<Option<BoxFuture<'static, ()>>>>,
    waker: Arc<AtomicWaker>,
}

impl GcStatesSync {
    pub(super) fn start(
        pd: Arc<dyn PdClient>,
        engine: kvengine::Engine,
        remote: &Remote<TaskCell>,
    ) -> Self {
        // Register zero before the first poll, without overwriting another owner's
        // count.
        lazy_static::initialize(&GC_STATES_ACTIVE_WATCHES);
        let task = Arc::new(Mutex::new(Some(run(pd, engine).boxed())));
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
        Self { task, waker }
    }
}

impl Drop for GcStatesSync {
    fn drop(&mut self) {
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

async fn run(pd: Arc<dyn PdClient>, engine: kvengine::Engine) {
    let mut active = ActiveSubscription(false);
    let mut failures = 0;
    loop {
        let connected_at = match subscribe(pd.clone()).await {
            Ok((mut stream, first)) => {
                // A stream handle alone is not acceptance, even for an empty initialization.
                apply(&engine, true, first);
                active.set(true);
                let connected_at = Instant::now();
                let result = loop {
                    // grpcio prefetch can keep receives ready indefinitely. Yield between
                    // batches, but a synchronous clear/apply still runs to completion.
                    yield_between_batches().await;
                    match stream.next().await {
                        Some(Ok(changes)) => apply(&engine, false, changes),
                        result => break result,
                    }
                };
                drop(stream);
                active.set(false);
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
                Some(connected_at)
            }
            Err(error) => {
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
                None
            }
        };
        let (next_failures, wait) = retry_after_failure(failures, connected_at, Instant::now());
        failures = next_failures;
        delay(wait).await;
    }
}

async fn yield_between_batches() {
    let mut yielded = false;
    future::poll_fn(|cx| {
        if yielded {
            Poll::Ready(())
        } else {
            yielded = true;
            cx.waker().wake_by_ref();
            Poll::Pending
        }
    })
    .await;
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

fn apply(engine: &kvengine::Engine, reset: bool, changes: Vec<GcStateChange>) {
    let count = changes.len();
    engine.apply_gc_states_changes(reset, changes);
    GC_STATES_CHANGES.inc_by(count as u64);
    GC_STATES_CACHE_ENTRIES.set(engine.gc_states_cache_len() as i64);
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
    struct WatchTestPdClient {
        watch: Mutex<Option<pd_client::Result<GcStatesStream>>>,
        watch_calls: AtomicUsize,
    }

    impl GetSecurityManager for WatchTestPdClient {}

    impl PdClient for WatchTestPdClient {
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
        let (engines, _dir) = crate::store::tests::new_test_engines_with_options(
            &crate::store::bootstrap::initial_region(1, 1, 1),
            |opts| opts.enable_watch_gc_states = true,
        );
        let engine = engines.kv;
        for accepted in [false, true] {
            let pd = Arc::new(WatchTestPdClient::default());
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
    fn test_gc_watch_drop_releases_buffered_receiver_after_executor_shutdown() {
        let pool = yatp::Builder::new("test-gc-backlog")
            .max_thread_count(1)
            .build_future_pool();
        let (engines, _dir) = crate::store::tests::new_test_engines_with_options(
            &crate::store::bootstrap::initial_region(1, 1, 1),
            |opts| opts.enable_watch_gc_states = true,
        );
        let pd = Arc::new(WatchTestPdClient::default());
        let (updates, receiver) = mpsc::unbounded();
        for point in 1..=3 {
            updates
                .unbounded_send(Ok(vec![GcStateChange::Upsert(state(point))]))
                .unwrap();
        }
        *pd.watch.lock().unwrap() = Some(Ok(Box::pin(receiver)));
        pool.shutdown();
        let owner = GcStatesSync::start(pd.clone(), engines.kv.clone(), pool.remote());
        // Poll manually with the executor stopped. Each poll returns between
        // batches despite buffered messages, leaving the receiver owned by the task.
        let mut cx = std::task::Context::from_waker(futures::task::noop_waker_ref());
        for expected in [1, 2] {
            assert!(
                owner
                    .task
                    .lock()
                    .unwrap()
                    .as_mut()
                    .unwrap()
                    .as_mut()
                    .poll(&mut cx)
                    .is_pending()
            );
            assert_eq!(
                engines.kv.get_gc_safe_point(NULL_KEYSPACE_ID).into_inner(),
                expected
            );
        }
        let point = engines.kv.get_gc_safe_point(NULL_KEYSPACE_ID);
        assert!(!updates.is_closed());
        drop(owner);
        assert!(updates.is_closed());
        assert_eq!(engines.kv.get_gc_safe_point(NULL_KEYSPACE_ID), point);
        assert_eq!(pd.watch_calls.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn test_gc_watch_drop_cancels_retry_timer() {
        let pool = yatp::Builder::new("test-gc-retry-cancel")
            .max_thread_count(1)
            .build_future_pool();
        let (engines, _dir) = crate::store::tests::new_test_engines_with_options(
            &crate::store::bootstrap::initial_region(1, 1, 1),
            |opts| opts.enable_watch_gc_states = true,
        );
        let pd = Arc::new(WatchTestPdClient::default());
        // Manual polling enters a pending timer deterministically, independent of
        // scheduling.
        *pd.watch.lock().unwrap() = Some(Err(pd_client::Error::Incompatible));
        pool.shutdown();
        let owner = GcStatesSync::start(pd.clone(), engines.kv.clone(), pool.remote());
        let task = owner.task.clone();
        let mut cx = std::task::Context::from_waker(futures::task::noop_waker_ref());
        assert!(
            task.lock()
                .unwrap()
                .as_mut()
                .unwrap()
                .as_mut()
                .poll(&mut cx)
                .is_pending()
        );
        assert_eq!(pd.watch_calls.load(Ordering::SeqCst), 1);
        drop(owner);
        assert!(task.lock().unwrap().is_none());
        std::thread::sleep(Duration::from_millis(50));
        assert_eq!(pd.watch_calls.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn test_gc_watch_failure_severity_and_cancellation() {
        const CHILD_ENV: &str = "RFSTORE_GC_FAILURE_LOG_CHILD";
        if std::env::var_os(CHILD_ENV).is_none() {
            // Logger replacement stays inside a child process, isolated from
            // other tests and their background engine threads.
            let output = Command::new(std::env::current_exe().unwrap())
                .args([
                    "--exact",
                    "store::worker::gc_states::tests::test_gc_watch_failure_severity_and_cancellation",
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
        let (engines, _dir) = crate::store::tests::new_test_engines_with_options(
            &crate::store::bootstrap::initial_region(1, 1, 1),
            |opts| opts.enable_watch_gc_states = true,
        );
        let engine = engines.kv;
        // Registration must precede polling, even if the executor never runs.
        let stopped_pool = yatp::Builder::new("test-gc-registration")
            .max_thread_count(1)
            .build_future_pool();
        stopped_pool.shutdown();
        let pending = GcStatesSync::start(
            Arc::new(WatchTestPdClient::default()),
            engine.clone(),
            stopped_pool.remote(),
        );
        let gathered = prometheus::gather();
        let active = gathered
            .iter()
            .find(|family| family.get_name() == "tikv_gc_states_active_watches")
            .unwrap();
        assert_eq!(active.get_metric()[0].get_gauge().get_value(), 0.0);
        drop(pending);

        // Each failure logs at its classified severity and retries Watch. The
        // next call remains pending, so no later error can satisfy this check.
        let pool = yatp::Builder::new("test-gc-failure")
            .max_thread_count(1)
            .build_future_pool();
        for stage in [
            "call",
            "call_transient",
            "first",
            "first_transient",
            "first_eof",
            "accepted",
            "transient",
            "eof",
        ] {
            logs.0.lock().unwrap().clear();
            let pd = Arc::new(WatchTestPdClient::default());
            let expected_error = matches!(stage, "call" | "first" | "accepted");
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
            *pd.watch.lock().unwrap() = Some(if stage.starts_with("call") {
                Err(failure)
            } else {
                let mut responses = vec![];
                if !stage.starts_with("first") {
                    responses.push(Ok(vec![GcStateChange::Upsert(state(20))]));
                }
                if !stage.ends_with("eof") {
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
            assert_eq!(GC_STATES_ACTIVE_WATCHES.get(), 0, "{stage}");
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
        }

        // Cancellation also drops an unaccepted receiver without an error.
        let pd = Arc::new(WatchTestPdClient::default());
        let (updates, receiver) = mpsc::unbounded();
        *pd.watch.lock().unwrap() = Some(Ok(Box::pin(receiver)));
        let owner = GcStatesSync::start(pd.clone(), engine.clone(), pool.remote());
        let deadline = Instant::now() + Duration::from_secs(5);
        while pd.watch_calls.load(Ordering::SeqCst) == 0 && Instant::now() < deadline {
            std::thread::yield_now();
        }
        drop(owner);
        assert!(updates.is_closed());
        assert!(!String::from_utf8_lossy(&logs.0.lock().unwrap()).contains("[ERROR]"));

        // A second pending owner must not overwrite an accepted owner's gauge.
        let accepted_pd = Arc::new(WatchTestPdClient::default());
        let (updates, receiver) = mpsc::unbounded();
        updates.unbounded_send(Ok(vec![])).unwrap();
        *accepted_pd.watch.lock().unwrap() = Some(Ok(Box::pin(receiver)));
        let accepted = GcStatesSync::start(accepted_pd, engine.clone(), pool.remote());
        let deadline = Instant::now() + Duration::from_secs(5);
        while GC_STATES_ACTIVE_WATCHES.get() != 1 {
            assert!(Instant::now() < deadline);
            std::thread::yield_now();
        }
        let pending = GcStatesSync::start(
            Arc::new(WatchTestPdClient::default()),
            engine.clone(),
            pool.remote(),
        );
        assert_eq!(GC_STATES_ACTIVE_WATCHES.get(), 1);
        drop(pending);
        assert_eq!(GC_STATES_ACTIVE_WATCHES.get(), 1);
        drop(accepted);
        assert_eq!(GC_STATES_ACTIVE_WATCHES.get(), 0);
        assert!(
            prometheus::gather()
                .iter()
                .any(|family| family.get_name() == "tikv_gc_states_active_watches")
        );

        // Each rejected Upsert reports both fields without turning a valid batch
        // into a subscription failure. Equality must not generate a warning.
        logs.0.lock().unwrap().clear();
        let change = |gc: u64, txn: u64| {
            GcStateChange::Upsert(GcState::new(
                1,
                true,
                gc.into(),
                txn.into(),
                vec![],
                tikv_util::time::Instant::now(),
            ))
        };
        engine.apply_gc_states_changes(true, vec![change(100, 120)]);
        engine.apply_gc_states_changes(
            false,
            vec![change(99, 130), change(101, 119), change(100, 130)],
        );
        let output = String::from_utf8(logs.0.lock().unwrap().clone()).unwrap();
        let warnings: Vec<_> = output
            .lines()
            .filter(|line| line.contains("ignoring regressing GC state"))
            .collect();
        assert_eq!(warnings.len(), 2, "{output}");
        for (line, (gc, txn)) in warnings.iter().zip([(99, 130), (101, 119)]) {
            for field in [
                "[WARN]".to_owned(),
                "keyspace_id=1".to_owned(),
                "old_gc_safe_point=100".to_owned(),
                "old_txn_safe_point=120".to_owned(),
                format!("new_gc_safe_point={gc}"),
                format!("new_txn_safe_point={txn}"),
            ] {
                assert!(line.contains(&field), "{}", line);
            }
        }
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
