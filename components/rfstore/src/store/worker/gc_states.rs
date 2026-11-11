// Copyright 2026 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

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
        process::Command,
        sync::atomic::{AtomicUsize, Ordering},
    };

    use futures::channel::mpsc;
    use security::GetSecurityManager;
    use txn_types::{GcState, NULL_KEYSPACE_ID};

    use super::*;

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
    fn test_gc_watch_active_metric_tracks_owners() {
        const CHILD_ENV: &str = "RFSTORE_GC_ACTIVE_METRIC_CHILD";
        if std::env::var_os(CHILD_ENV).is_none() {
            // Isolate the process-global gauge from other tests' Watch owners.
            let output = Command::new(std::env::current_exe().unwrap())
                .args([
                    "--exact",
                    "store::worker::gc_states::tests::test_gc_watch_active_metric_tracks_owners",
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

        let (engines, _dir) = crate::store::tests::new_test_engines_with_options(
            &crate::store::bootstrap::initial_region(1, 1, 1),
            |opts| opts.enable_watch_gc_states = true,
        );
        let pool = yatp::Builder::new("test-gc-metric")
            .max_thread_count(1)
            .build_future_pool();
        pool.shutdown();
        let start = || {
            let pd = Arc::new(WatchTestPdClient::default());
            let (updates, receiver) = mpsc::unbounded();
            *pd.watch.lock().unwrap() = Some(Ok(Box::pin(receiver)));
            (
                GcStatesSync::start(pd, engines.kv.clone(), pool.remote()),
                updates,
            )
        };
        let poll = |owner: &GcStatesSync| {
            let mut cx = std::task::Context::from_waker(futures::task::noop_waker_ref());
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
        };

        let (first, first_updates) = start();
        // Registration precedes polling, even if the executor never runs.
        let gathered = prometheus::gather();
        let active = gathered
            .iter()
            .find(|family| family.get_name() == "tikv_gc_states_active_watches")
            .unwrap();
        assert_eq!(active.get_metric()[0].get_gauge().get_value(), 0.0);
        first_updates.unbounded_send(Ok(vec![])).unwrap();
        poll(&first);
        assert_eq!(GC_STATES_ACTIVE_WATCHES.get(), 1);

        // Starting or dropping a pending owner must not alter the active count.
        let (pending, pending_updates) = start();
        poll(&pending);
        assert_eq!(GC_STATES_ACTIVE_WATCHES.get(), 1);
        drop(pending);
        assert!(pending_updates.is_closed());
        assert_eq!(GC_STATES_ACTIVE_WATCHES.get(), 1);

        let (second, second_updates) = start();
        second_updates.unbounded_send(Ok(vec![])).unwrap();
        poll(&second);
        assert_eq!(GC_STATES_ACTIVE_WATCHES.get(), 2);

        drop(first_updates);
        poll(&first);
        assert_eq!(GC_STATES_ACTIVE_WATCHES.get(), 1);
        drop(first);
        drop(second);
        assert!(second_updates.is_closed());
        assert_eq!(GC_STATES_ACTIVE_WATCHES.get(), 0);
    }

    #[test]
    fn test_gc_watch_retry_history_resets_only_after_stable_connection() {
        let now = Instant::now();
        let mut failures = 0;
        for expected in [1, 2, 3, 4] {
            failures = retry_after_failure(failures, None, now).0;
            assert_eq!(failures, expected);
        }
        for (duration, expected) in [
            (Duration::from_secs(30) - Duration::from_nanos(1), 5),
            (Duration::from_secs(30), 1),
            (Duration::from_secs(60), 1),
        ] {
            // Silent time counts; no additional response is needed for stability.
            let (failures, wait) = retry_after_failure(4, Some(now), now + duration);
            assert_eq!(failures, expected, "watch lifetime: {duration:?}");
            let base = Duration::from_millis(10 * (1 << expected));
            assert!((base.mul_f64(0.8)..=base.mul_f64(1.2)).contains(&wait));
        }
        let disconnected_at = now + Duration::from_secs(30);
        let (failures, _) = retry_after_failure(4, Some(now), disconnected_at);
        // A short connection after recovery starts accumulating again.
        let (failures, wait) = retry_after_failure(
            failures,
            Some(disconnected_at),
            disconnected_at + Duration::from_secs(1),
        );
        assert_eq!(failures, 2);
        assert!((Duration::from_millis(32)..=Duration::from_millis(48)).contains(&wait));
    }
}
