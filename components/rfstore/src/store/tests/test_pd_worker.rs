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

use std::{
    iter::FromIterator,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use collections::HashMap;
use concurrency_manager::ConcurrencyManager;
use futures::executor::block_on;
use health_controller::HealthController;
use kvproto::pdpb::RegionHeartbeatResponse;
use pd_client::{Error, PdClient, PdFuture};
use raftstore::store::SplitConfigManager;
use resource_control::TransferLeaderLimiter;
use resource_metering::CollectorRegHandle;
use security::GetSecurityManager;
use tempfile::TempDir;
use tikv_util::{box_err, time::Instant};
use tokio::sync::Mutex;
use txn_types::{ClusterGcStates, DEFAULT_KEYSPACE_ID, GcState, NULL_KEYSPACE_ID};
use yatp::task::future;

use crate::{
    RaftRouter,
    store::{Config, CpuUtilCollector, Engines, PdRunner, PdTask, worker::AutoSplitController},
};

struct TestPdRunnerSuite {
    pd_worker: tikv_util::worker::LazyWorker<PdTask>,
    background_worker: tikv_util::worker::Worker,
    engines: Engines,
    pool: yatp::ThreadPool<future::TaskCell>,
    idle_notification: Arc<std::sync::Mutex<Option<std::sync::mpsc::SyncSender<()>>>>,
    _temp_dir: TempDir,
}

// Observe a full drain of the single executor thread, including first polls of
// futures spawned by PdRunner. A queued sentinel alone can overtake LIFO work.
#[derive(Clone, Default)]
struct IdleObservedRunner {
    inner: future::Runner,
    notification: Arc<std::sync::Mutex<Option<std::sync::mpsc::SyncSender<()>>>>,
}

impl yatp::pool::Runner for IdleObservedRunner {
    type TaskCell = future::TaskCell;

    fn handle(
        &mut self,
        local: &mut yatp::pool::Local<Self::TaskCell>,
        task: Self::TaskCell,
    ) -> bool {
        self.inner.handle(local, task)
    }

    fn pause(&mut self, local: &mut yatp::pool::Local<Self::TaskCell>) -> bool {
        if let Some(notification) = self.notification.lock().unwrap().take() {
            notification.send(()).unwrap();
        }
        self.inner.pause(local)
    }
}

impl TestPdRunnerSuite {
    fn with_pd_client(pd_client: Arc<dyn PdClient>) -> TestPdRunnerSuite {
        Self::with_config(pd_client, Config::default())
    }

    fn with_config(pd_client: Arc<dyn PdClient>, rf_store_cfg: Config) -> TestPdRunnerSuite {
        Self::with_config_and_legacy(pd_client, rf_store_cfg, false)
    }

    fn with_config_and_legacy(
        pd_client: Arc<dyn PdClient>,
        rf_store_cfg: Config,
        enable_safe_point_v2: bool,
    ) -> TestPdRunnerSuite {
        let (peer_sender, _) = crate::raft_router_peer_channel(0);
        let (store_sender, _) = tikv_util::mpsc::unbounded();
        let router = RaftRouter::new(peer_sender, store_sender);

        let mut pd_worker = tikv_util::worker::LazyWorker::new("pd-worker");
        let background_worker = tikv_util::worker::Worker::new("test-background-worker");

        let runner = IdleObservedRunner::default();
        let idle_notification = runner.notification.clone();
        let yatp_pool = yatp::Builder::new("test-pool")
            .max_thread_count(1)
            .build_with_queue_and_runner(
                yatp::queue::QueueType::SingleLevel,
                yatp::pool::CloneRunnerBuilder(runner),
            );

        let (engine, temp_dir) =
            super::new_test_engines_with_options(&super::initial_region(1, 1, 1), |options| {
                options.enable_watch_gc_states = rf_store_cfg.enable_watch_gc_states
            });
        let cold_region_cfg_tracker =
            Arc::new(tikv_util::config::VersionTrack::new(rf_store_cfg.clone()))
                .tracker("test-pd-cold-region".to_owned());

        let auto_split_controller =
            AutoSplitController::new(SplitConfigManager::default(), 1, 1, None);
        let collector_reg_handle = CollectorRegHandle::new_for_test();
        let pd_runner = PdRunner::new(
            &rf_store_cfg,
            cold_region_cfg_tracker,
            1,
            pd_client,
            router,
            Arc::default(),
            pd_worker.scheduler(),
            auto_split_controller,
            collector_reg_handle,
            ConcurrencyManager::new(1.into()),
            yatp_pool.remote().clone(),
            background_worker.remote(),
            engine.kv.clone(),
            CpuUtilCollector::new("test-pd-".into()),
            TransferLeaderLimiter::new(resource_control::Config::default()),
            rf_store_cfg.skip_storage_size_metrics_threshold.0,
            enable_safe_point_v2,
            HealthController::new(),
        );

        pd_worker.start(pd_runner);

        Self {
            _temp_dir: temp_dir,
            engines: engine,
            pool: yatp_pool,
            idle_notification,
            background_worker,
            pd_worker,
        }
    }

    fn assert_gc_tick_does_not_poll(&self, pd: &WatchPdClient) {
        let scheduler = self.pd_worker.scheduler();
        scheduler.schedule(PdTask::UpdateGcSafePoint).unwrap();
        wait_for_gc(|| scheduler.pending_tasks() == 0);
        let (tx, rx) = std::sync::mpsc::sync_channel(1);
        let notification = self.idle_notification.clone();
        self.pool.spawn(async move {
            *notification.lock().unwrap() = Some(tx);
        });
        // Only an idle observation after this marker acknowledges this drain.
        rx.recv_timeout(Duration::from_secs(5)).unwrap();
        assert_eq!(pd.poll_calls.load(Ordering::SeqCst), 0);
        assert_eq!(pd.legacy_calls.load(Ordering::SeqCst), 0);
        assert_eq!(pd.legacy_watch_calls.load(Ordering::SeqCst), 0);
        assert!(!self.engines.kv.fallback_to_legacy_gc_api());
    }
}

impl Drop for TestPdRunnerSuite {
    fn drop(&mut self) {
        self.pd_worker.stop();
        self.background_worker.stop();
    }
}

#[test]
fn test_update_gc_safe_point_avoiding_concurrent_running() {
    struct MockPdClient {
        result_rx: Arc<Mutex<tokio::sync::mpsc::Receiver<pd_client::Result<ClusterGcStates>>>>,
        call_count: AtomicUsize,
    }

    impl GetSecurityManager for MockPdClient {}
    impl PdClient for MockPdClient {
        fn get_cluster_id(&self) -> pd_client::Result<u64> {
            Ok(1)
        }

        fn handle_region_heartbeat_response(
            &self,
            _store_id: u64,
            _f: Box<dyn Fn(RegionHeartbeatResponse) + Send + 'static>,
        ) -> PdFuture<()> {
            Box::pin(async { Ok(()) })
        }

        fn get_all_keyspaces_gc_states(&self) -> PdFuture<ClusterGcStates> {
            self.call_count.fetch_add(1, Ordering::SeqCst);
            let rx = self.result_rx.clone();
            Box::pin(async move {
                let mut rx = rx.try_lock().map_err(|e| {
                    Error::Other(box_err!("failed to lock result rx, get_all_keyspaces_gc_states might be called concurrently, which in unexpected. err: {:?}", e))
                })?;
                rx.recv().await.unwrap()
            })
        }
    }
    let (tx, rx) = tokio::sync::mpsc::channel(10);
    let pd = Arc::new(MockPdClient {
        result_rx: Arc::new(Mutex::new(rx)),
        call_count: AtomicUsize::new(0),
    });

    let suite = TestPdRunnerSuite::with_pd_client(pd.clone());
    for _i in 0..5 {
        suite
            .pd_worker
            .scheduler()
            .schedule(PdTask::UpdateGcSafePoint)
            .unwrap();
    }
    assert_eq!(
        suite.engines.kv.get_gc_safe_point(NULL_KEYSPACE_ID),
        0.into()
    );

    for &value in &[10u64, 20] {
        let now = Instant::now();
        block_on(tx.send(Ok(ClusterGcStates::new(
            HashMap::from_iter(std::iter::once((
                NULL_KEYSPACE_ID,
                GcState::new(
                    NULL_KEYSPACE_ID,
                    false,
                    value.into(),
                    value.into(),
                    vec![],
                    now,
                ),
            ))),
            now,
        ))))
        .unwrap();
    }

    // The first message (10) is consumed and is used to update the GC states stored
    // in the kv engine.
    for _i in 0..50 {
        match suite
            .engines
            .kv
            .get_gc_safe_point(NULL_KEYSPACE_ID)
            .into_inner()
        {
            0 => std::thread::sleep(Duration::from_millis(50)),
            10 => break,
            20 => panic!(
                "the value for the second RPC call is used, which is expected never to happen"
            ),
            _ => unreachable!(),
        }
    }
    if suite.engines.kv.get_gc_safe_point(NULL_KEYSPACE_ID) == 0.into() {
        panic!("gc states not updated")
    }

    // The second message (20) is never used, as the subsequent
    // `PdTask::UpdateGcSafePoint` tasks are ignored.
    for _i in 0..2 {
        std::thread::sleep(Duration::from_millis(100));
        assert_eq!(
            suite.engines.kv.get_gc_safe_point(NULL_KEYSPACE_ID),
            10.into()
        );
    }

    drop(suite);
    // The RPC is called only once.
    assert_eq!(pd.call_count.load(Ordering::SeqCst), 1);
}

struct WatchPdClient {
    watch_results:
        std::sync::Mutex<std::collections::VecDeque<pd_client::Result<pd_client::GcStatesStream>>>,
    watch_calls: AtomicUsize,
    poll_calls: AtomicUsize,
    legacy_calls: AtomicUsize,
    legacy_watch_calls: AtomicUsize,
    poll_supported: std::sync::atomic::AtomicBool,
    point: std::sync::atomic::AtomicU64,
}

impl WatchPdClient {
    fn new() -> Self {
        Self {
            watch_results: Default::default(),
            watch_calls: AtomicUsize::new(0),
            poll_calls: AtomicUsize::new(0),
            legacy_calls: AtomicUsize::new(0),
            legacy_watch_calls: AtomicUsize::new(0),
            poll_supported: std::sync::atomic::AtomicBool::new(true),
            point: std::sync::atomic::AtomicU64::new(10),
        }
    }

    fn stream(
        &self,
    ) -> futures::channel::mpsc::UnboundedSender<pd_client::Result<Vec<txn_types::GcStateChange>>>
    {
        let (tx, rx) = futures::channel::mpsc::unbounded();
        self.watch_results
            .lock()
            .unwrap()
            .push_back(Ok(Box::pin(rx)));
        tx
    }
}

impl GetSecurityManager for WatchPdClient {}
#[async_trait::async_trait]
impl PdClient for WatchPdClient {
    fn get_cluster_id(&self) -> pd_client::Result<u64> {
        Ok(1)
    }
    fn handle_region_heartbeat_response(
        &self,
        _: u64,
        _: Box<dyn Fn(RegionHeartbeatResponse) + Send + 'static>,
    ) -> PdFuture<()> {
        Box::pin(async { Ok(()) })
    }
    fn watch_gc_states(&self) -> PdFuture<pd_client::GcStatesStream> {
        self.watch_calls.fetch_add(1, Ordering::SeqCst);
        let response = self
            .watch_results
            .lock()
            .unwrap()
            .pop_front()
            .unwrap_or(Err(Error::Incompatible));
        Box::pin(async { response })
    }
    fn get_all_keyspaces_gc_states(&self) -> PdFuture<ClusterGcStates> {
        self.poll_calls.fetch_add(1, Ordering::SeqCst);
        let supported = self.poll_supported.load(Ordering::SeqCst);
        let point = self.point.load(Ordering::SeqCst);
        Box::pin(async move {
            if !supported {
                return Err(Error::Incompatible);
            }
            let now = Instant::now();
            Ok(ClusterGcStates::new(
                HashMap::from_iter([(
                    1,
                    GcState::new(1, true, point.into(), point.into(), vec![], now),
                )]),
                now,
            ))
        })
    }
    async fn watch_gc_safepoint_v2(&self) {
        self.legacy_watch_calls.fetch_add(1, Ordering::SeqCst);
        futures::future::pending::<()>().await;
    }

    fn get_gc_safe_point(&self) -> PdFuture<u64> {
        self.legacy_calls.fetch_add(1, Ordering::SeqCst);
        let point = self.point.load(Ordering::SeqCst);
        Box::pin(async move { Ok(point) })
    }
}

fn watch_upsert(id: u32, point: u64) -> txn_types::GcStateChange {
    txn_types::GcStateChange::Upsert(GcState::new(
        id,
        id != NULL_KEYSPACE_ID,
        point.into(),
        point.into(),
        vec![],
        Instant::now(),
    ))
}

fn wait_for_gc(predicate: impl Fn() -> bool) {
    for _ in 0..1000 {
        if predicate() {
            return;
        }
        std::thread::sleep(Duration::from_millis(5));
    }
    assert!(predicate(), "GC synchronization timed out");
}

#[test]
fn test_gc_watch_streams_without_polling() {
    let pd = Arc::new(WatchPdClient::new());
    let stream = pd.stream();
    let suite = TestPdRunnerSuite::with_config(
        pd.clone(),
        Config {
            enable_watch_gc_states: true,
            ..Config::default()
        },
    );
    stream
        .unbounded_send(Ok(vec![watch_upsert(1, 20)]))
        .unwrap();
    wait_for_gc(|| suite.engines.kv.get_gc_safe_point(1).into_inner() == 20);
    // The old polling tick only refreshes metrics while Watch is healthy.
    suite.assert_gc_tick_does_not_poll(&pd);
    stream
        .unbounded_send(Ok(vec![watch_upsert(2, 30)]))
        .unwrap();
    wait_for_gc(|| suite.engines.kv.get_gc_safe_point(2).into_inner() == 30);
    assert_eq!(suite.engines.kv.get_gc_safe_point(1).into_inner(), 20);
    assert_eq!(pd.watch_calls.load(Ordering::SeqCst), 1);
    drop(suite);
    wait_for_gc(|| stream.is_closed());
}

#[test]
fn test_gc_watch_reconnect_discards_absent_scopes_without_falling_back() {
    let pd = Arc::new(WatchPdClient::new());
    let first = pd.stream();
    let next = pd.stream();
    let suite = TestPdRunnerSuite::with_config(
        pd.clone(),
        Config {
            enable_watch_gc_states: true,
            ..Config::default()
        },
    );
    let engine = &suite.engines.kv;

    // Initial state is split: null does not determine default's GC mode.
    first
        .unbounded_send(Ok(vec![
            watch_upsert(NULL_KEYSPACE_ID, 90),
            watch_upsert(1, 20),
        ]))
        .unwrap();
    wait_for_gc(|| engine.get_gc_safe_point(1).into_inner() == 20);
    assert_eq!(
        engine.get_gc_safe_point(DEFAULT_KEYSPACE_ID).into_inner(),
        0
    );
    first
        .unbounded_send(Ok(vec![watch_upsert(DEFAULT_KEYSPACE_ID, 10)]))
        .unwrap();
    wait_for_gc(|| engine.get_gc_safe_point(DEFAULT_KEYSPACE_ID).into_inner() == 10);

    // EOF and a new stream handle retain history until the first valid response.
    drop(first);
    wait_for_gc(|| pd.watch_calls.load(Ordering::SeqCst) == 2);
    assert_eq!(engine.get_gc_safe_point(1).into_inner(), 20);
    assert_eq!(
        engine.get_gc_safe_point(DEFAULT_KEYSPACE_ID).into_inner(),
        10
    );
    next.unbounded_send(Ok(vec![watch_upsert(NULL_KEYSPACE_ID, 100)]))
        .unwrap();
    wait_for_gc(|| engine.get_gc_safe_point(NULL_KEYSPACE_ID).into_inner() == 100);
    assert_eq!(engine.get_gc_safe_point(1).into_inner(), 0);
    assert_eq!(
        engine.get_gc_safe_point(DEFAULT_KEYSPACE_ID).into_inner(),
        0
    );

    // Default remains conservative during split reinitialization, then recovers.
    next.unbounded_send(Ok(vec![watch_upsert(DEFAULT_KEYSPACE_ID, 10)]))
        .unwrap();
    wait_for_gc(|| engine.get_gc_safe_point(DEFAULT_KEYSPACE_ID).into_inner() == 10);
    suite.assert_gc_tick_does_not_poll(&pd);
}

#[test]
fn test_gc_watch_empty_first_response_clears_retained_cache() {
    let pd = Arc::new(WatchPdClient::new());
    let first = pd.stream();
    let invalid = pd.stream();
    let empty = pd.stream();
    let suite = TestPdRunnerSuite::with_config(
        pd.clone(),
        Config {
            enable_watch_gc_states: true,
            ..Config::default()
        },
    );
    let engine = &suite.engines.kv;
    first.unbounded_send(Ok(vec![watch_upsert(1, 20)])).unwrap();
    wait_for_gc(|| engine.get_gc_safe_point(1).into_inner() == 20);
    drop(first);
    wait_for_gc(|| pd.watch_calls.load(Ordering::SeqCst) == 2);
    assert_eq!(engine.get_gc_safe_point(1).into_inner(), 20);
    invalid.unbounded_send(Err(Error::Incompatible)).unwrap();
    wait_for_gc(|| pd.watch_calls.load(Ordering::SeqCst) == 3);
    assert_eq!(engine.get_gc_safe_point(1).into_inner(), 20);

    // A valid empty initialization accepts the subscription and removes history.
    empty.unbounded_send(Ok(vec![])).unwrap();
    wait_for_gc(|| engine.gc_states_cache_len() == 0);
    empty.unbounded_send(Ok(vec![watch_upsert(2, 30)])).unwrap();
    wait_for_gc(|| engine.get_gc_safe_point(2).into_inner() == 30);
    assert_eq!(pd.watch_calls.load(Ordering::SeqCst), 3);
    assert_eq!(pd.poll_calls.load(Ordering::SeqCst), 0);
}

#[test]
fn test_gc_watch_failures_keep_backoff_across_acceptance() {
    let pd = Arc::new(WatchPdClient::new());
    let before_acceptance = pd.stream();
    let short_accepted = pd.stream();
    let after_acceptance = pd.stream();
    let recovered = pd.stream();
    let suite = TestPdRunnerSuite::with_config(
        pd.clone(),
        Config {
            enable_watch_gc_states: true,
            ..Config::default()
        },
    );
    before_acceptance
        .unbounded_send(Err(Error::Incompatible))
        .unwrap();
    wait_for_gc(|| pd.watch_calls.load(Ordering::SeqCst) == 2);
    short_accepted
        .unbounded_send(Ok(vec![watch_upsert(1, 20)]))
        .unwrap();
    wait_for_gc(|| suite.engines.kv.get_gc_safe_point(1).into_inner() == 20);
    drop(short_accepted);
    wait_for_gc(|| pd.watch_calls.load(Ordering::SeqCst) == 3);

    // This third failure includes history from before and after acceptance.
    // Resetting at either boundary would retry sooner than the 64 ms minimum.
    let failed_at = std::time::Instant::now();
    after_acceptance
        .unbounded_send(Err(Error::Incompatible))
        .unwrap();
    wait_for_gc(|| pd.watch_calls.load(Ordering::SeqCst) == 4);
    assert!(failed_at.elapsed() >= Duration::from_millis(64));
    assert_eq!(suite.engines.kv.get_gc_safe_point(1).into_inner(), 20);
    recovered
        .unbounded_send(Ok(vec![watch_upsert(1, 30)]))
        .unwrap();
    wait_for_gc(|| suite.engines.kv.get_gc_safe_point(1).into_inner() == 30);
}

#[test]
fn test_gc_watch_failures_retry_without_polling() {
    for stage in [
        "call",
        "first",
        "first_eof",
        "accepted",
        "accepted_unsupported",
        "accepted_eof",
    ] {
        let pd = Arc::new(WatchPdClient::new());
        pd.poll_supported.store(false, Ordering::SeqCst);
        let first = if stage == "call" {
            pd.watch_results
                .lock()
                .unwrap()
                .push_back(Err(Error::Incompatible));
            None
        } else {
            Some(pd.stream())
        };
        let recovered = pd.stream();
        let suite = TestPdRunnerSuite::with_config_and_legacy(
            pd.clone(),
            Config {
                enable_watch_gc_states: true,
                ..Config::default()
            },
            true,
        );
        if let Some(first) = first {
            if stage.starts_with("accepted") {
                first.unbounded_send(Ok(vec![watch_upsert(1, 20)])).unwrap();
                wait_for_gc(|| suite.engines.kv.get_gc_safe_point(1).into_inner() == 20);
            }
            if !stage.ends_with("eof") {
                let code = if matches!(stage, "first" | "accepted_unsupported") {
                    grpcio::RpcStatusCode::UNIMPLEMENTED
                } else {
                    grpcio::RpcStatusCode::RESOURCE_EXHAUSTED
                };
                first
                    .unbounded_send(Err(Error::Grpc(grpcio::Error::RpcFailure(
                        grpcio::RpcStatus::new(code),
                    ))))
                    .unwrap();
            }
            drop(first);
        }
        wait_for_gc(|| pd.watch_calls.load(Ordering::SeqCst) == 2);
        assert_eq!(
            suite.engines.kv.get_gc_safe_point(1).into_inner(),
            if stage.starts_with("accepted") { 20 } else { 0 }
        );
        suite.assert_gc_tick_does_not_poll(&pd);
        recovered
            .unbounded_send(Ok(vec![watch_upsert(1, 30)]))
            .unwrap();
        wait_for_gc(|| suite.engines.kv.get_gc_safe_point(1).into_inner() == 30);
    }
}

#[test]
fn test_gc_watch_disabled_retains_get_all_and_legacy_fallback() {
    for enable_safe_point_v2 in [false, true] {
        let pd = Arc::new(WatchPdClient::new());
        let suite = TestPdRunnerSuite::with_config_and_legacy(
            pd.clone(),
            Config::default(),
            enable_safe_point_v2,
        );
        suite
            .pd_worker
            .scheduler()
            .schedule(PdTask::UpdateGcSafePoint)
            .unwrap();
        wait_for_gc(|| suite.engines.kv.get_gc_safe_point(1).into_inner() == 10);
        assert_eq!(pd.poll_calls.load(Ordering::SeqCst), 1);

        // Only explicit unsupported GetAll selects the original legacy path.
        pd.poll_supported.store(false, Ordering::SeqCst);
        suite
            .pd_worker
            .scheduler()
            .schedule(PdTask::UpdateGcSafePoint)
            .unwrap();
        wait_for_gc(|| suite.engines.kv.fallback_to_legacy_gc_api());
        pd.point.store(20, Ordering::SeqCst);
        suite
            .pd_worker
            .scheduler()
            .schedule(PdTask::UpdateGcSafePoint)
            .unwrap();
        wait_for_gc(|| {
            suite
                .engines
                .kv
                .get_gc_safe_point(NULL_KEYSPACE_ID)
                .into_inner()
                == 20
        });
        if enable_safe_point_v2 {
            wait_for_gc(|| pd.legacy_watch_calls.load(Ordering::SeqCst) == 1);
        } else {
            assert_eq!(pd.legacy_watch_calls.load(Ordering::SeqCst), 0);
        }
        assert_eq!(pd.poll_calls.load(Ordering::SeqCst), 2);
        assert!(pd.legacy_calls.load(Ordering::SeqCst) > 0);
        assert_eq!(pd.watch_calls.load(Ordering::SeqCst), 0);
    }
}

#[test]
fn test_pd_runner_ignores_late_stats_after_destroy_until_recreated() {
    use kvproto::pdpb::QueryKind;
    use pd_client::BucketMeta;
    use raft::StateRole;
    use raftstore::store::{FlowStatistics, ReadStats, WriteStats};
    use resource_metering::{RawRecord, RawRecords, TagInfos};
    use tikv_util::worker::Runnable;

    let pd = Arc::new(WatchPdClient::new());
    let rf_store_cfg = Config::default();
    let (peer_sender, _) = crate::raft_router_peer_channel(0);
    let (store_sender, _) = tikv_util::mpsc::unbounded();
    let router = RaftRouter::new(peer_sender, store_sender);
    let pd_worker = tikv_util::worker::LazyWorker::new("pd-worker-late-stats");
    let background_worker = tikv_util::worker::Worker::new("test-bg-late-stats");
    let yatp_pool = yatp::Builder::new("test-pool-late-stats")
        .max_thread_count(1)
        .build_future_pool();
    let (engines, _temp_dir) =
        super::new_test_engines_with_options(&super::initial_region(1, 1, 1), |_| {});
    let cold_region_cfg_tracker =
        Arc::new(tikv_util::config::VersionTrack::new(rf_store_cfg.clone()))
            .tracker("test-pd-cold-region".to_owned());
    let mut pd_runner = PdRunner::new(
        &rf_store_cfg,
        cold_region_cfg_tracker,
        1,
        pd,
        router,
        Arc::default(),
        pd_worker.scheduler(),
        AutoSplitController::new(SplitConfigManager::default(), 1, 1, None),
        CollectorRegHandle::new_for_test(),
        ConcurrencyManager::new(1.into()),
        yatp_pool.remote().clone(),
        background_worker.remote(),
        engines.kv.clone(),
        CpuUtilCollector::new("test-pd-".into()),
        TransferLeaderLimiter::new(resource_control::Config::default()),
        rf_store_cfg.skip_storage_size_metrics_threshold.0,
        false,
        HealthController::new(),
    );

    let make_read_stats = |region_id: u64| {
        let mut read_stats = ReadStats::default();
        let mut bucket = BucketMeta::default();
        bucket.region_id = region_id;
        bucket.version = 1;
        bucket.keys = vec![vec![], vec![]];
        let bucket = Arc::new(bucket);
        let flow = FlowStatistics {
            read_keys: 5,
            read_bytes: 128,
        };
        read_stats.add_flow(
            region_id,
            Some(&bucket),
            Some(b""),
            Some(b""),
            &flow,
            &FlowStatistics::default(),
        );
        read_stats.add_query_count(region_id, QueryKind::Get, 1);
        read_stats
    };
    let make_write_stats = |region_id: u64| {
        let mut write_stats = WriteStats::default();
        write_stats.add_query_num(region_id, QueryKind::Commit);
        write_stats
    };
    let make_cpu_records = |region_id: u64| {
        let mut raw_records = RawRecords::default();
        raw_records.records.insert(
            Arc::new(TagInfos::new(1, region_id, 10, vec![], Arc::default())),
            RawRecord {
                cpu_time: 25,
                unified_read_cpu_time: 25,
                ..Default::default()
            },
        );
        Arc::new(raw_records)
    };

    // Stats arriving before any Heartbeat or DestroyPeer are accepted.
    pd_runner.run(PdTask::ReadStats {
        read_stats: make_read_stats(42),
    });
    pd_runner.run(PdTask::WriteStats {
        write_stats: make_write_stats(42),
    });
    pd_runner.run(PdTask::RegionCpuRecords(make_cpu_records(42)));
    assert!(pd_runner.has_region_peer_stat(42));
    assert!(pd_runner.has_region_bucket(42));
    assert!(pd_runner.has_region_cpu_record(42));

    // Destroying region 42 clears its entries, and late stats must not resurrect
    // them.
    pd_runner.run(PdTask::DestroyPeer {
        region_id: 42,
        keyspace_id: None,
    });
    assert!(!pd_runner.has_region_peer_stat(42));
    assert!(!pd_runner.has_region_bucket(42));
    assert!(!pd_runner.has_region_cpu_record(42));

    pd_runner.run(PdTask::ReadStats {
        read_stats: make_read_stats(42),
    });
    pd_runner.run(PdTask::WriteStats {
        write_stats: make_write_stats(42),
    });
    pd_runner.run(PdTask::RegionCpuRecords(make_cpu_records(42)));
    assert!(!pd_runner.has_region_peer_stat(42));
    assert!(!pd_runner.has_region_bucket(42));
    assert!(!pd_runner.has_region_cpu_record(42));

    // Legitimate peer re-creation (e.g. RoleChanged / Heartbeat) clears the
    // tombstone.
    pd_runner.run(PdTask::RoleChanged {
        region_id: 42,
        keyspace_id: None,
        role: StateRole::Follower,
    });
    pd_runner.run(PdTask::ReadStats {
        read_stats: make_read_stats(42),
    });
    pd_runner.run(PdTask::RegionCpuRecords(make_cpu_records(42)));
    assert!(pd_runner.has_region_peer_stat(42));
    assert!(pd_runner.has_region_bucket(42));
    assert!(pd_runner.has_region_cpu_record(42));

    // A Follower replica whose kvengine shard exists (region 1) also clears its
    // tombstone on Stale/Replica Read stats before any Heartbeat arrives.
    pd_runner.run(PdTask::DestroyPeer {
        region_id: 1,
        keyspace_id: None,
    });
    assert!(engines.kv.get_shard(1).is_some());
    pd_runner.run(PdTask::ReadStats {
        read_stats: make_read_stats(1),
    });
    assert!(pd_runner.has_region_peer_stat(1));
    assert!(pd_runner.has_region_bucket(1));

    pd_runner.shutdown();
    background_worker.stop();
}
