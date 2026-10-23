// Copyright 2026 PingCAP, Inc.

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
    store::{
        Config, CpuUtilCollector, Engines, PdRunner, PdTask, tests::new_test_engines,
        worker::AutoSplitController,
    },
};

struct TestPdRunnerSuite {
    pd_worker: tikv_util::worker::LazyWorker<PdTask>,
    background_worker: tikv_util::worker::Worker,
    engines: Engines,
    _pool: yatp::ThreadPool<future::TaskCell>,
    _temp_dir: TempDir,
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

        let yatp_pool = yatp::Builder::new("test-pool")
            .max_thread_count(2)
            .build_future_pool();

        let (engine, temp_dir) = new_test_engines();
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
            _pool: yatp_pool,
            background_worker,
            pd_worker,
        }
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
    poll_results: std::sync::Mutex<std::collections::VecDeque<PdFuture<ClusterGcStates>>>,
    watch_calls: AtomicUsize,
    poll_calls: AtomicUsize,
    legacy_calls: AtomicUsize,
    legacy_watch_calls: AtomicUsize,
    legacy_watch_entered: AtomicUsize,
    legacy_watch_exits: AtomicUsize,
    legacy_block: Arc<(std::sync::Mutex<bool>, std::sync::Condvar)>,
    poll_supported: std::sync::atomic::AtomicBool,
    point: std::sync::atomic::AtomicU64,
}

impl WatchPdClient {
    fn new() -> Self {
        Self {
            watch_results: Default::default(),
            poll_results: Default::default(),
            watch_calls: AtomicUsize::new(0),
            poll_calls: AtomicUsize::new(0),
            legacy_calls: AtomicUsize::new(0),
            legacy_watch_calls: AtomicUsize::new(0),
            legacy_watch_entered: AtomicUsize::new(0),
            legacy_watch_exits: AtomicUsize::new(0),
            legacy_block: Arc::new((std::sync::Mutex::new(true), std::sync::Condvar::new())),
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
        if let Some(result) = self.poll_results.lock().unwrap().pop_front() {
            return result;
        }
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
        tikv_util::defer!({
            self.legacy_watch_exits.fetch_add(1, Ordering::SeqCst);
        });
        // Real legacy sync_request drives reconnect with this executor internally.
        futures::executor::block_on(async {});
        self.legacy_watch_entered.fetch_add(1, Ordering::SeqCst);
        {
            let (lock, wake) = &*self.legacy_block;
            let mut released = lock.lock().unwrap();
            while !*released {
                released = wake.wait(released).unwrap();
            }
        }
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
fn test_gc_watch_is_opt_in_and_streams_without_polling() {
    let pd = Arc::new(WatchPdClient::new());
    let suite = TestPdRunnerSuite::with_pd_client(pd.clone());
    suite
        .pd_worker
        .scheduler()
        .schedule(PdTask::UpdateGcSafePoint)
        .unwrap();
    wait_for_gc(|| suite.engines.kv.get_gc_safe_point(1).into_inner() == 10);
    assert_eq!(pd.watch_calls.load(Ordering::SeqCst), 0);
    drop(suite);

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
    // Multiple old polling ticks only refresh metrics while Watch is healthy.
    for _ in 0..5 {
        suite
            .pd_worker
            .scheduler()
            .schedule(PdTask::UpdateGcSafePoint)
            .unwrap();
    }
    stream
        .unbounded_send(Ok(vec![watch_upsert(2, 30)]))
        .unwrap();
    wait_for_gc(|| suite.engines.kv.get_gc_safe_point(2).into_inner() == 30);
    assert_eq!(suite.engines.kv.get_gc_safe_point(1).into_inner(), 20);
    assert_eq!(pd.poll_calls.load(Ordering::SeqCst), 0);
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
    first.unbounded_send(Ok(vec![watch_upsert(1, 20)])).unwrap();
    wait_for_gc(|| suite.engines.kv.get_gc_safe_point(1).into_inner() == 20);
    first
        .unbounded_send(Err(Error::Grpc(grpcio::Error::RpcFailure(
            grpcio::RpcStatus::new(grpcio::RpcStatusCode::RESOURCE_EXHAUSTED),
        ))))
        .unwrap();
    wait_for_gc(|| pd.watch_calls.load(Ordering::SeqCst) == 2);
    // Keep the old safe point during backoff and while the new first batch waits.
    assert_eq!(suite.engines.kv.get_gc_safe_point(1).into_inner(), 20);
    next.unbounded_send(Ok(vec![watch_upsert(2, 30)])).unwrap();
    wait_for_gc(|| suite.engines.kv.get_gc_safe_point(2).into_inner() == 30);
    assert_eq!(suite.engines.kv.get_gc_safe_point(1).into_inner(), 0);
    next.unbounded_send(Ok(vec![txn_types::GcStateChange::Removed(2)]))
        .unwrap();
    wait_for_gc(|| suite.engines.kv.get_gc_safe_point(2).into_inner() == 0);
    assert_eq!(pd.poll_calls.load(Ordering::SeqCst), 0);
    let after_eof = pd.stream();
    drop(next);
    after_eof
        .unbounded_send(Ok(vec![watch_upsert(3, 50)]))
        .unwrap();
    wait_for_gc(|| suite.engines.kv.get_gc_safe_point(3).into_inner() == 50);
    assert_eq!(pd.poll_calls.load(Ordering::SeqCst), 0);
    drop(suite);
    wait_for_gc(|| after_eof.is_closed());
}

#[test]
fn test_gc_watch_short_lived_streams_increase_reconnect_backoff() {
    let pd = Arc::new(WatchPdClient::new());
    let streams: Vec<_> = (0..4).map(|_| pd.stream()).collect();
    let _last_stream = pd.stream();
    let suite = TestPdRunnerSuite::with_config(
        pd.clone(),
        Config {
            enable_watch_gc_states: true,
            ..Config::default()
        },
    );

    // Accept each initial response, then disconnect before the watch is stable.
    for (index, stream) in streams.into_iter().enumerate() {
        let point = index as u64 + 1;
        stream
            .unbounded_send(Ok(vec![watch_upsert(1, point)]))
            .unwrap();
        wait_for_gc(|| suite.engines.kv.get_gc_safe_point(1).into_inner() == point);
        let disconnected_at = std::time::Instant::now();
        drop(stream);
        wait_for_gc(|| pd.watch_calls.load(Ordering::SeqCst) == index + 2);
        // The test base is 10 ms; each failure doubles it, with at most 20% jitter.
        assert!(
            disconnected_at.elapsed() >= Duration::from_millis(16 << index),
            "short-lived watch {} reset the reconnect backoff",
            index + 1,
        );
    }
    assert_eq!(pd.poll_calls.load(Ordering::SeqCst), 0);
}

#[test]
fn test_gc_watch_default_waits_for_split_initial_and_reconnect_responses() {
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

    // Null's response cannot determine default's independently managed boundary.
    first
        .unbounded_send(Ok(vec![watch_upsert(NULL_KEYSPACE_ID, 90)]))
        .unwrap();
    wait_for_gc(|| engine.get_gc_safe_point(NULL_KEYSPACE_ID).into_inner() == 90);
    assert_eq!(
        engine.get_gc_safe_point(DEFAULT_KEYSPACE_ID).into_inner(),
        0
    );
    first
        .unbounded_send(Ok(vec![watch_upsert(DEFAULT_KEYSPACE_ID, 10)]))
        .unwrap();
    wait_for_gc(|| engine.get_gc_safe_point(DEFAULT_KEYSPACE_ID).into_inner() == 10);

    // Keep the old view until the new subscription has a valid first response.
    drop(first);
    wait_for_gc(|| pd.watch_calls.load(Ordering::SeqCst) == 2);
    assert_eq!(
        engine.get_gc_safe_point(DEFAULT_KEYSPACE_ID).into_inner(),
        10
    );
    next.unbounded_send(Ok(vec![watch_upsert(NULL_KEYSPACE_ID, 100)]))
        .unwrap();
    wait_for_gc(|| engine.get_gc_safe_point(NULL_KEYSPACE_ID).into_inner() == 100);
    assert_eq!(
        engine.get_gc_safe_point(DEFAULT_KEYSPACE_ID).into_inner(),
        0
    );
    next.unbounded_send(Ok(vec![watch_upsert(DEFAULT_KEYSPACE_ID, 10)]))
        .unwrap();
    wait_for_gc(|| engine.get_gc_safe_point(DEFAULT_KEYSPACE_ID).into_inner() == 10);

    // Removal leaves default unknown even as subsequent null updates arrive.
    next.unbounded_send(Ok(vec![
        txn_types::GcStateChange::Removed(DEFAULT_KEYSPACE_ID),
        watch_upsert(NULL_KEYSPACE_ID, 110),
    ]))
    .unwrap();
    wait_for_gc(|| engine.get_gc_safe_point(NULL_KEYSPACE_ID).into_inner() == 110);
    assert_eq!(
        engine.get_gc_safe_point(DEFAULT_KEYSPACE_ID).into_inner(),
        0
    );
    assert_eq!(pd.poll_calls.load(Ordering::SeqCst), 0);
}

#[test]
fn test_gc_watch_capability_probe_keeps_polling_until_valid_response() {
    let pd = Arc::new(WatchPdClient::new());
    let first = pd.stream();
    first.unbounded_send(Err(Error::Incompatible)).unwrap();
    let suite = TestPdRunnerSuite::with_config(
        pd.clone(),
        Config {
            enable_watch_gc_states: true,
            ..Config::default()
        },
    );
    wait_for_gc(|| suite.engines.kv.get_gc_safe_point(1).into_inner() == 10);
    let probe = pd.stream();
    wait_for_gc(|| pd.watch_calls.load(Ordering::SeqCst) >= 2);
    pd.point.store(20, Ordering::SeqCst);
    suite
        .pd_worker
        .scheduler()
        .schedule(PdTask::UpdateGcSafePoint)
        .unwrap();
    wait_for_gc(|| suite.engines.kv.get_gc_safe_point(1).into_inner() == 20);
    probe.unbounded_send(Ok(vec![watch_upsert(2, 30)])).unwrap();
    wait_for_gc(|| suite.engines.kv.get_gc_safe_point(2).into_inner() == 30);
    assert_eq!(suite.engines.kv.get_gc_safe_point(1).into_inner(), 0);
    let polls = pd.poll_calls.load(Ordering::SeqCst);
    suite
        .pd_worker
        .scheduler()
        .schedule(PdTask::UpdateGcSafePoint)
        .unwrap();
    probe.unbounded_send(Ok(vec![watch_upsert(2, 40)])).unwrap();
    wait_for_gc(|| suite.engines.kv.get_gc_safe_point(2).into_inner() == 40);
    assert_eq!(pd.poll_calls.load(Ordering::SeqCst), polls);
}

#[test]
fn test_gc_watch_falls_back_to_legacy_and_recovers() {
    let pd = Arc::new(WatchPdClient::new());
    pd.poll_supported.store(false, Ordering::SeqCst);
    let suite = TestPdRunnerSuite::with_config(
        pd.clone(),
        Config {
            enable_watch_gc_states: true,
            ..Config::default()
        },
    );
    wait_for_gc(|| {
        suite
            .engines
            .kv
            .get_gc_safe_point(NULL_KEYSPACE_ID)
            .into_inner()
            == 10
    });
    assert!(suite.engines.kv.fallback_to_legacy_gc_api());
    assert!(pd.poll_calls.load(Ordering::SeqCst) > 0);
    assert!(pd.legacy_calls.load(Ordering::SeqCst) > 0);
    let probe = pd.stream();
    probe.unbounded_send(Ok(vec![watch_upsert(1, 30)])).unwrap();
    wait_for_gc(|| suite.engines.kv.get_gc_safe_point(1).into_inner() == 30);
    assert!(!suite.engines.kv.fallback_to_legacy_gc_api());
    assert_eq!(
        suite
            .engines
            .kv
            .get_gc_safe_point(NULL_KEYSPACE_ID)
            .into_inner(),
        0
    );
}

#[test]
fn test_gc_watch_takeover_cancels_delayed_polling_response() {
    let pd = Arc::new(WatchPdClient::new());
    let snapshot = |point: u64| {
        let now = Instant::now();
        ClusterGcStates::new(
            HashMap::from_iter([(
                NULL_KEYSPACE_ID,
                GcState::new(
                    NULL_KEYSPACE_ID,
                    false,
                    point.into(),
                    point.into(),
                    vec![],
                    now,
                ),
            )]),
            now,
        )
    };
    let initial = snapshot(90);
    pd.poll_results
        .lock()
        .unwrap()
        .push_back(Box::pin(async move { Ok(initial) }));
    let suite = TestPdRunnerSuite::with_config(
        pd.clone(),
        Config {
            enable_watch_gc_states: true,
            ..Config::default()
        },
    );
    let engine = &suite.engines.kv;
    wait_for_gc(|| engine.get_gc_safe_point(NULL_KEYSPACE_ID).into_inner() == 90);
    assert_eq!(
        engine.get_gc_safe_point(DEFAULT_KEYSPACE_ID).into_inner(),
        90
    );

    // Leave a newer complete snapshot pending while probing Watch capability.
    let (delayed, receive) = futures::channel::oneshot::channel::<ClusterGcStates>();
    pd.poll_results
        .lock()
        .unwrap()
        .push_back(Box::pin(async move { Ok(receive.await.unwrap()) }));
    suite
        .pd_worker
        .scheduler()
        .schedule(PdTask::UpdateGcSafePoint)
        .unwrap();
    wait_for_gc(|| pd.poll_calls.load(Ordering::SeqCst) >= 2);
    let probe = pd.stream();
    assert_eq!(
        engine.get_gc_safe_point(DEFAULT_KEYSPACE_ID).into_inner(),
        90
    );

    // The first null-only response switches both the map and its read policy.
    probe
        .unbounded_send(Ok(vec![watch_upsert(NULL_KEYSPACE_ID, 100)]))
        .unwrap();
    wait_for_gc(|| engine.get_gc_safe_point(NULL_KEYSPACE_ID).into_inner() == 100);
    assert_eq!(
        engine.get_gc_safe_point(DEFAULT_KEYSPACE_ID).into_inner(),
        0
    );
    assert!(
        delayed.send(snapshot(200)).is_err(),
        "takeover must drop pending polling"
    );
    // A later response is a processing barrier after the obsolete poll is released.
    probe.unbounded_send(Ok(vec![watch_upsert(2, 30)])).unwrap();
    wait_for_gc(|| engine.get_gc_safe_point(2).into_inner() == 30);
    assert_eq!(engine.get_gc_safe_point(NULL_KEYSPACE_ID).into_inner(), 100);
    assert_eq!(
        engine.get_gc_safe_point(DEFAULT_KEYSPACE_ID).into_inner(),
        0
    );
    probe
        .unbounded_send(Ok(vec![watch_upsert(DEFAULT_KEYSPACE_ID, 10)]))
        .unwrap();
    wait_for_gc(|| engine.get_gc_safe_point(DEFAULT_KEYSPACE_ID).into_inner() == 10);
}

#[test]
fn test_gc_watch_polling_transient_failure_does_not_select_legacy() {
    let pd = Arc::new(WatchPdClient::new());
    let suite = TestPdRunnerSuite::with_config(
        pd.clone(),
        Config {
            enable_watch_gc_states: true,
            ..Config::default()
        },
    );
    wait_for_gc(|| suite.engines.kv.get_gc_safe_point(1).into_inner() == 10);
    pd.poll_results.lock().unwrap().push_back(Box::pin(async {
        Err(Error::Grpc(grpcio::Error::RpcFailure(
            grpcio::RpcStatus::new(grpcio::RpcStatusCode::UNAVAILABLE),
        )))
    }));
    pd.point.store(20, Ordering::SeqCst);
    wait_for_gc(|| {
        suite
            .pd_worker
            .scheduler()
            .schedule(PdTask::UpdateGcSafePoint)
            .unwrap();
        suite.engines.kv.get_gc_safe_point(1).into_inner() == 20
    });
    assert_eq!(pd.legacy_calls.load(Ordering::SeqCst), 0);
    assert!(!suite.engines.kv.fallback_to_legacy_gc_api());
}

#[test]
fn test_gc_watch_blocked_legacy_watcher_cannot_block_takeover_or_shutdown() {
    let pd = Arc::new(WatchPdClient::new());
    pd.poll_supported.store(false, Ordering::SeqCst);
    *pd.legacy_block.0.lock().unwrap() = false;
    // Always release the mock's synchronous wait, including assertion unwinding.
    let release = pd.legacy_block.clone();
    tikv_util::defer!({
        *release.0.lock().unwrap() = true;
        release.1.notify_all();
    });
    let suite = TestPdRunnerSuite::with_config_and_legacy(
        pd.clone(),
        Config {
            enable_watch_gc_states: true,
            ..Config::default()
        },
        true,
    );
    wait_for_gc(|| pd.legacy_watch_entered.load(Ordering::SeqCst) == 1);
    let probe = pd.stream();
    probe.unbounded_send(Ok(vec![watch_upsert(1, 30)])).unwrap();
    let deadline = std::time::Instant::now() + Duration::from_millis(500);
    while suite.engines.kv.get_gc_safe_point(1).into_inner() != 30
        && std::time::Instant::now() < deadline
    {
        std::thread::sleep(Duration::from_millis(5));
    }
    let took_over = suite.engines.kv.get_gc_safe_point(1).into_inner() == 30;
    if !took_over {
        // Release before assertion unwinding so the pre-fix owner can shut down.
        *pd.legacy_block.0.lock().unwrap() = true;
        pd.legacy_block.1.notify_all();
    }
    assert!(took_over, "blocked legacy RPC stalled Watch takeover");
    let stopped = std::time::Instant::now();
    drop(suite);
    assert!(stopped.elapsed() < Duration::from_secs(1));
    wait_for_gc(|| probe.is_closed());
    *pd.legacy_block.0.lock().unwrap() = true;
    pd.legacy_block.1.notify_all();
    wait_for_gc(|| pd.legacy_watch_exits.load(Ordering::SeqCst) == 1);
}
