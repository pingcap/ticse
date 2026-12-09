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
use pd_client::{Error, PdClient, PdFuture, keyspace::init_keyspace_manager};
use raftstore::store::SplitConfigManager;
use resource_control::TransferLeaderLimiter;
use resource_metering::CollectorRegHandle;
use security::GetSecurityManager;
use tempfile::TempDir;
use test_pd_client::TestPdClient;
use tikv_util::{box_err, time::Instant};
use tokio::sync::Mutex;
use txn_types::{ClusterGcStates, DEFAULT_KEYSPACE_ID, GcState, NULL_KEYSPACE_ID};
use yatp::task::future;

use super::GC_SAFE_POINT_METRICS_TEST_LOCK;
use crate::{
    RaftRouter,
    store::{
        Config, CpuUtilCollector, Engines, PdRunner, PdTask, SplitValidator,
        worker::AutoSplitController,
    },
};

struct TestPdRunnerSuite {
    pd_worker: tikv_util::worker::LazyWorker<PdTask>,
    background_worker: tikv_util::worker::Worker,
    engines: Engines,
    split_validator: SplitValidator,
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
        let (mut suite, pd_runner) = Self::build(pd_client, rf_store_cfg, enable_safe_point_v2);
        suite.pd_worker.start(pd_runner);
        suite
    }

    fn build(
        pd_client: Arc<dyn PdClient>,
        rf_store_cfg: Config,
        enable_safe_point_v2: bool,
    ) -> (Self, PdRunner) {
        // GC metrics resolve keyspace names even without storage-size data.
        init_keyspace_manager(
            Arc::new(TestPdClient::new(1, false)),
            &pd_client::Config::default(),
        );

        let (peer_sender, _) = crate::raft_router_peer_channel(0);
        let (store_sender, _) = tikv_util::mpsc::unbounded();
        let router = RaftRouter::new(peer_sender, store_sender);

        let pd_worker = tikv_util::worker::LazyWorker::new("pd-worker");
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
        let split_validator = SplitValidator::new();
        let pd_runner = PdRunner::new(
            &rf_store_cfg,
            cold_region_cfg_tracker,
            1,
            pd_client,
            router,
            Arc::default(),
            Arc::default(),
            split_validator.clone(),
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

        let suite = Self {
            _temp_dir: temp_dir,
            engines: engine,
            split_validator,
            pool: yatp_pool,
            idle_notification,
            background_worker,
            pd_worker,
        };
        (suite, pd_runner)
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
    let _guard = GC_SAFE_POINT_METRICS_TEST_LOCK.lock().unwrap();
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

type HeartbeatHandler = Box<dyn Fn(RegionHeartbeatResponse) + Send>;

struct WatchPdClient {
    heartbeat_handler_tx: Option<std::sync::mpsc::Sender<HeartbeatHandler>>,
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
            heartbeat_handler_tx: None,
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
    fn get_store(&self, store_id: u64) -> pd_client::Result<kvproto::metapb::Store> {
        let mut store = kvproto::metapb::Store::default();
        store.set_id(store_id);
        Ok(store)
    }
    fn handle_region_heartbeat_response(&self, _: u64, handler: HeartbeatHandler) -> PdFuture<()> {
        if let Some(tx) = &self.heartbeat_handler_tx {
            tx.send(handler).unwrap();
        }
        Box::pin(async { Ok(()) })
    }
    fn region_heartbeat(
        &self,
        _term: u64,
        _region: kvproto::metapb::Region,
        _leader: kvproto::metapb::Peer,
        _region_stat: pd_client::RegionStat,
        _replication_status: Option<kvproto::replication_modepb::RegionReplicationStatus>,
        _bucket_meta: Option<kvproto::metapb::BucketMeta>,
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

#[test]
fn test_change_split_updates_shared_split_validator() {
    let (handler_tx, handler_rx) = std::sync::mpsc::channel();
    let suite = TestPdRunnerSuite::with_pd_client(Arc::new(WatchPdClient {
        heartbeat_handler_tx: Some(handler_tx),
        ..WatchPdClient::new()
    }));
    let region_id = 1;
    suite
        .pd_worker
        .scheduler()
        .schedule(PdTask::DestroyPeer {
            region_id,
            keyspace_id: None,
        })
        .unwrap();
    let handler = handler_rx.recv_timeout(Duration::from_secs(3)).unwrap();
    for enabled in [false, true] {
        let mut response = RegionHeartbeatResponse::default();
        response.set_region_id(region_id);
        response.mut_change_split().set_auto_split_enabled(enabled);
        handler(response);
        assert_eq!(suite.split_validator.is_disabled(region_id), !enabled);
    }
}

#[test]
fn test_pd_change_split_disable_suppresses_half_split_key_range() {
    tikv_util::thread_group::set_properties(Some(
        tikv_util::thread_group::GroupProperties::default(),
    ));
    let _metric_guard = crate::store::LOAD_SPLIT_METRIC_TEST_MUTEX
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    let (handler_tx, handler_rx) = std::sync::mpsc::channel();
    let suite = TestPdRunnerSuite::with_pd_client(Arc::new(WatchPdClient {
        heartbeat_handler_tx: Some(handler_tx),
        ..WatchPdClient::new()
    }));
    let region_id = 1;
    suite
        .pd_worker
        .scheduler()
        .schedule(PdTask::DestroyPeer {
            region_id,
            keyspace_id: None,
        })
        .unwrap();
    let handler = handler_rx.recv_timeout(Duration::from_secs(3)).unwrap();

    // PD turns off automatic splitting for the region.
    let mut response = RegionHeartbeatResponse::default();
    response.set_region_id(region_id);
    response.mut_change_split().set_auto_split_enabled(false);
    handler(response);
    assert!(suite.split_validator.is_disabled(region_id));

    // A peer FSM sharing that validator rejects the half-split range before any
    // split work is scheduled.
    let (pd_scheduler, _pd_tasks) = tikv_util::worker::dummy_scheduler();
    let (engines, _temp_dir) = super::new_test_engines();
    let region = crate::store::initial_region(1, region_id, 1);
    let mut fsm = super::new_test_peer_fsm(engines.clone(), &region).unwrap();
    let mut ctx = super::new_test_raft_ctx(engines, Some(pd_scheduler));
    ctx.global.split_validator = suite.split_validator.clone();
    fsm.peer.raft_group.raft.state = raft::StateRole::Leader;
    let peer_id = fsm.peer_id();
    let mut key_range = kvproto::kvrpcpb::KeyRange::default();
    key_range.set_start_key(b"a".to_vec());
    key_range.set_end_key(b"z".to_vec());
    let failed_before = raftstore::store::metrics::LOAD_BASE_SPLIT_EVENT
        .fallback_dispatch_failed
        .get();
    crate::store::peer_fsm::PeerMsgHandler::new(&mut fsm, &mut ctx)
        .on_schedule_half_split_key_range(peer_id, region.get_region_epoch().clone(), key_range);
    assert_eq!(
        raftstore::store::metrics::LOAD_BASE_SPLIT_EVENT
            .fallback_dispatch_failed
            .get(),
        failed_before + 1
    );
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
    let _guard = GC_SAFE_POINT_METRICS_TEST_LOCK.lock().unwrap();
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
    let _guard = GC_SAFE_POINT_METRICS_TEST_LOCK.lock().unwrap();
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

pub(crate) fn with_test_pd_runner(check: impl FnOnce(&mut PdRunner, &Engines)) {
    use tikv_util::worker::Runnable;

    let (suite, mut runner) =
        TestPdRunnerSuite::build(Arc::new(WatchPdClient::new()), Config::default(), false);
    check(&mut runner, &suite.engines);
    runner.shutdown();
}

pub(crate) fn deliver_region_stats(
    runner: &mut PdRunner,
    peers: &[raftstore::store::RegionPeerId],
) -> Arc<resource_metering::RawRecords> {
    use kvproto::pdpb::QueryKind;
    use pd_client::BucketMeta;
    use raftstore::store::{FlowStatistics, ReadStats, WriteStats};
    use resource_metering::{RawRecord, RawRecords, ReadCpuTag, TagInfos, ThreadPoolType};
    use tikv_util::worker::Runnable;

    let mut read_stats = ReadStats::default();
    let mut write_stats = WriteStats::default();
    let mut raw_records = RawRecords {
        duration: Duration::from_secs(1),
        ..Default::default()
    };
    let flow = FlowStatistics {
        read_keys: 5,
        read_bytes: 128,
    };
    let mut record = RawRecord::default();
    record.add_cpu_time(11, ThreadPoolType::UnifiedRead);
    record.add_cpu_time(13, ThreadPoolType::Scheduler);
    record.add_cpu_time(17, ThreadPoolType::Unknown);
    for &peer in peers {
        let bucket = Arc::new(BucketMeta {
            region_id: peer.region_id,
            version: 1,
            keys: vec![vec![], vec![]],
            ..Default::default()
        });
        read_stats.add_flow(
            peer,
            Some(&bucket),
            Some(b""),
            Some(b""),
            &flow,
            &FlowStatistics::default(),
        );
        read_stats.add_query_count(peer, QueryKind::Get, 1);
        write_stats.add_query_num(peer, QueryKind::Commit);
        for store_id in [1, 2] {
            let tag = Arc::new(TagInfos::new(
                store_id,
                peer.region_id,
                peer.peer_id,
                ReadCpuTag::Span(b"a".as_slice().into(), b"z".as_slice().into()),
                Arc::default(),
            ));
            raw_records.records.insert(tag, record);
        }
    }
    runner.run(PdTask::ReadStats { read_stats });
    runner.run(PdTask::WriteStats { write_stats });
    let raw_records = Arc::new(raw_records);
    runner.run(PdTask::RegionCpuRecords(raw_records.clone()));
    raw_records
}

#[test]
fn test_store_destroy_peer_removes_shard_before_pd_task() {
    use tikv_util::{
        thread_group::{GroupProperties, mark_shutdown, set_properties},
        worker::dummy_scheduler,
    };

    use super::*;

    set_properties(Some(GroupProperties::default()));
    let (engines, _temp_dir) = new_test_engines();
    let region = initial_region(1, 1, 1);
    let (scheduler, mut tasks) = dummy_scheduler();
    let mut raft_ctx = new_test_raft_ctx(engines.clone(), Some(scheduler.clone()));
    raft_ctx.global.store.set_id(1);
    let mut meta = StoreMeta::new(PENDING_MSG_CAP);
    meta.region_map.put(region.clone());
    let startup = StartupBatchState::new(&raft_ctx.cfg, [1]);
    let mut ctx = StoreContext::new(raft_ctx, Arc::new(std::sync::Mutex::new(meta)), startup);
    let (_, rx) = tikv_util::mpsc::unbounded();
    let mut store = StoreFsm::new(rx, &ctx.cfg);

    let mut peer = new_test_peer_fsm(engines.clone(), &region).unwrap();
    let kv = engines.kv.clone();
    let (called, callback) = std::sync::mpsc::channel();
    peer.peer.pending_reads.push_back(
        ReadIndexRequest::with_command(
            uuid::Uuid::new_v4(),
            Default::default(),
            Callback::read(Box::new(move |_| {
                assert!(kv.get_shard(1).is_some());
                assert_eq!(scheduler.pending_tasks(), 0);
                called.send(()).unwrap();
            })),
            tikv_util::time::monotonic_raw_now(),
        ),
        false,
    );
    ctx.insert_peer(1, PeerStates::new(Applier::new_from_peer(&peer), peer));
    StoreMsgHandler::new(&mut store, &mut ctx).handle_msg(StoreMsg::DestroyPeerForTest {
        region_id: 1,
        callback: Box::new(|| {}),
    });

    callback.try_recv().unwrap();
    assert!(engines.kv.get_shard(1).is_none());
    assert!(ctx.global.destroying.contains(&1));
    assert!(matches!(
        tasks.recv_timeout(Duration::from_secs(3)).unwrap(),
        Some(PdTask::DestroyPeer { region_id: 1, .. })
    ));
    mark_shutdown();
}
