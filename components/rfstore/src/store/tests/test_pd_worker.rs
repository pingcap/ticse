// Copyright 2026 PingCAP, Inc.

use std::{
    iter::FromIterator,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::{Duration, Instant as StdInstant},
};

use api_version::ApiV2;
use collections::HashMap;
use concurrency_manager::ConcurrencyManager;
use futures::executor::block_on;
use health_controller::HealthController;
use kvengine::{ShardMeta, ShardRange};
use kvproto::{metapb, pdpb::RegionHeartbeatResponse, table_grouppb::CapacityUsage};
use pd_client::{Error, PdClient, PdFuture};
use raft::StateRole;
use raftstore::store::SplitConfigManager;
use resource_control::TransferLeaderLimiter;
use resource_metering::CollectorRegHandle;
use security::GetSecurityManager;
use tempfile::TempDir;
use tikv_util::{box_err, time::Instant};
use tokio::sync::Mutex;
use txn_types::{ClusterGcStates, GcState, NULL_KEYSPACE_ID};
use yatp::task::future;

use crate::{
    RaftRouter,
    store::{
        Config, CpuUtilCollector, Engines, PdRunner, PdTask,
        table_group::{CapacityObservationState, CapacitySample, TableGroupRegistry},
        tests::new_test_engines,
        worker::AutoSplitController,
    },
};

struct TestPdRunnerSuite {
    pd_worker: tikv_util::worker::LazyWorker<PdTask>,
    background_worker: tikv_util::worker::Worker,
    engines: Engines,
    table_group_registry: TableGroupRegistry,
    _pool: yatp::ThreadPool<future::TaskCell>,
    _temp_dir: TempDir,
}

impl TestPdRunnerSuite {
    fn with_pd_client(pd_client: Arc<dyn PdClient>) -> TestPdRunnerSuite {
        Self::with_pd_client_and_registry(pd_client, TableGroupRegistry::new())
    }

    fn with_pd_client_and_registry(
        pd_client: Arc<dyn PdClient>,
        table_group_registry: TableGroupRegistry,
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
        let rf_store_cfg = Config::default();

        let auto_split_controller =
            AutoSplitController::new(SplitConfigManager::default(), 1, 1, None);
        let collector_reg_handle = CollectorRegHandle::new_for_test();
        let pd_runner = PdRunner::new(
            &rf_store_cfg,
            1,
            pd_client,
            router,
            pd_worker.scheduler(),
            auto_split_controller,
            collector_reg_handle,
            ConcurrencyManager::new(1.into()),
            yatp_pool.remote().clone(),
            background_worker.remote(),
            engine.kv.clone(),
            engine.raft.clone(),
            CpuUtilCollector::new("test-pd-".into()),
            TransferLeaderLimiter::new(resource_control::Config::default()),
            rf_store_cfg.skip_storage_size_metrics_threshold.0,
            false,
            HealthController::new(),
            table_group_registry.clone(),
        );

        pd_worker.start(pd_runner);

        Self {
            _temp_dir: temp_dir,
            engines: engine,
            table_group_registry,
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
fn test_table_group_capacity_is_invalidated_on_role_change_and_destroy() {
    struct IdlePdClient;

    impl GetSecurityManager for IdlePdClient {}
    impl PdClient for IdlePdClient {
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
    }

    const KEYSPACE_ID: u32 = 7;
    const REGION_ID: u64 = 42;
    let registry = TableGroupRegistry::new();
    let (start, end) = ApiV2::get_txn_keyspace_range(KEYSPACE_ID);
    let mut epoch = metapb::RegionEpoch::default();
    epoch.set_version(9);
    epoch.set_conf_ver(3);
    let mut region = metapb::Region::default();
    region.set_id(REGION_ID);
    region.set_start_key(tikv_util::codec::bytes::encode_bytes(&start));
    region.set_end_key(tikv_util::codec::bytes::encode_bytes(&end));
    region.set_region_epoch(epoch);
    let mut mirror = metapb::TableGroupRegionMeta::default();
    mirror.set_keyspace_id(KEYSPACE_ID);
    mirror.set_table_group_id(9_001);
    mirror.set_applied_metadata_version(1);
    region.set_table_group(mirror);
    let mut shard = ShardMeta::default();
    shard.id = REGION_ID;
    shard.ver = 9;
    shard.range = ShardRange::new(&start, &end);
    registry
        .publish_recovered_from_meta(&region, &shard)
        .unwrap();

    let suite =
        TestPdRunnerSuite::with_pd_client_and_registry(Arc::new(IdlePdClient), registry.clone());
    let install_sample = || {
        assert!(
            registry
                .observe_capacity(
                    REGION_ID,
                    CapacitySample::new(
                        CapacityUsage::default(),
                        StdInstant::now(),
                        Duration::from_secs(10),
                    ),
                )
                .unwrap()
        );
    };
    let wait_for_missing = || {
        for _ in 0..100 {
            if registry
                .capacity_diagnostics(REGION_ID)
                .is_some_and(|diagnostics| diagnostics.state == CapacityObservationState::Missing)
            {
                return;
            }
            std::thread::sleep(Duration::from_millis(10));
        }
        panic!("capacity sample was not invalidated by the PD worker");
    };

    install_sample();
    suite
        .pd_worker
        .scheduler()
        .schedule(PdTask::RoleChanged {
            region_id: REGION_ID,
            keyspace_id: Some(KEYSPACE_ID),
            role: StateRole::Follower,
        })
        .unwrap();
    wait_for_missing();

    install_sample();
    suite
        .pd_worker
        .scheduler()
        .schedule(PdTask::DestroyPeer {
            region_id: REGION_ID,
            keyspace_id: Some(KEYSPACE_ID),
        })
        .unwrap();
    wait_for_missing();
    assert!(
        suite
            .table_group_registry
            .status(REGION_ID)
            .unwrap()
            .mirror
            .is_some()
    );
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
