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
use txn_types::{ClusterGcStates, GcState, NULL_KEYSPACE_ID};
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
            false,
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

#[cfg(feature = "api-v3-only")]
#[test]
fn test_storage_metrics_preserve_namespace_through_peer_lifecycle() {
    use api_version::{ActiveLayout, KeyspaceId, KeyspaceIdentity, NamespaceId};
    use kvproto::{metapb, replication_modepb::RegionReplicationStatus};
    use pd_client::{
        RegionStat,
        metrics::{keyspace_size_gauge_vec, store_size_gauge_vec},
    };
    use prometheus::core::Collector;
    use raft::StateRole;
    use tikv_util::codec::bytes::encode_bytes;

    use crate::store::worker::HeartbeatTask;

    struct StoragePdClient {
        calls: AtomicUsize,
    }
    impl GetSecurityManager for StoragePdClient {}
    impl PdClient for StoragePdClient {
        fn watch_keyspace_identities(
            &self,
            on_update: Box<dyn Fn(Vec<kvproto::apipb::KeyspaceIdentity>) + Send>,
        ) -> PdFuture<()> {
            // Initial metadata and later updates use the same callback.
            for namespace in [192, 193] {
                let mut identity = kvproto::apipb::KeyspaceIdentity::default();
                identity.set_namespace_id(namespace);
                identity.set_keyspace_id(700_000 + namespace);
                on_update(vec![identity]);
            }
            self.calls.fetch_add(1, Ordering::SeqCst);
            Box::pin(async { Ok(()) })
        }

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

        fn region_heartbeat(
            &self,
            _term: u64,
            _region: metapb::Region,
            _leader: metapb::Peer,
            _region_stat: RegionStat,
            _replication_status: Option<RegionReplicationStatus>,
            _bucket_meta: Option<metapb::BucketMeta>,
        ) -> PdFuture<()> {
            Box::pin(async { Ok(()) })
        }
    }

    let pd_client = Arc::new(StoragePdClient {
        calls: AtomicUsize::new(0),
    });
    // Resolve identities without relying on the process-global legacy name cache.
    let cache = Arc::new(pd_client::keyspace::KeyspaceNamespaceCache::new(
        pd_client.clone(),
    ));
    assert_eq!(cache.get(700_192), None);
    for _ in 0..200 {
        if cache.get(700_193) == Some(193) && pd_client.calls.load(Ordering::SeqCst) == 1 {
            break;
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    assert_eq!(cache.get(700_192), Some(192));
    assert_eq!(cache.get(700_193), Some(193));
    assert_eq!(cache.get(700_194), None);
    assert_eq!(pd_client.calls.load(Ordering::SeqCst), 1);
    let suite = TestPdRunnerSuite::with_pd_client(pd_client.clone());
    let scheduler = suite.pd_worker.scheduler();
    let identity = |namespace| {
        KeyspaceIdentity::new(
            NamespaceId::new(namespace),
            KeyspaceId::new(700_000 + namespace).unwrap(),
        )
    };
    let first = identity(192);
    let second = identity(193);
    let size = 60 * 1024 * 1024;
    let heartbeat = |region_id, keyspace, bytes| {
        let mut region = metapb::Region::default();
        region.set_id(region_id);
        // A partial range avoids the unrelated whole-keyspace skip policy.
        let mut start = ActiveLayout::keyspace_start_key(keyspace);
        start.extend_from_slice(b"a");
        let mut end = ActiveLayout::keyspace_start_key(keyspace);
        end.extend_from_slice(b"z");
        region.set_start_key(encode_bytes(&start));
        region.set_end_key(encode_bytes(&end));
        scheduler
            .schedule(PdTask::Heartbeat(HeartbeatTask {
                term: 1,
                region,
                peer: metapb::Peer::default(),
                down_peers: vec![],
                pending_peers: vec![],
                written_bytes: 0,
                written_keys: 0,
                approximate_size: bytes,
                approximate_keys: 1,
                approximate_kv_size: bytes,
                approximate_ia_kv_size: 0,
                approximate_columnar_size: 0,
                approximate_columnar_kv_size: 0,
                replication_status: None,
                bucket_stat: None,
            }))
            .unwrap();
    };
    let sample = |metric: &prometheus::IntGaugeVec, namespace: &str, region: Option<&str>| {
        metric
            .collect()
            .iter()
            .flat_map(|family| family.get_metric())
            .find_map(|m| {
                let matches = |name, value| {
                    m.get_label()
                        .iter()
                        .any(|l| l.get_name() == name && l.get_value() == value)
                };
                (matches("namespace_id", namespace)
                    && matches(
                        "keyspace_id",
                        if namespace == "192" {
                            "700192"
                        } else {
                            "700193"
                        },
                    )
                    && matches("type", "used")
                    && matches("storage_class", "standard")
                    && region.is_none_or(|id| matches("region_id", id)))
                .then_some(m.get_gauge().get_value() as u64)
            })
    };
    let wait_for = |expected_first, expected_second| {
        for _ in 0..200 {
            if sample(keyspace_size_gauge_vec(), "192", None) == expected_first
                && sample(keyspace_size_gauge_vec(), "193", None) == expected_second
            {
                return;
            }
            std::thread::sleep(Duration::from_millis(10));
        }
        assert_eq!(
            sample(keyspace_size_gauge_vec(), "192", None),
            expected_first
        );
        assert_eq!(
            sample(keyspace_size_gauge_vec(), "193", None),
            expected_second
        );
    };

    // The runner has its own lazy cache. Retry the first heartbeat after
    // the initial metadata callback has populated it.
    heartbeat(700_192, first, size);
    for _ in 0..200 {
        if pd_client.calls.load(Ordering::SeqCst) == 2 {
            break;
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    assert_eq!(pd_client.calls.load(Ordering::SeqCst), 2);
    heartbeat(700_192, first, size);
    heartbeat(700_193, second, size * 2);
    heartbeat(700_194, first, size * 3);
    wait_for(Some(size * 4), Some(size * 2));
    assert_eq!(
        sample(store_size_gauge_vec(), "192", Some("700192")),
        Some(size)
    );
    assert_eq!(
        sample(store_size_gauge_vec(), "193", Some("700193")),
        Some(size * 2)
    );

    // Updating a Region's identity must remove the old namespace's series.
    heartbeat(700_194, second, size * 4);
    wait_for(Some(size), Some(size * 6));
    assert_eq!(sample(store_size_gauge_vec(), "192", Some("700194")), None);
    assert_eq!(
        sample(store_size_gauge_vec(), "193", Some("700194")),
        Some(size * 4)
    );

    scheduler
        .schedule(PdTask::RoleChanged {
            region_id: 700_192,
            keyspace_identity: KeyspaceIdentity::from_keyspace_id(first.keyspace_id().get()).ok(),
            role: StateRole::Follower,
        })
        .unwrap();
    wait_for(None, Some(size * 6));
    assert_eq!(sample(store_size_gauge_vec(), "192", Some("700192")), None);

    scheduler
        .schedule(PdTask::DestroyPeer {
            region_id: 700_193,
            keyspace_identity: KeyspaceIdentity::from_keyspace_id(second.keyspace_id().get()).ok(),
        })
        .unwrap();
    wait_for(None, Some(size * 4));
    assert_eq!(sample(store_size_gauge_vec(), "193", Some("700193")), None);
    scheduler
        .schedule(PdTask::DestroyPeer {
            region_id: 700_194,
            keyspace_identity: KeyspaceIdentity::from_keyspace_id(second.keyspace_id().get()).ok(),
        })
        .unwrap();
    wait_for(None, None);
    assert_eq!(sample(store_size_gauge_vec(), "193", Some("700194")), None);
}
