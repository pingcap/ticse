// Copyright 2025 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
    time::Duration,
};

use concurrency_manager::ConcurrencyManager;
use health_controller::HealthController;
use kvengine::dfs::Dfs;
use kvproto::metapb;
use online_config::{ConfigManager, ConfigValue};
use raftstore::coprocessor::CoprocessorHost;
use rfstore::store::{RaftBatchSystem, StoreMeta};
use security::SecurityManager;
use sst_importer::SstImporter;
use test_cloud_server::new_test_config;
use test_pd_client::TestPdClient;
use test_rfstore::{create_test_engine, ChannelTransport, SimulateTransport, TempDirFs};
use tikv_util::{
    config::VersionTrack,
    worker::{Builder as WorkerBuilder, LazyWorker},
};

#[test]
fn test_rfstore_online_config() {
    let dir = test_util::temp_dir("test_rfstore_cfg", true);
    let test_cfg = new_test_config(dir.path(), 1, 1, 1.0);
    let pd_client = Arc::new(TestPdClient::new(1, false));
    let dfs = Arc::new(TempDirFs::default());
    let io_rate_limiter = Arc::new(
        test_cfg
            .storage
            .io_rate_limit
            .build(true /* enable_statistics */),
    );
    let master_key = dfs
        .get_runtime()
        .block_on(test_cfg.security.new_master_key());
    let security_manager = Arc::new(SecurityManager::new(&test_cfg.security).unwrap());
    let cfg = test_raftstore::Config::new(test_cfg, true);
    let engines = create_test_engine(
        &cfg,
        dir.path(),
        pd_client.clone(),
        dfs.clone(),
        io_rate_limiter,
        master_key,
        security_manager,
    );

    // Initialize raftstore channels.
    let conf = Arc::new(VersionTrack::new(cfg.raft_store.clone()));
    let mut system = RaftBatchSystem::new(&engines, conf);
    let store_meta = Arc::new(Mutex::new(StoreMeta::new(2)));

    let mut store = metapb::Store::default();
    store.set_id(1);
    let trans = ChannelTransport::default();
    let simulate_trans = SimulateTransport::new(trans);
    let pd_worker = LazyWorker::new("test-pd-worker");
    let coprocessor_host = CoprocessorHost::default();
    let cm = ConcurrencyManager::new(1.into());
    let importer = {
        let dir = dir.path().join("import-sst");
        Arc::new(SstImporter::new(&cfg.import, dir, None, cfg.storage.api_version()).unwrap())
    };
    let bg_worker = WorkerBuilder::new("background").thread_count(1).create();

    system
        .spawn(
            store,
            engines,
            Box::new(simulate_trans),
            pd_client,
            pd_worker,
            bg_worker,
            store_meta,
            coprocessor_host,
            importer,
            HealthController::default(),
            cm,
        )
        .unwrap();

    let mut rfstore_cfg_mgr = system.get_rfstore_config_manager();

    let (raft_sender, raft_receiver) = tikv_util::mpsc::unbounded();
    fail::cfg_callback("rfstore_raft_worker_update_cfg", move || {
        raft_sender.send(()).unwrap();
    })
    .unwrap();

    let (io_sender, io_receiver) = tikv_util::mpsc::unbounded();
    fail::cfg_callback("rfstore_io_worker_update_cfg", move || {
        io_sender.send(()).unwrap();
    })
    .unwrap();

    // normal change, should only trigger raft worker config update.
    // TODO: also check aux worker.
    let mut change = HashMap::new();
    change.insert("raft_entry_max_size".to_string(), ConfigValue::Size(128));
    rfstore_cfg_mgr.dispatch(change).unwrap();
    raft_receiver
        .recv_timeout(Duration::from_millis(100))
        .unwrap();
    io_receiver
        .recv_timeout(Duration::from_millis(100))
        .unwrap_err();

    for cfg in [
        ("raft_worker_max_batch_size", ConfigValue::Size(10240)),
        ("io_worker_min_write_duration", ConfigValue::Duration(100)),
    ] {
        // update `raft_worker_max_batch_size` or `io_worker_min_write_duration`
        // should trigger both update even if it's not useful in raft worker.
        let mut change = HashMap::new();
        change.insert(cfg.0.to_string(), cfg.1);
        rfstore_cfg_mgr.dispatch(change).unwrap();
        raft_receiver
            .recv_timeout(Duration::from_millis(100))
            .unwrap();
        io_receiver
            .recv_timeout(Duration::from_millis(100))
            .unwrap();
    }

    // test change apply pool size
    let apply_pool = rfstore_cfg_mgr.apply_pool();
    for size in [1, 2, 1, 2] {
        let mut change = HashMap::new();
        // NOTE: the origin input `apply_pool_size` is converted to
        // `apply_batch_system.pool_size` in function `serde_to_online_config`
        let mut apply_batch_change = HashMap::new();
        apply_batch_change.insert("pool_size".to_string(), ConfigValue::Usize(size));
        change.insert(
            "apply_batch_system".to_string(),
            ConfigValue::Module(apply_batch_change),
        );
        rfstore_cfg_mgr.dispatch(change).unwrap();

        assert_eq!(apply_pool.get_pool_size(), size);
    }

    // TODO: test more configs here.
}
