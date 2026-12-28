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
    collections::HashMap,
    sync::{Arc, Mutex},
    time::Duration,
};

use concurrency_manager::ConcurrencyManager;
use health_controller::HealthController;
use kvengine::dfs::Dfs;
use kvproto::metapb;
use online_config::{ConfigManager, ConfigValue};
use raftstore::{RegionInfoAccessor, coprocessor::CoprocessorHost};
use resource_control::{ResourceController, TransferLeaderLimiter};
use resource_metering::CollectorRegHandle;
use rfstore::store::{
    RaftBatchSystem, StoreMeta, TxnFileLockResolveLimiter, TxnFileLockResolveScheduler,
    config_manager::RfstoreConfigManager, worker::AutoSplitController,
};
use security::SecurityManager;
use sst_importer::SstImporter;
use test_cloud_server::new_test_config;
use test_pd_client::TestPdClient;
use test_raftstore::Config;
use test_rfstore::{
    ChannelTransport, SimulateTransport, TempDirFs, create_test_engine, new_node_cluster,
};
use tikv_util::{
    config::{ReadableDuration, VersionTrack},
    worker::{Builder as WorkerBuilder, LazyWorker},
};

const TICK_EVENT_TIMEOUT_MULTIPLIER: u32 = 10;
const CONFIG_UPDATE_TIMEOUT: Duration = Duration::from_secs(5);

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
        .block_on(test_cfg.security.new_master_key())
        .unwrap_or_else(|e| panic!("failed to decrypt test master key: {}", e));
    let security_manager = Arc::new(SecurityManager::new(&test_cfg.security).unwrap());
    let cfg = Config {
        tikv: test_cfg,
        prefer_mem: true,
    };
    let engines = create_test_engine(
        &cfg,
        dir.path(),
        pd_client.clone(),
        dfs.clone(),
        io_rate_limiter,
        master_key,
        security_manager,
    );

    let conf = Arc::new(VersionTrack::new(cfg.raft_store.clone()));
    let mut system = RaftBatchSystem::new(&engines, conf);
    let store_meta = Arc::new(Mutex::new(StoreMeta::new(2)));

    let mut store = metapb::Store::default();
    store.set_id(1);
    let trans = ChannelTransport::default();
    let simulate_trans = SimulateTransport::new(trans);
    let pd_worker = LazyWorker::new("test-pd-worker");
    let (txn_file_lock_resolve_scheduler, _txn_file_lock_resolve_receiver) =
        tikv_util::worker::dummy_scheduler();
    let txn_file_lock_resolve_scheduler =
        TxnFileLockResolveScheduler::new(txn_file_lock_resolve_scheduler);
    let txn_file_lock_resolve_limiter =
        TxnFileLockResolveLimiter::new(cfg.raft_store.txn_file_lock_active_resolve.concurrency);
    let mut coprocessor_host = CoprocessorHost::default();
    let region_info = RegionInfoAccessor::new(&mut coprocessor_host);
    let cm = ConcurrencyManager::new(1.into());
    let importer = {
        let dir = dir.path().join("import-sst");
        Arc::new(SstImporter::new(&cfg.import, dir, None, cfg.storage.api_version()).unwrap())
    };
    let bg_worker = WorkerBuilder::new("background").thread_count(1).create();
    let mut resource_controller = ResourceController::new(Default::default());
    resource_controller
        .set_transfer_leader_limiter(TransferLeaderLimiter::new(cfg.resource_control.clone()));

    system
        .spawn(
            store,
            engines,
            Box::new(simulate_trans),
            pd_client,
            pd_worker,
            txn_file_lock_resolve_scheduler,
            bg_worker,
            store_meta,
            coprocessor_host,
            importer,
            HealthController::default(),
            cm,
            resource_controller,
            AutoSplitController::default(),
            CollectorRegHandle::new_for_test(),
            Arc::default(),
            region_info.clone(),
        )
        .unwrap();

    let mut rfstore_cfg_mgr = system.get_rfstore_config_manager(txn_file_lock_resolve_limiter);

    let (raft_sender, raft_receiver) = tikv_util::mpsc::unbounded();
    fail::cfg_callback("rfstore_raft_worker_update_cfg", move || {
        let _ = raft_sender.send(());
    })
    .unwrap();

    let (io_sender, io_receiver) = tikv_util::mpsc::unbounded();
    fail::cfg_callback("rfstore_io_worker_update_cfg", move || {
        let _ = io_sender.send(());
    })
    .unwrap();

    let mut change = HashMap::new();
    change.insert("raft_entry_max_size".to_string(), ConfigValue::Size(128));
    rfstore_cfg_mgr.dispatch(change).unwrap();
    recv_config_update(&raft_receiver, "raft worker");
    io_receiver
        .recv_timeout(Duration::from_millis(100))
        .unwrap_err();

    for cfg in [
        ("raft_worker_max_batch_size", ConfigValue::Size(10240)),
        (
            "io_worker_min_write_duration",
            ConfigValue::Duration(std::time::Duration::from_millis(100)),
        ),
    ] {
        update_config(&mut rfstore_cfg_mgr, cfg.0, cfg.1);
        recv_config_update(&raft_receiver, "raft worker");
        recv_config_update(&io_receiver, "io worker");
    }

    for policy in ["enable-follower", "enabled", "enable-follower"] {
        let cold_region_change =
            [("policy".to_owned(), ConfigValue::String(policy.to_owned()))].into();
        update_config(
            &mut rfstore_cfg_mgr,
            "cold_region",
            ConfigValue::Module(cold_region_change),
        );
        recv_config_update(&raft_receiver, "raft worker");
    }

    let apply_pool = rfstore_cfg_mgr.apply_pool();
    for size in [1, 2, 1, 2] {
        // `apply_pool_size` is translated into `apply_batch_system.pool_size`
        // by online-config deserialization.
        let apply_batch_change = [("pool_size".to_string(), ConfigValue::Usize(size))].into();
        update_config(
            &mut rfstore_cfg_mgr,
            "apply_batch_system",
            ConfigValue::Module(apply_batch_change),
        );
        assert_eq!(apply_pool.get_pool_size(), size);
    }
    fail::remove("rfstore_raft_worker_update_cfg");
    fail::remove("rfstore_io_worker_update_cfg");
    system.shutdown();
    region_info.stop();
}

fn update_config(cfg_mgr: &mut RfstoreConfigManager, key: &str, val: ConfigValue) {
    let changes = [(key.to_string(), val)].into();
    cfg_mgr.dispatch(changes).unwrap();
}

fn recv_config_update(receiver: &tikv_util::mpsc::Receiver<()>, worker: &str) {
    receiver
        .recv_timeout(CONFIG_UPDATE_TIMEOUT)
        .unwrap_or_else(|err| panic!("{} config update was not observed: {:?}", worker, err));
}

fn test_change_ticker_interval(
    rfstore_cfg_mgr: &mut RfstoreConfigManager,
    fp: &str,
    cfg_name: &str,
    default_dur: Duration,
) {
    let tick_timeout = default_dur * TICK_EVENT_TIMEOUT_MULTIPLIER;
    let (notify_sender, notify_receiver) = tikv_util::mpsc::bounded(1);
    fail::cfg_callback(fp, move || {
        let _ = notify_sender.try_send(());
    })
    .unwrap();
    let _ = notify_receiver.try_recv();
    notify_receiver.recv_timeout(tick_timeout).unwrap();

    update_config(
        rfstore_cfg_mgr,
        cfg_name,
        ConfigValue::Duration(std::time::Duration::from_millis(100000)),
    );
    let _ = notify_receiver.recv_timeout(default_dur * 2);
    notify_receiver.recv_timeout(default_dur * 5).unwrap_err();
    update_config(
        rfstore_cfg_mgr,
        cfg_name,
        ConfigValue::Duration(default_dur),
    );
    notify_receiver.recv_timeout(tick_timeout).unwrap();
    fail::remove(fp);
}

#[test]
fn test_rfstore_change_tick_interval() {
    let mut cluster = new_node_cluster(0, 1);
    cluster.cfg.raft_store.maintenance_tick_interval = ReadableDuration::millis(200);
    cluster.cfg.raft_store.peer_long_check_interval = ReadableDuration::millis(200);
    cluster.cfg.raft_store.update_gc_safe_point_interval = ReadableDuration::millis(200);
    cluster.cfg.raft_store.local_file_gc_tick_interval = ReadableDuration::millis(200);
    cluster.cfg.raft_store.local_file_gc_timeout = ReadableDuration::millis(500);
    cluster.run();

    let rfstore_cfg_mgr = cluster.mut_rfstore_config_manager(1).unwrap();
    test_change_ticker_interval(
        rfstore_cfg_mgr,
        "on_split_region_check_tick",
        "split_region_check_tick_interval",
        Duration::from_millis(100),
    );
    test_change_ticker_interval(
        rfstore_cfg_mgr,
        "on_pd_heartbeat_tick",
        "pd_heartbeat_tick_interval",
        Duration::from_millis(100),
    );
    test_change_ticker_interval(
        rfstore_cfg_mgr,
        "on_maintenance_tick",
        "maintenance_tick_interval",
        Duration::from_millis(200),
    );
    test_change_ticker_interval(
        rfstore_cfg_mgr,
        "on_raft_log_gc_tick",
        "raft_log_gc_tick_interval",
        Duration::from_millis(100),
    );
    test_change_ticker_interval(
        rfstore_cfg_mgr,
        "on_check_long_tick",
        "peer_long_check_interval",
        Duration::from_millis(200),
    );
    test_change_ticker_interval(
        rfstore_cfg_mgr,
        "on_store_pd_heartbeat_tick",
        "pd_store_heartbeat_tick_interval",
        Duration::from_millis(100),
    );
    test_change_ticker_interval(
        rfstore_cfg_mgr,
        "on_update_gc_safe_point",
        "update_gc_safe_point_interval",
        Duration::from_millis(200),
    );
    test_change_ticker_interval(
        rfstore_cfg_mgr,
        "on_local_file_gc",
        "local_file_gc_tick_interval",
        Duration::from_millis(200),
    );
}
