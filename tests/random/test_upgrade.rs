// Copyright 2024 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    ops::Div,
    path::PathBuf,
    sync::{atomic::Ordering, Arc},
    time::Duration,
};

use kvengine::{dfs::DFSConfig, table::sstable::BlockCacheType};
use pd_client::{
    pd_control,
    pd_control::{OpKind, PdScheduleConfig},
};
use rand::prelude::*;
use security::SecurityConfig;
use test_cloud_server::{
    oss::prepare_dfs, tidb::*, tikv_worker_cop_url, tpc::*, try_wait_async, ServerCluster,
    TikvWorkerOptions,
};
use test_cloud_server::tikv_server::TikvServers;
use test_pd_client::PdWrapper;
use tikv::config::TikvConfig;
use tikv_util::{
    config::{ReadableDuration, ReadableSize},
    info,
    sys::SysQuota,
    time::Instant,
};

use crate::{
    test_columnar::{prepare_columnar, run_columnar_workload},
    test_jepsen::*,
    test_txn_file::{TXN_CHUNK_MAX_SIZE, TXN_FILE_MIN_SIZE},
    test_unique::*,
    *,
};
use crate::test_tidb::prepare_tidb_cluster;

const REGION_SIZE: ReadableSize = ReadableSize::mb(1);
// TiDB has records with 200kb+ size (see "mysql.stats_history"), so set bucket
// size to 256kb.
const REGION_BUCKET_SIZE: ReadableSize = ReadableSize::kb(256);
// Ref: https://docs.pingcap.com/tidb/stable/pd-configuration-file#split-merge-interval
const SPLIT_MERGE_INTERVAL: ReadableDuration = ReadableDuration::secs(10);

// Test on only one keyspace to simulate a heavy tenant. Scenes of multiple
// keyspaces are covered by test_random_all.
const INITIAL_KEYSPACE_COUNT: usize = 1;
const NODES_COUNT: usize = 4;
const TEST_DURATION: Duration = Duration::from_secs(120); // Test for longer as TiDB bootstrap may cost 30s+.

const TIKV_WORKERS_COUNT: usize = 2;

const PD_COUNT: usize = 1;
const PD_BIN_ENV_KEY: &str = "PD_BIN";
const PD_PORT_ENV_KEY: &str = "PD_PORT";
const PD_PORT_DEFAULT: u16 = 2379;
const PD_HEALTHY_TIMEOUT: Duration = Duration::from_secs(30);
const PD_TSO_SVC_COUNT: usize = 2;

const TIDB_BIN_ENV_KEY: &str = "TIDB_BIN";
const TIDB_PORT_ENV_KEY: &str = "TIDB_PORT";
const TIDB_PORT_DEFAULT: u16 = 4000;
const TIDB_STATUS_PORT_ENV_KEY: &str = "TIDB_STATUS_PORT";
const TIDB_STATUS_PORT_DEFAULT: u16 = 10080;
const TIDB_HEALTHY_TIMEOUT: Duration = Duration::from_secs(120);
const TIDB_LOG_LEVEL: &str = "info";

const TIKV_SERVER_BIN_ENV_KEY: &str = "TIKV_SERVER_BIN";

const TIFLASH_SWITCH_ENV_KEY: &str = "USE_TIFLASH";
const TIFLASH_BIN_ENV_KEY: &str = "TIFLASH_BIN";
const TIFLASH_SERVER_COUNT: usize = 1;
const TIFLASH_HEALTHY_TIMEOUT: Duration = Duration::from_secs(120);

const TPC_WORKLOAD_SWITCH_ENV_KEY: &str = "TPC_WORKLOAD";
const TPC_BIN_ENV_KEY: &str = "TPC_BIN";
const TPCC_WAREHOUSES: usize = 2;
const TPCC_MAX_PROCS: usize = 1;
const TPCC_THREADS: usize = 4; // Number of threads for each TPCC workload.
const TPCC_RUN_DURATION: Duration = Duration::from_secs(10); // Duration of each TPCC run.
const TPCC_WORKLOAD_CONCURRENCY: usize = 1;

const JEPSEN_WORKLOAD_SWITCH_ENV_KEY: &str = "JEPSEN_WORKLOAD";
const JEPSEN_WORKLOAD_USE_TXN_FILE_ENV_KEY: &str = "JEPSEN_TXN_FILE";
const JEPSEN_WORKLOAD_KEYSPACE: u32 = 1; // Keyspace starts from 1.

const UNIQUE_WORKLOAD_SWITCH_ENV_KEY: &str = "UNIQUE_WORKLOAD";
const UNIQUE_WORKLOAD_KEYSPACE: u32 = 1; // Keyspace starts from 1.

const COLUMNAR_WORKLOAD_SWITCH_ENV_KEY: &str = "COLUMNAR_WORKLOAD";
const COLUMNAR_WORKLOAD_KEYSPACE: u32 = 1;

const VERIFY_HEALTHY_TIMEOUT: Duration = Duration::from_secs(120);

const ENABLE_INNER_KEY_OFF_RATIO: f64 = 0.8; // 80% chance to enable inner key offset.

const ENABLE_GLOBAL_TXN_FILE_RATIO: f64 = 0.8; // 80% chance enable txn file globally.
const ENABLE_GLOBAL_TXN_FILE_ENV_KEY: &str = "GLOBAL_TXN_FILE";

const USE_REMOTE_COP_ENV_KEY: &str = "USE_REMOTE_COP";
const COP_BLOCK_CACHE_SIZE: ReadableSize = ReadableSize::mb(16); // Small size to make eviction more frequent.

#[test]
fn test_random_upgrade() {
    let _logger_guard = test_util::init_log_for_test_async();
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .worker_threads(4)
        .thread_name("random-workload")
        .build()
        .unwrap();
    let _guard = runtime.enter();
    let mut rng = thread_rng();

    let enable_inner_key_off: bool = rng.gen_bool(ENABLE_INNER_KEY_OFF_RATIO);
    let use_remote_cop = env_switch(USE_REMOTE_COP_ENV_KEY);
    let block_cache_type = if rng.gen_ratio(1, 5) {
        BlockCacheType::Moka
    } else {
        BlockCacheType::Quick
    };
    let columnar_switch_on = env_switch_opt(COLUMNAR_WORKLOAD_SWITCH_ENV_KEY, 0);
    info!("switches";
        "enable_inner_key_off" => enable_inner_key_off,
        "use_remote_cop" => use_remote_cop,
        "columnar_switch" => columnar_switch_on,
        "block_cache_type" => ?block_cache_type,
    );

    // Prepare.
    let (_temp_dir, _oss, dfs_config) = prepare_dfs("oss_");
    let security_conf = new_security_config();
    let tc = prepare_tidb_cluster(&security_conf);

    let cluster_data_path = tempfile::Builder::new()
        .prefix("cluster_")
        .tempdir()
        .unwrap();
    let cluster_data_path = cluster_data_path.path().to_path_buf();
    let mut tikv_servers = prepare_tikv_servers(cluster_data_path.clone(), tc.data_path().to_path_buf(), NODES_COUNT, &security_conf);

    let cpu_cores = SysQuota::cpu_cores_quota() as usize;
    let update_conf_fn = |node_id: u16, conf: &mut TikvConfig| {
        conf.dfs = dfs_config.clone();
        conf.enable_inner_key_offset = enable_inner_key_off;
        conf.security = security_conf.clone();

        conf.coprocessor.region_split_size = REGION_SIZE;
        conf.coprocessor.region_bucket_size = REGION_BUCKET_SIZE;

        conf.raft_store.peer_stale_state_check_interval = ReadableDuration::secs(5);
        conf.raft_store.abnormal_leader_missing_duration = ReadableDuration::secs(15);
        conf.raft_store.max_leader_missing_duration = ReadableDuration::secs(25);
        conf.raft_store.split_region_check_tick_interval = ReadableDuration::millis(500);
        conf.raft_store.raft_log_gc_tick_interval = ReadableDuration::millis(500);
        conf.raft_store.pd_heartbeat_tick_interval = ReadableDuration::secs(5);
        conf.raft_store.pd_store_heartbeat_tick_interval = ReadableDuration::millis(500);

        conf.rocksdb.writecf.block_size = ReadableSize::kb(4);
        conf.rocksdb.writecf.target_file_size_base = ReadableSize::kb(16);

        conf.rfengine.target_file_size = ReadableSize::mb(8);
        conf.rfengine.batch_compression_threshold =
            ReadableSize::kb(rand::thread_rng().gen_range(0..2));
        conf.rfengine.lightweight_backup = true;
        conf.rfengine.wal_chunk_target_file_size = ReadableSize::kb(512);
        conf.rfengine.dfs_worker_memory_limit = (conf.rfengine.target_file_size * 8).into();

        conf.kvengine.compaction_tombs_count = 100;
        conf.kvengine.max_del_range_delay = ReadableDuration(Duration::from_secs(3));
        conf.kvengine.block_cache_type = block_cache_type;

        conf.storage.flow_control.enable = true;
        conf.storage.scheduler_worker_pool_size = cpu_cores;

        if use_remote_cop {
            let cop_worker_url = tikv_worker_cop_url(node_id % TIKV_WORKERS_COUNT as u16);
            conf.kvengine.remote_worker_addr = cop_worker_url.clone();
            conf.kvengine.remote_coprocessor_addr = cop_worker_url;
            conf.kvengine.remote_coprocessor_min_blocks_size = 1024 * 1024;
        }
    };

    let nodes = alloc_node_id_vec(NODES_COUNT);
    for &node_id in &nodes {
        tikv_servers.start_node(node_id, update_conf_fn);
    }
    block_on(tikv_servers.must_all_healthy());

    let start_tidb = {
        let tc = tc.clone();
        // TODO: start tikv-worker to enable txn file.
        runtime.spawn(async move {
            tc.start_tidb(
                INITIAL_KEYSPACE_COUNT as u16,
                TIDB_HEALTHY_TIMEOUT,
                TIDB_LOG_LEVEL,
                StartTidbOptions::default(),
            )
                .await
        })
    };
    let start_tiflash = {
        let tc = tc.clone();
        runtime.spawn_blocking(move || {
            tc.start_tiflash(
                TIFLASH_SERVER_COUNT as u16,
                &dfs_config,
                TIFLASH_HEALTHY_TIMEOUT,
                columnar_switch_on,
            );
        })
    };
    let (start_tidb, start_tiflash) =
        runtime.block_on(async move { futures::join!(start_tidb, start_tiflash) });
    start_tidb.unwrap();
    start_tiflash.unwrap();

    let tiflash_switch_on = env_switch(TIFLASH_SWITCH_ENV_KEY);
    let tpc_switch_on = env_switch(TPC_WORKLOAD_SWITCH_ENV_KEY);
    let jepsen_switch_on = env_switch(JEPSEN_WORKLOAD_SWITCH_ENV_KEY);
    let jepsen_use_txn_file = env_switch(JEPSEN_WORKLOAD_USE_TXN_FILE_ENV_KEY);
    let unique_workload_switch_on = env_switch_opt(UNIQUE_WORKLOAD_SWITCH_ENV_KEY, 0);
    let global_use_txn_file = env_switch(ENABLE_GLOBAL_TXN_FILE_ENV_KEY);

    let mut rng = thread_rng();
    let global_use_txn_file = global_use_txn_file && rng.gen_bool(ENABLE_GLOBAL_TXN_FILE_RATIO);

    info!("global_use_txn_file: {}", global_use_txn_file);
    if !global_use_txn_file {
        runtime.block_on(async {
            for keyspace_id in keyspace_manager.get_all_keyspaces() {
                let pool = crate::test_tidb::connect_tidb(&tc, &keyspace_manager, keyspace_id).await;
                sqlx::query("SET GLOBAL tidb_disable_txn_file = 'ON'")
                    .execute(&pool)
                    .await
                    .unwrap();
            }
        });
    }

    let mut prepare_tasks = vec![];
    if tpc_switch_on {
        let all_keyspaces = keyspace_manager.get_all_keyspaces();
        prepare_tasks.push(runtime.spawn(crate::test_tidb::prepare_tpcc(
            tc.clone(),
            keyspace_manager.clone(),
            tpc_bin.clone(),
            all_keyspaces,
            global_use_txn_file,
        )));
    }
    if jepsen_switch_on {
        prepare_tasks.push(runtime.spawn(prepare_jepsen_bank(
            tc.clone(),
            keyspace_manager.clone(),
            JEPSEN_WORKLOAD_KEYSPACE,
            tiflash_switch_on.then_some(TIFLASH_SERVER_COUNT),
        )));
    }
    if unique_workload_switch_on {
        prepare_tasks.push(runtime.spawn(prepare_unique_workload(
            tc.clone(),
            keyspace_manager.clone(),
            UNIQUE_WORKLOAD_KEYSPACE,
        )));
    }
    if columnar_switch_on {
        info!("prepare_columnar");
        prepare_tasks.push(runtime.spawn(prepare_columnar(
            tc.clone(),
            keyspace_manager.clone(),
            COLUMNAR_WORKLOAD_KEYSPACE,
        )));
    }
    runtime.block_on(futures::future::join_all(prepare_tasks));

    let mut async_handles = vec![];
    if tpc_switch_on {
        for tpc_idx in 0..TPCC_WORKLOAD_CONCURRENCY {
            async_handles.push(crate::test_tidb::spawn_tpcc(
                tc.clone(),
                keyspace_manager.clone(),
                &tpc_bin,
                tpc_idx,
                TPCC_RUN_DURATION,
                TEST_DURATION,
            ));
        }
    }
    if jepsen_switch_on {
        async_handles.push(runtime.spawn(run_jepsen_bank(
            tc.clone(),
            keyspace_manager.clone(),
            JEPSEN_WORKLOAD_KEYSPACE,
            global_use_txn_file && jepsen_use_txn_file,
            tiflash_switch_on,
            TEST_DURATION,
        )));
    }
    if unique_workload_switch_on {
        async_handles.push(runtime.spawn(run_unique_workload(
            tc.clone(),
            keyspace_manager.clone(),
            UNIQUE_WORKLOAD_KEYSPACE,
            global_use_txn_file,
            TEST_DURATION,
        )));
    }
    if columnar_switch_on {
        async_handles.push(runtime.spawn(run_columnar_workload(
            tc.clone(),
            keyspace_manager,
            COLUMNAR_WORKLOAD_KEYSPACE,
            TEST_DURATION,
        )));
    }

    assert!(!async_handles.is_empty(), "no workload to run");
    async_handles.push(crate::test_tidb::spawn_restart_tso_svc(
        tc.clone(),
        Duration::from_secs(10),
        TEST_DURATION,
    ));

    // Main loop.
    let start_time = Instant::now();
    while start_time.saturating_elapsed() < TEST_DURATION {
        // Restart nodes.
        random_node_restart(&mut cluster);
    }

    // Finish.
    runtime.block_on(async {
        info!("test finished, stopping all workers");
        for handle in async_handles {
            handle.await.unwrap();
        }

        // Make stats stable
        info!("stop TiDB and schedulers");
        tc.pd.must_healthy(VERIFY_HEALTHY_TIMEOUT).await;
        tc.tidb.must_all_healthy(VERIFY_HEALTHY_TIMEOUT).await;
        tc.tiflash.must_all_healthy(VERIFY_HEALTHY_TIMEOUT).await;
        tc.tidb.stop_all(); // To stop background tasks.
        tc.tiflash.stop_all();
        crate::test_tidb::stop_schedulers(pd_ctl).await;

        info!("verify cluster");
        crate::test_tidb::verify_cluster(&mut cluster, tpc_switch_on, jepsen_switch_on).await;
    });

    // Stop cluster.
    info!("stopping cluster");
    cluster.stop();

    // Statistics.
    let total_write_count = WRITE_COUNTER.load(Ordering::SeqCst);
    let total_keyspace_count = KEYSPACE_COUNTER.load(Ordering::SeqCst);
    let total_table_count = TABLE_COUNTER.load(Ordering::SeqCst);
    let total_drop_table_count = DROP_TABLE_COUNTER.load(Ordering::SeqCst);
    let total_merge_count = MERGE_COUNTER.load(Ordering::SeqCst);
    let total_move_count = MOVE_COUNTER.load(Ordering::SeqCst);
    let total_transfer_count = TRANSFER_COUNTER.load(Ordering::SeqCst);
    let total_node_restart = NODE_RESTART_COUNTER.load(Ordering::SeqCst);
    let total_backup_count = BACKUP_COUNTER.load(Ordering::SeqCst);
    let total_restore_count = RESTORE_COUNTER.load(Ordering::SeqCst);
    let total_load_data_count = LOAD_DATA_COUNTER.load(Ordering::SeqCst);
    let total_manual_major_compact = MANUAL_MAJOR_COMPACT_COUNTER.load(Ordering::SeqCst);
    let total_gc_resolved_locks = GC_ADVANCE_SAFE_POINT_COUNTER.load(Ordering::SeqCst);
    let total_tpcc_txns = TPCC_COUNTER.load(Ordering::SeqCst);
    let total_jepsen_bank = JEPSEN_BANK_TXN_COUNTER.load(Ordering::SeqCst);
    let total_jepsen_bank_retry = JEPSEN_BANK_TXN_RETRY_COUNTER.load(Ordering::SeqCst);
    let total_unique_workload = UNIQUE_WORKLOAD_TXN_COUNTER.load(Ordering::SeqCst);
    let total_unique_conflict = UNIQUE_WORKLOAD_CONFLICT_COUNTER.load(Ordering::SeqCst);
    let region_number = pd_client.get_regions_number();
    info!(
        "TEST SUCCEED: write {}, keyspace {}, table {}, drop table {}, region {}, merge {}, move {}, transfer {}, node restart {}, backup {}, restore {}, load_data {}, manual_major_compact {}, gc {}, tpcc {}, jepsen_bank {} (retry {}), unique_workload {} (conflict {})",
        total_write_count,
        total_keyspace_count,
        total_table_count,
        total_drop_table_count,
        region_number,
        total_merge_count,
        total_move_count,
        total_transfer_count,
        total_node_restart,
        total_backup_count,
        total_restore_count,
        total_load_data_count,
        total_manual_major_compact,
        total_gc_resolved_locks,
        total_tpcc_txns,
        total_jepsen_bank,
        total_jepsen_bank_retry,
        total_unique_workload,
        total_unique_conflict,
    );

    std::thread::sleep(Duration::from_secs(300));

    tc.pd.stop_all();
}

fn prepare_tikv_servers(data_path: PathBuf, working_path: PathBuf, nodes_count: usize, security_conf: &SecurityConfig) ->  TikvServers {
    let tikv_server_bin = std::env::var(TIKV_SERVER_BIN_ENV_KEY).expect("env TIKV_SERVER_BIN is not set");
    TikvServers::new(
        PathBuf::from(tikv_server_bin),
        data_path,
        working_path,
        nodes_count,
        security_conf,
    )
}

fn prepare_cluster(
    dfs_config: &DFSConfig,
    security_conf: &SecurityConfig,
    nodes_count: usize,
    initial_keyspace_count: usize,
    enable_inner_key_off: bool,
    use_remote_cop: bool,
    enable_schema_manager: bool,
    block_cache_type: BlockCacheType,
    tc: Option<&TidbCluster>,
) -> ServerCluster {
    let mut rng = rand::thread_rng();
    let nodes = alloc_node_id_vec(nodes_count);
    let dfs_config = Arc::new(dfs_config.clone());
    let cpu_cores = SysQuota::cpu_cores_quota() as usize;
    let update_conf_fn = move |node_id: u16, conf: &mut TikvConfig| {
        conf.dfs = (*dfs_config).clone();
        conf.enable_inner_key_offset = enable_inner_key_off;
        conf.security = security_conf.clone();

        conf.coprocessor.region_split_size = REGION_SIZE;
        conf.coprocessor.region_bucket_size = REGION_BUCKET_SIZE;

        conf.raft_store.peer_stale_state_check_interval = ReadableDuration::secs(5);
        conf.raft_store.abnormal_leader_missing_duration = ReadableDuration::secs(15);
        conf.raft_store.max_leader_missing_duration = ReadableDuration::secs(25);
        conf.raft_store.split_region_check_tick_interval = ReadableDuration::millis(500);
        conf.raft_store.raft_log_gc_tick_interval = ReadableDuration::millis(500);
        conf.raft_store.pd_heartbeat_tick_interval = ReadableDuration::secs(5);
        conf.raft_store.pd_store_heartbeat_tick_interval = ReadableDuration::millis(500);

        conf.rocksdb.writecf.block_size = ReadableSize::kb(4);
        conf.rocksdb.writecf.target_file_size_base = ReadableSize::kb(16);

        conf.rfengine.target_file_size = ReadableSize::mb(8);
        conf.rfengine.batch_compression_threshold =
            ReadableSize::kb(rand::thread_rng().gen_range(0..2));
        conf.rfengine.lightweight_backup = true;
        conf.rfengine.wal_chunk_target_file_size = ReadableSize::kb(512);
        conf.rfengine.dfs_worker_memory_limit = (conf.rfengine.target_file_size * 8).into();

        conf.kvengine.compaction_tombs_count = 100;
        conf.kvengine.max_del_range_delay = ReadableDuration(Duration::from_secs(3));
        conf.kvengine.block_cache_type = block_cache_type;

        conf.storage.flow_control.enable = true;
        conf.storage.scheduler_worker_pool_size = cpu_cores;

        if use_remote_cop {
            let cop_worker_url = tikv_worker_cop_url(node_id % TIKV_WORKERS_COUNT as u16);
            conf.kvengine.remote_worker_addr = cop_worker_url.clone();
            conf.kvengine.remote_coprocessor_addr = cop_worker_url;
            conf.kvengine.remote_coprocessor_min_blocks_size = 1024 * 1024;
        }
    };

    let pd_wrapper = match tc {
        Some(tc) => PdWrapper::new_real(tc.pd.endpoints(), security_conf),
        None => PdWrapper::new_test(1, security_conf, None),
    };
    let mut cluster = ServerCluster::new_opt(nodes, update_conf_fn, pd_wrapper);
    cluster.start_tikv_workers(
        TIKV_WORKERS_COUNT,
        TikvWorkerOptions {
            cop_block_cache_size: COP_BLOCK_CACHE_SIZE,
            cop_block_cache_type: block_cache_type,
            ..Default::default()
        },
    );
    if enable_schema_manager {
        cluster.start_schema_manager();
    }
    cluster.wait_region_replicated(&[], 3);

    let mut keyspaces: Vec<u32> = vec![];
    let mut keyspace_names: Vec<String> = vec![];
    match tc {
        Some(tc) => {
            let pd_control = tc.pd.get_pd_control();

            // Initial keyspaces have been created by `pre_alloc_keyspaces` of PD.
            // Note: keyspaces allocation starts from 1.
            for idx in 1..=initial_keyspace_count {
                let keyspace_name = TidbCluster::keyspace_name(idx as u16);
                let keyspace = block_on(pd_control.get_keyspace_by_name(&keyspace_name)).unwrap();
                keyspaces.push(keyspace.id);
                keyspace_names.push(keyspace_name);
            }
        }
        None => {
            // TODO
            unimplemented!();
        }
    }

    // TODO: create by API to be uniform with test PD.
    // TODO: enable encryption.
    cluster.keyspace_manager().create_keyspaces(
        &keyspaces,
        keyspace_names,
        DEFAULT_INNER_KEY_OFFSET,
        0,
        0.0,
        Some(&mut rng),
    );
    KEYSPACE_COUNTER.store(initial_keyspace_count, Ordering::Relaxed);

    // TODO: scatter regions.
    // TODO: restart cluster with inner key offset enabled

    cluster
}
