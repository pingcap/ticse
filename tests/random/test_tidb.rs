// Copyright 2023 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    collections::HashSet,
    path::{Path, PathBuf},
    sync::{atomic::Ordering, Arc, Mutex},
    time::Duration,
};

use kvengine::dfs::DFSConfig;
use rand::Rng;
use security::SecurityConfig;
use test_cloud_server::{
    oss::prepare_dfs, tidb::TidbCluster, tpc::Tpc, try_wait_result, ServerCluster,
};
use test_pd_client::PdWrapper;
use tikv::config::TikvConfig;
use tikv_util::{
    config::{ReadableDuration, ReadableSize},
    info,
    time::Instant,
};

use crate::*;

const INITIAL_KEYSPACE_COUNT: usize = 4;
// const INITIAL_TABLE_COUNT: usize = 3;
const NODES_COUNT: usize = 4;
const PD_COUNT: usize = 1;

const TPCC_CONCURRENCY: usize = 4;

const REGION_BUCKET_SIZE: ReadableSize = ReadableSize::kb(64);

const PD_BIN_ENV_KEY: &str = "PD_BIN";
const TIDB_BIN_ENV_KEY: &str = "TIDB_BIN";
const TPC_BIN_ENV_KEY: &str = "TPC_BIN";

const TPCC_WAREHOUSES: usize = 16;
const TPCC_THREADS: usize = 4;
const TPCC_RUN_DURATION: Duration = Duration::from_secs(10);

#[test]
fn test_random_with_tidb() {
    test_util::init_log_for_test();
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .worker_threads(4)
        .thread_name("random-workload")
        .build()
        .unwrap();
    let _guard = runtime.enter();

    // Prepare.
    let (_temp_dir, _oss, dfs_config) = prepare_dfs("oss_");
    let security_conf = new_security_config();
    let tc = prepare_tidb_cluster(&security_conf);
    let mut cluster = prepare_cluster(
        &dfs_config,
        &security_conf,
        NODES_COUNT,
        INITIAL_KEYSPACE_COUNT,
        Some(&tc),
    );
    let pd_client = cluster.get_pd_client_ext();
    let keyspace_manager = cluster.keyspace_manager().clone();

    let tpc_bin = std::env::var(TPC_BIN_ENV_KEY).expect("env TPC_BIN is not set");
    check_tpc_binary(&tpc_bin);

    block_on(tc.start_tidb(INITIAL_KEYSPACE_COUNT as u16, Duration::from_secs(30)));

    let mut handles = vec![];

    let tpcc_prepare_marks = TpccPrepareMarks::default();
    for _ in 0..TPCC_CONCURRENCY {
        handles.push(spawn_tpcc(
            tc.clone(),
            &tpc_bin,
            keyspace_manager.clone(),
            TPCC_RUN_DURATION,
            TIMEOUT,
            tpcc_prepare_marks.clone(),
        ));
    }

    // Main loop.
    let start_time = Instant::now();
    while start_time.saturating_elapsed() < TIMEOUT {
        // Restart nodes.
        random_node_restart(&mut cluster);
    }

    // Finish.
    info!("test finished, stopping all workers");
    for handle in handles {
        handle.join().unwrap();
    }
    // runtime.block_on(async move {
    //     for handle in async_handles {
    //         handle.await.unwrap();
    //     }
    // });

    // Verify.
    info!("verify cluster");
    let verified_records_count = runtime.block_on(verify_cluster(&mut cluster));

    // Stop cluster.
    info!("stopping cluster");
    tc.tidb.stop_all();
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
    let region_number = pd_client.get_regions_number();
    info!(
        "TEST SUCCEED: write {}, keyspace {}, table {}, drop table {}, region {}, merge {}, move {}, transfer {}, node restart {}, backup {}, restore {}, load_data {}, manual_major_compact {}, verified_records {}, gc {}",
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
        verified_records_count,
        total_gc_resolved_locks,
    );

    tc.pd.stop_all();
}

fn prepare_tidb_cluster(security_config: &SecurityConfig) -> TidbCluster {
    let pd_bin = std::env::var(PD_BIN_ENV_KEY).expect("env PD_BIN is not set");
    let tidb_bin = std::env::var(TIDB_BIN_ENV_KEY).expect("env TIDB_BIN is not set");

    let tc = TidbCluster::new(
        PathBuf::from(pd_bin),
        PathBuf::from(tidb_bin),
        INITIAL_KEYSPACE_COUNT as u16,
        security_config,
    );
    block_on(tc.start_pd(PD_COUNT as u16, Duration::from_secs(30)));
    tc
}

// TODO: merge to `prepare_cluster` in `test_all.rs`.
fn prepare_cluster(
    dfs_config: &DFSConfig,
    security_conf: &SecurityConfig,
    nodes_count: usize,
    initial_keyspace_count: usize,
    tc: Option<&TidbCluster>,
) -> ServerCluster {
    let mut rng = rand::thread_rng();
    let nodes = alloc_node_id_vec(nodes_count);
    let dfs_config = Arc::new(dfs_config.clone());
    let update_conf_fn = move |_, conf: &mut TikvConfig| {
        conf.dfs = (*dfs_config).clone();
        conf.coprocessor.region_split_size = ReadableSize::kb(192);
        conf.coprocessor.region_bucket_size = REGION_BUCKET_SIZE;
        conf.raft_store.peer_stale_state_check_interval = ReadableDuration::secs(1);
        conf.raft_store.abnormal_leader_missing_duration = ReadableDuration::secs(3);
        conf.raft_store.max_leader_missing_duration = ReadableDuration::secs(5);
        conf.rocksdb.writecf.block_size = ReadableSize::kb(4);
        conf.rocksdb.writecf.target_file_size_base = ReadableSize::kb(16);
        conf.rfengine.target_file_size = ReadableSize::mb(8);
        conf.rfengine.batch_compression_threshold =
            ReadableSize::kb(rand::thread_rng().gen_range(0..2));
        conf.rfengine.lightweight_backup = true;
        conf.rfengine.wal_chunk_target_file_size = ReadableSize::kb(512);
        // TODO: test for both enable and disable inner_key_offset
        conf.enable_inner_key_offset = true;
        conf.security = security_conf.clone();
        conf.kvengine.compaction_tombs_count = 100;
        conf.kvengine.max_del_range_delay = ReadableDuration(Duration::from_secs(3));
    };

    let pd_wrapper = match tc {
        Some(tc) => PdWrapper::new_real(tc.pd.endpoints()),
        None => PdWrapper::new_test(1),
    };
    let cluster = ServerCluster::new_opt(nodes, update_conf_fn, pd_wrapper);
    cluster.wait_region_replicated(&[], 3);
    // let pd_client = cluster.get_pd_client_ext();
        
    let mut keyspaces: Vec<u32> = vec![];
    let mut keyspace_names: Vec<String> = vec![];
    match tc {
        Some(tc) => {
            let pd_control = tc.pd.get_pd_control();

            // Initial keyspaces have been created by `pre_alloc_keyspaces` of PD.
            // Note: starts from 1.
            for idx in 1..initial_keyspace_count {
                let keyspace_name = TidbCluster::keyspace_name(idx as u16);
                let keyspace = block_on(pd_control.get_keyspace_by_name(&keyspace_name)).unwrap();
                keyspaces.push(keyspace.id);
                keyspace_names.push(keyspace_name);
            }
        }
        None => {
            todo!();
        }
    }

    // TODO: create by API to be uniform with test PD.
    // TODO: enable encryption.
    cluster.keyspace_manager().create_keyspaces(
        &keyspaces,
        keyspace_names,
        DEFAULT_INNER_KEY_OFFSET,
        0,
        Some(&mut rng),
    );
    KEYSPACE_COUNTER.store(initial_keyspace_count, Ordering::Relaxed);

    // TODO: scatter regions.
    // TODO: restart cluster with inner key offset enabled

    cluster
}

// TODO: merge to `verify_cluster` in `test_all.rs`.
async fn verify_cluster(cluster: &mut ServerCluster) -> usize {
    // Check statistics.
    // Check after verify data, to ensure that PD heartbeat have updated region
    // stats.
    let (res, data_stats) = try_wait_result(
        || {
            let stats = cluster.get_data_stats();
            (stats.check_data(), stats)
        },
        20,
    );
    assert!(
        res.is_ok(),
        "check_data failed: {:?}, stats: {:?}",
        res,
        data_stats
    );
    cluster.wait_region_version_match();
    data_stats
        .check_buckets(cluster.get_pd_client_ext().as_ref(), REGION_BUCKET_SIZE.0)
        .unwrap();

    0
}

// To indicate that TPCC data of the keyspace has been prepared.
#[derive(Default, Clone)]
struct TpccPrepareMarks(Arc<Mutex<HashSet<u32>>>);

impl TpccPrepareMarks {
    pub fn set_prepared(&self, keyspace_id: u32) {
        let mut marks = self.0.lock().unwrap();
        marks.insert(keyspace_id);
    }

    pub fn is_prepared(&self, keyspace_id: u32) -> bool {
        let marks = self.0.lock().unwrap();
        marks.contains(&keyspace_id)
    }
}

fn spawn_tpcc(
    tc: TidbCluster,
    tpc_bin: &str,
    keyspace_manager: KeyspaceManager,
    run_duration: Duration,
    timeout: Duration,
    prepare_marks: TpccPrepareMarks,
) -> std::thread::JoinHandle<()> {
    let tpc_bin = PathBuf::from_str(tpc_bin).unwrap();
    std::thread::spawn(move || {
        let mut rng = rand::thread_rng();
        let start_time = Instant::now();
        while start_time.saturating_elapsed() < timeout {
            let keyspace_id = keyspace_manager.get_zipf_random_keyspace(&mut rng);
            {
                let lock = keyspace_manager.get_keyspace_lock(keyspace_id);
                let guard = lock.try_shared_lock();
                if guard.is_none() {
                    continue;
                }
                let _guard = guard.unwrap();

                let tag = format!("tpcc-{}", keyspace_id);
                let tidb_idx = keyspace_id as u16;
                let mut tpc = Tpc::new(tag, PathBuf::from(tpc_bin.clone()));
                tpc.host(tc.tidb.host(tidb_idx))
                    .port(tc.tidb.port(tidb_idx).0)
                    .user(tc.tidb.root(tidb_idx))
                    .password("")
                    .db("test")
                    .warehouses(TPCC_WAREHOUSES);

                if !prepare_marks.is_prepared(keyspace_id) {
                    tpc.prepare(TPCC_THREADS).unwrap();
                    prepare_marks.set_prepared(keyspace_id);
                    tpc.check().unwrap();
                }

                tpc.run(TPCC_THREADS, false, run_duration).unwrap();
                tpc.check().unwrap();
            }
        }
    })
}

fn check_tpc_binary(tpc_bin: &str) {
    let mut cmd = std::process::Command::new(tpc_bin);
    cmd.arg("version");
    let output = cmd.output().unwrap();
    assert!(
        output.status.success(),
        "tpc binary check failed: {:?}",
        output
    );

    info!("tpc binary check passed"; "output" => ?output);
}
