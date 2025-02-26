use std::{fs, path::PathBuf, sync::Arc, thread, time::Duration};

use futures::executor::block_on;
use kvengine::dfs::S3Fs;
use native_br::backup;
use pd_client::pd_control::PdScheduleConfig;
use replication_worker::{CdcMsg, ChangefeedRequest, ReplicationWorker, ReplicationWorkerConfig};
use security::SecurityConfig;
use sqlx::Row;
use test_cloud_server::{
    oss::prepare_dfs,
    tidb::{PdServerMode, StartTidbOptions, TidbCluster, PD_CLIENT_UPDATE_INTERVAL},
    ServerClusterBuilder,
};
use test_pd_client::PdWrapper;
use tikv_util::config::ReadableSize;

use crate::alloc_node_id_vec;

#[test]
fn test_replication_worker() {
    test_util::init_log_for_test();
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .worker_threads(1)
        .thread_name("test_replication_worker")
        .build()
        .unwrap();
    let _guard = runtime.enter();

    let (base_dir, _oss, dfs_conf) = prepare_dfs("test_merged_engine");
    let pd_schedule_config = PdScheduleConfig::default();
    let pd_bin = std::env::var("PD_BIN").expect("env PD_BIN is not set");
    let pd_bin_path = PathBuf::from(&pd_bin);
    let tidb_bin = std::env::var("TIDB_BIN").expect("env TIDB_BIN is not set");
    let tidb_bin_path = PathBuf::from(&tidb_bin);
    let tc = TidbCluster::new(
        PdServerMode::Normal,
        pd_bin_path.clone(),
        2379,
        pd_schedule_config,
        tidb_bin_path.clone(),
        4000,
        5000,
        pd_bin_path.clone(), // use pd bin path to bypass tiflash binary check.
        1,
        &Default::default(),
    );
    block_on(tc.start_pd(1, Duration::from_secs(5)));
    let security_conf = SecurityConfig::default();
    let pd = PdWrapper::new_real(tc.pd.endpoints(), &security_conf, PD_CLIENT_UPDATE_INTERVAL);
    let node_ids = alloc_node_id_vec(4);
    let cluster = ServerClusterBuilder::new(node_ids.clone(), |_, conf| {
        conf.dfs = dfs_conf.clone();
        conf.rfengine.lightweight_backup = true;
        conf.rfengine.target_file_size = ReadableSize::mb(8);
    })
    .pd(pd)
    .build();
    cluster.wait_pd_region_count(1);
    let tidb_opts = StartTidbOptions::default();
    block_on(tc.start_tidb(1, Duration::from_secs(10), "info", tidb_opts));
    let params = tc.tidb.conn_params(1);
    let opts = sqlx::mysql::MySqlConnectOptions::new()
        .host(&params.host)
        .port(params.port)
        .username(&params.user)
        .database("test");
    let pool = block_on(sqlx::mysql::MySqlPoolOptions::new().connect_with(opts)).unwrap();

    let backup_config = backup::BackupConfig {
        dfs: dfs_conf.clone(),
        skip_keyspace_meta: true,
        ..Default::default()
    };
    let client = cluster.new_client();
    let backup_ts = client.get_ts().into_inner();
    backup::backup_cluster_with_ts(
        backup_config,
        backup::BackupType::Lightweight,
        "".into(),
        cluster.get_pure_pd_client().as_ref(),
        backup_ts,
        None,
    )
    .expect("backup::backup_cluster");

    let rep_dir = base_dir
        .path()
        .join("replication_worker")
        .to_str()
        .unwrap()
        .to_string();
    fs::create_dir_all(&rep_dir).unwrap();
    let s3fs = Arc::new(S3Fs::new_from_config(dfs_conf));
    let mut rep_config = ReplicationWorkerConfig::default();
    rep_config.override_from_env();
    rep_config.grpc_addr = "127.0.0.1:5999".to_string();
    rep_config.base_port = 6000;
    rep_config.merged_engine.mem_table_size = ReadableSize::kb(16);
    let mut rep_worker = ReplicationWorker::new(
        cluster.get_pure_pd_client(),
        s3fs,
        rep_dir,
        cluster.get_node_config(node_ids[0]).security.clone(),
        rep_config,
    )
    .unwrap();
    let scheduler = rep_worker.scheduler();
    thread::spawn(move || {
        rep_worker.run();
    });
    let table_name = "rep_table";
    let mut rep_task = ChangefeedRequest::default();
    rep_task.changefeed_id = Some("rep-task".to_string());
    rep_task.sink_uri = "mysql://root@127.0.0.1:9001".to_string();
    rep_task.start_ts = Some(backup_ts);
    scheduler.schedule(CdcMsg::NewTask {
        keyspace_id: 1,
        request: rep_task,
    });
    thread::sleep(Duration::from_secs(10));
    let create_table =
        format!("create table {table_name} (id int primary key, col_i int, col_s varchar(255))");
    block_on(sqlx::query(&create_table).execute(&pool)).unwrap();
    for i in 1..=10 {
        let sql = format!("insert into `{table_name}` values ({i}, {i}, 'test_{i}')",);
        block_on(sqlx::query(&sql).execute(&pool)).unwrap();
        thread::sleep(Duration::from_secs(1));
    }
    for i in 1..=10 {
        let sql = format!("update `{table_name}` set col_i = col_i + 1 where id = {i}");
        block_on(sqlx::query(&sql).execute(&pool)).unwrap();
        thread::sleep(Duration::from_secs(1));
    }
    for i in 6..=10 {
        let sql = format!("delete from `{table_name}` where id = {i}");
        block_on(sqlx::query(&sql).execute(&pool)).unwrap();
        thread::sleep(Duration::from_secs(1));
    }
    thread::sleep(Duration::from_secs(5));
    let opts2 = sqlx::mysql::MySqlConnectOptions::new()
        .host("127.0.0.1")
        .port(9001)
        .username("root")
        .database("test");
    let pool_downstream =
        block_on(sqlx::mysql::MySqlPoolOptions::new().connect_with(opts2)).unwrap();
    let query2 = format!("select col_i from {table_name}");
    let result = block_on(sqlx::query(&query2).fetch_all(&pool_downstream)).unwrap();
    assert_eq!(result.len(), 5);
    for (idx, row) in result.iter().enumerate() {
        let col_i: i32 = row.get(0);
        assert_eq!(col_i, idx as i32 + 2);
    }
    scheduler.schedule(CdcMsg::RemoveTask {
        change_feed_id: table_name.to_string(),
        keyspace_id: 1,
    });
    scheduler.schedule(CdcMsg::Stop);
    tc.tidb.stop_all();
    tc.pd.stop_all();
    thread::sleep(Duration::from_secs(1));
}
