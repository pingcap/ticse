// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    sync::Arc,
    time::{Duration, Instant},
};

use api_version::ApiV2;
use cloud_worker::CloudWorker;
use grpcio::{ChannelBuilder, EnvBuilder, Environment};
use kvproto::{
    kvrpcpb::{ApiVersion, Context, GetRequest, ScanRequest},
    tikvpb::TikvClient,
};
use native_br::{backup, backup_worker};
use pd_client::Config as PdConfig;
use test_cloud_server::{
    ServerClusterBuilder, alloc_node_id_vec,
    client::{CommitAction, MutateOptions, PrewriteExt},
    keyspace::make_row_key,
    oss::prepare_dfs,
    util::Mutation,
};
use test_util::{alloc_port, init_log_for_test};
use tikv::config::TikvConfig;
use tikv_util::{codec::bytes::encode_bytes, config::ReadableDuration};

const KEYSPACE_ID: u32 = 1;
const TABLE_ID: i64 = 42;

fn put_mutation(key: Vec<u8>, value: Vec<u8>) -> Mutation {
    Mutation {
        op: kvproto::kvrpcpb::Op::Put,
        key: key.into(),
        value: value.into(),
        ..Default::default()
    }
}

#[test]
fn test_replication_worker_kv_get_and_scan() {
    init_log_for_test();

    let (_tmp_dir, mut oss, dfs_config) = prepare_dfs("test_replication_worker_kv_get_scan_");

    let nodes = alloc_node_id_vec(3);
    let mut cluster = ServerClusterBuilder::new(nodes, |_, conf: &mut TikvConfig| {
        conf.dfs = dfs_config.clone();
        conf.rfengine.lightweight_backup = true;
    })
    .pd_server_cnt(1)
    .build();
    cluster.wait_region_replicated(&[], 3);

    let pd_client = cluster.get_pure_pd_client();
    let mut client = cluster.new_client();
    client.split_keyspace(KEYSPACE_ID);

    let full_key = |i: u32| make_row_key(KEYSPACE_ID, TABLE_ID, format!("k{i:08}").as_bytes());
    let prefix_len = ApiV2::get_keyspace_prefix_by_id(KEYSPACE_ID).len();
    let inner_key = |full: Vec<u8>| full[prefix_len..].to_vec();

    // Split inside the table range to ensure `kv_scan` would cross regions if
    // it treats empty `end_key` as keyspace-wide.
    let split_key_full = full_key(2);
    client.split(&split_key_full);
    cluster.wait_region_replicated(&split_key_full, 3);

    client.put_kv(
        0..6,
        |i| full_key(i as u32),
        |i| format!("v{i:08}").into_bytes(),
    );
    let committed_read_ts = client.get_ts().into_inner();

    // Take an initial backup for replication worker to recover from.
    let rt = tokio::runtime::Runtime::new().unwrap();
    let backup_config = backup::BackupConfig {
        dfs: dfs_config.clone(),
        skip_keyspace_meta: true,
        backup_delay: ReadableDuration::secs(1),
        ..Default::default()
    };
    let backup_worker = backup_worker::BackupWorker::new(
        backup_config,
        pd_client.clone(),
        Duration::from_secs(2),
        Duration::from_secs(2),
    );
    rt.block_on(backup_worker.instant_backup())
        .expect("instant_backup");

    // Start a CloudWorker with replication worker enabled.
    let worker_port = alloc_port();
    let grpc_port = alloc_port();
    let data_dir = tempfile::Builder::new()
        .prefix("rep_worker_")
        .tempdir()
        .unwrap();

    let mut worker_conf = cloud_worker::Config::default();
    worker_conf.addr = format!("127.0.0.1:{worker_port}");
    worker_conf.pd = PdConfig::new(cluster.pd_endpoints().to_vec());
    worker_conf.dfs = dfs_config.clone();
    worker_conf.data_dir = data_dir.path().display().to_string();
    worker_conf.replication_worker.enabled = true;
    worker_conf.replication_worker.grpc_addr = format!("127.0.0.1:{grpc_port}");
    worker_conf.replication_worker.advertise_addr =
        worker_conf.replication_worker.grpc_addr.clone();
    worker_conf.replication_worker.sync_interval = ReadableDuration::secs(60);
    worker_conf.replication_worker.report_region_interval = ReadableDuration::secs(60);
    worker_conf.replication_worker.merged_engine.mem_table_size = cluster.get_mem_table_size();

    let mut worker = CloudWorker::new(worker_conf.clone(), None, 2, pd_client.clone());
    worker.start();

    let env: Arc<Environment> = Arc::new(EnvBuilder::new().cq_count(1).build());
    let channel = ChannelBuilder::new(env)
        .keepalive_time(Duration::from_secs(1))
        .keepalive_timeout(Duration::from_secs(1))
        .connect(&worker_conf.replication_worker.grpc_addr);
    let tikv = TikvClient::new(channel);

    let mut ctx_left = Context::default();
    ctx_left.set_api_version(ApiVersion::V2);
    ctx_left.set_keyspace_id(KEYSPACE_ID);
    let left_region = pd_client
        .get_region(&encode_bytes(&full_key(0)))
        .expect("get region from pd");
    ctx_left.set_region_id(left_region.get_id());
    ctx_left
        .mut_region_epoch()
        .set_version(left_region.get_region_epoch().get_version());
    ctx_left
        .mut_region_epoch()
        .set_conf_ver(left_region.get_region_epoch().get_conf_ver());

    // kv_get should read from upstream and not require local shards.
    let mut get_req = GetRequest::default();
    get_req.set_context(ctx_left.clone());
    get_req.set_key(inner_key(full_key(0)));
    get_req.set_version(committed_read_ts);
    let get_resp = tikv.kv_get(&get_req).unwrap();
    assert!(
        !get_resp.has_region_error(),
        "region_error: {:?}",
        get_resp.get_region_error()
    );
    assert!(!get_resp.get_not_found(), "kv_get unexpectedly not_found");
    assert_eq!(get_resp.get_value(), b"v00000000");

    // kv_scan should trim the keyspace prefix in returned keys.
    let scan_start_full = make_row_key(KEYSPACE_ID, TABLE_ID, &[]);
    let scan_end_full = split_key_full;
    let mut scan_req = ScanRequest::default();
    scan_req.set_context(ctx_left.clone());
    scan_req.set_start_key(inner_key(scan_start_full));
    scan_req.set_end_key(inner_key(scan_end_full));
    scan_req.set_limit(10);
    scan_req.set_version(committed_read_ts);
    let scan_resp = tikv.kv_scan(&scan_req).unwrap();
    assert!(
        !scan_resp.has_region_error(),
        "region_error: {:?}",
        scan_resp.get_region_error()
    );
    assert!(
        scan_resp.get_error().get_retryable().is_empty()
            && scan_resp.get_error().get_abort().is_empty(),
        "scan key error: {:?}",
        scan_resp.get_error()
    );

    let pairs = scan_resp.get_pairs();
    assert_eq!(pairs.len(), 2, "pairs: {:?}", pairs);
    for (i, pair) in pairs.iter().enumerate() {
        assert_eq!(pair.get_key(), inner_key(full_key(i as u32)));
        assert_eq!(pair.get_value(), format!("v{i:08}").as_bytes());
    }

    // kv_scan with key_only should still return keys but omit values.
    let mut scan_key_only_req = scan_req.clone();
    scan_key_only_req.set_key_only(true);
    let scan_key_only_resp = tikv.kv_scan(&scan_key_only_req).unwrap();
    assert!(
        !scan_key_only_resp.has_region_error(),
        "region_error: {:?}",
        scan_key_only_resp.get_region_error()
    );
    let pairs = scan_key_only_resp.get_pairs();
    assert_eq!(pairs.len(), 2, "pairs: {:?}", pairs);
    for (i, pair) in pairs.iter().enumerate() {
        assert_eq!(pair.get_key(), inner_key(full_key(i as u32)));
        assert!(
            pair.get_value().is_empty(),
            "value unexpectedly non-empty: {:?}",
            pair.get_value()
        );
    }

    // Empty `end_key` should mean "scan to this region's end", not "scan across
    // regions".
    let mut scan_empty_end_req = ScanRequest::default();
    scan_empty_end_req.set_context(ctx_left.clone());
    scan_empty_end_req.set_start_key(inner_key(make_row_key(KEYSPACE_ID, TABLE_ID, &[])));
    scan_empty_end_req.set_limit(100);
    scan_empty_end_req.set_version(committed_read_ts);
    let scan_empty_end_resp = tikv.kv_scan(&scan_empty_end_req).unwrap();
    assert!(
        !scan_empty_end_resp.has_region_error(),
        "region_error: {:?}",
        scan_empty_end_resp.get_region_error()
    );
    assert!(
        scan_empty_end_resp.get_error().get_retryable().is_empty()
            && scan_empty_end_resp.get_error().get_abort().is_empty(),
        "scan key error: {:?}",
        scan_empty_end_resp.get_error()
    );
    let pairs = scan_empty_end_resp.get_pairs();
    assert_eq!(pairs.len(), 2, "pairs: {:?}", pairs);
    for (i, pair) in pairs.iter().enumerate() {
        assert_eq!(pair.get_key(), inner_key(full_key(i as u32)));
        assert_eq!(pair.get_value(), format!("v{i:08}").as_bytes());
    }

    // Create an expired lock (prewrite without commit) on upstream and ensure
    // kv_get/kv_scan can resolve it.
    let lock_ttl = PrewriteExt {
        lock_ttl: Duration::from_millis(1),
        ..Default::default()
    };
    let locked_full_key = full_key(100);
    let locked_inner_key = inner_key(locked_full_key.clone());
    let locked_start_ts = client.get_ts();
    client
        .prewrite_and_commit(
            vec![put_mutation(
                locked_full_key.clone(),
                b"locked_value".to_vec(),
            )],
            MutateOptions {
                start_ts: Some(locked_start_ts),
                commit_action: CommitAction::NoCommit,
                ..Default::default()
            },
            lock_ttl,
        )
        .unwrap();
    // Wait for the lock to expire, so the lock resolver can rollback it.
    std::thread::sleep(Duration::from_millis(20));
    let locked_read_ts = client.get_ts().into_inner();

    let mut ctx_right = Context::default();
    ctx_right.set_api_version(ApiVersion::V2);
    ctx_right.set_keyspace_id(KEYSPACE_ID);
    let right_region = pd_client
        .get_region(&encode_bytes(&locked_full_key))
        .expect("get region from pd");
    ctx_right.set_region_id(right_region.get_id());
    ctx_right
        .mut_region_epoch()
        .set_version(right_region.get_region_epoch().get_version());
    ctx_right
        .mut_region_epoch()
        .set_conf_ver(right_region.get_region_epoch().get_conf_ver());

    let mut locked_get_req = GetRequest::default();
    locked_get_req.set_context(ctx_right.clone());
    locked_get_req.set_key(locked_inner_key.clone());
    locked_get_req.set_version(locked_read_ts);
    let start = Instant::now();
    let locked_get_resp = loop {
        let resp = tikv.kv_get(&locked_get_req).unwrap();
        if resp.get_error().has_locked() && start.elapsed() < Duration::from_secs(30) {
            std::thread::sleep(Duration::from_millis(20));
            continue;
        }
        break resp;
    };
    assert!(
        !locked_get_resp.has_region_error(),
        "region_error: {:?}",
        locked_get_resp.get_region_error()
    );
    assert!(
        !locked_get_resp.get_error().has_locked(),
        "resp: {:?}",
        locked_get_resp
    );
    assert!(
        locked_get_resp.get_not_found(),
        "resp: {:?}",
        locked_get_resp
    );

    let mut locked_end_key = locked_inner_key.clone();
    locked_end_key.push(0);
    let mut locked_scan_req = ScanRequest::default();
    locked_scan_req.set_context(ctx_right);
    locked_scan_req.set_start_key(locked_inner_key);
    locked_scan_req.set_end_key(locked_end_key);
    locked_scan_req.set_limit(10);
    locked_scan_req.set_version(locked_read_ts);
    let start = Instant::now();
    let locked_scan_resp = loop {
        let resp = tikv.kv_scan(&locked_scan_req).unwrap();
        if resp.get_error().has_locked() && start.elapsed() < Duration::from_secs(30) {
            std::thread::sleep(Duration::from_millis(20));
            continue;
        }
        break resp;
    };
    assert!(
        !locked_scan_resp.has_region_error(),
        "region_error: {:?}",
        locked_scan_resp.get_region_error()
    );
    assert!(
        locked_scan_resp.get_error().get_retryable().is_empty()
            && locked_scan_resp.get_error().get_abort().is_empty()
            && !locked_scan_resp.get_error().has_locked(),
        "resp: {:?}",
        locked_scan_resp
    );
    assert!(
        locked_scan_resp.get_pairs().is_empty(),
        "pairs: {:?}",
        locked_scan_resp.get_pairs()
    );

    worker.shutdown();
    cluster.stop();
    oss.shutdown();
}
