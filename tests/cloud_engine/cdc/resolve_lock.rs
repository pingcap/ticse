// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    str::FromStr,
    time::{Duration, Instant},
};

use cloud_worker::CloudWorker;
use http::Uri;
use hyper::{Body, Method, Request};
use native_br::{backup, backup_worker};
use pd_client::Config as PdConfig;
use test_cloud_server::{
    ServerClusterBuilder, alloc_node_id_vec,
    client::{CommitAction, MutateOptions, PrewriteExt},
    keyspace::make_row_key,
    must_wait_result,
    oss::prepare_dfs,
    ticdc::KeyspaceTestService,
    try_wait_result,
    util::Mutation,
};
use tikv::config::TikvConfig;
use tikv_client::TimestampExt as _;
use tikv_util::config::ReadableDuration;
use txn_types::{LockType, WriteType};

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

use crate::transaction::helper::{
    get_mvcc_info, must_locked_with_properties, must_unlocked, must_written_with_properties,
};

fn has_write(info: &kvproto::kvrpcpb::MvccInfo, commit_ts: u64, op: kvproto::kvrpcpb::Op) -> bool {
    info.get_writes()
        .iter()
        .any(|w| w.commit_ts == commit_ts && w.get_type() == op)
}

#[test]
fn test_resolve_lock() {
    let (_tmp_dir, mut oss, dfs_config) = prepare_dfs("test_resolve_lock_");

    let nodes = alloc_node_id_vec(3);
    // Reuse the worker ports of two test nodes, reserved across nextest processes.
    let worker_port = 17000 + nodes[0];
    let grpc_port = 17000 + nodes[1];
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

    let key = |i: u32| make_row_key(KEYSPACE_ID, TABLE_ID, format!("k{i:08}").as_bytes());

    // Split inside the keyspace to make sure secondary keys can be on different
    // regions.
    for split_i in [50u32, 150u32] {
        client.split(&key(split_i));
    }
    cluster.wait_pd_region_min_count(4);

    // Ensure the keyspace shows up in backup.
    client.put_kv(
        0..10,
        |i| key(i as u32),
        |i| format!("v{i:08}").into_bytes(),
    );
    client.verify_data_with_ref_store();

    // Take an initial backup for replication worker to recover from.
    let rt = tokio::runtime::Runtime::new().unwrap();
    let backup_config = backup::BackupConfig {
        dfs: dfs_config.clone(),
        skip_keyspace_meta: true,
        backup_delay: ReadableDuration::millis(1),
        ..Default::default()
    };
    let backup_worker = backup_worker::BackupWorker::new(
        backup_config,
        pd_client.clone(),
        Duration::ZERO,
        Duration::from_secs(1),
    );
    rt.block_on(backup_worker.instant_backup())
        .expect("instant_backup");

    // Start a CloudWorker with replication worker enabled.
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
    worker_conf.replication_worker.enable_resolve_lock = true;
    worker_conf.replication_worker.grpc_addr = format!("127.0.0.1:{grpc_port}");
    worker_conf.replication_worker.advertise_addr =
        worker_conf.replication_worker.grpc_addr.clone();
    worker_conf.replication_worker.sync_interval = ReadableDuration::secs(1);
    worker_conf.replication_worker.report_region_interval = ReadableDuration::secs(1);
    worker_conf.replication_worker.merged_engine.mem_table_size = cluster.get_mem_table_size();
    let merged_store_id = worker_conf.replication_worker.merged_engine.merged_store_id;

    let mut worker = CloudWorker::new(worker_conf.clone(), None, 2, pd_client.clone());
    worker.start();

    // Add keyspace to replication worker using an in-process test PD + mock TiCDC.
    let keyspace_svc = KeyspaceTestService::new(
        KEYSPACE_ID,
        merged_store_id,
        worker_conf.replication_worker.advertise_addr.clone(),
    );

    let mut connector = hyper::client::HttpConnector::new();
    connector.set_connect_timeout(Some(Duration::from_secs(5)));
    let http = hyper::Client::builder().build(connector);
    let add_keyspace_uri = Uri::from_str(&format!(
        "http://{}/cdc/keyspace?keyspace_id={KEYSPACE_ID}",
        worker.addr()
    ))
    .unwrap();
    let add_keyspace_body = format!(
        r#"{{"pd_url":"{}","cdc_addr":"{}"}}"#,
        keyspace_svc.pd_url(),
        keyspace_svc.cdc_addr()
    );
    let req = Request::builder()
        .method(Method::POST)
        .uri(add_keyspace_uri)
        .body(Body::from(add_keyspace_body))
        .unwrap();
    let resp = rt
        .block_on(http.request(req))
        .unwrap_or_else(|err| panic!("add keyspace on CloudWorker {}: {err}", worker.addr()));
    assert!(resp.status().is_success(), "add keyspace failed");

    // Wait until the replication worker store is registered to the test PD.
    must_wait_result(
        || {
            let stores = keyspace_svc
                .pd_client_ext()
                .get_all_stores(true)
                .map_err(|e| format!("{e:?}"))?;
            if stores.iter().any(|s| s.get_id() == merged_store_id) {
                Ok(())
            } else {
                Err(format!("store {merged_store_id} not registered yet"))
            }
        },
        10,
        || "wait replication worker store registered".into(),
    );
    let rep_txn_client = rt.block_on(keyspace_svc.new_txn_client());

    // Create 3 transaction states on upstream:
    // 1) not committed
    // 2) partially committed (primary committed, secondary locks left)
    // 3) fully committed
    let no_commit_keys = [10u32, 60, 160].map(|i| key(i));
    let partial_keys = [20u32, 70, 170].map(|i| key(i));
    let full_commit_keys = [30u32, 80, 180].map(|i| key(i));

    let lock_ttl = PrewriteExt {
        lock_ttl: Duration::from_millis(1),
        ..Default::default()
    };

    let start_ts_no_commit = client.get_ts();
    let no_commit_muts = no_commit_keys
        .iter()
        .enumerate()
        .map(|(idx, k)| put_mutation(k.clone(), format!("no_commit_v{idx}").into_bytes()))
        .collect::<Vec<_>>();
    client
        .prewrite_and_commit(
            no_commit_muts,
            MutateOptions {
                start_ts: Some(start_ts_no_commit),
                commit_action: CommitAction::NoCommit,
                ..Default::default()
            },
            lock_ttl,
        )
        .unwrap();

    let start_ts_partial = client.get_ts();
    let partial_muts = partial_keys
        .iter()
        .enumerate()
        .map(|(idx, k)| put_mutation(k.clone(), format!("partial_v{idx}").into_bytes()))
        .collect::<Vec<_>>();
    let commit_ts_partial = client
        .prewrite_and_commit(
            partial_muts,
            MutateOptions {
                start_ts: Some(start_ts_partial),
                commit_action: CommitAction::AsyncCommitSecondaryKeys(Duration::MAX),
                ..Default::default()
            },
            lock_ttl,
        )
        .unwrap();

    let start_ts_full = client.get_ts();
    let full_muts = full_commit_keys
        .iter()
        .enumerate()
        .map(|(idx, k)| put_mutation(k.clone(), format!("full_v{idx}").into_bytes()))
        .collect::<Vec<_>>();
    let commit_ts_full = client
        .prewrite_and_commit(
            full_muts,
            MutateOptions {
                start_ts: Some(start_ts_full),
                commit_action: CommitAction::SyncCommit,
                ..Default::default()
            },
            lock_ttl,
        )
        .unwrap();
    let scan_ts = tikv_client::Timestamp::from_version(commit_ts_full.into_inner());

    // Sanity check initial states.
    for k in no_commit_keys.iter() {
        must_locked_with_properties(
            &mut client,
            k,
            &no_commit_keys[0],
            start_ts_no_commit,
            LockType::Put,
        );
    }
    {
        must_unlocked(&mut client, &partial_keys[0]);
        must_written_with_properties(
            &mut client,
            &partial_keys[0],
            start_ts_partial,
            commit_ts_partial,
            WriteType::Put,
        );
    }
    for k in partial_keys.iter().skip(1) {
        must_locked_with_properties(
            &mut client,
            k,
            &partial_keys[0],
            start_ts_partial,
            LockType::Put,
        );
    }
    for k in full_commit_keys.iter() {
        must_unlocked(&mut client, k);
        must_written_with_properties(
            &mut client,
            k,
            start_ts_full,
            commit_ts_full,
            WriteType::Put,
        );
    }

    // Send scan-lock requests to replication worker and wait until it resolves them
    // upstream.
    let wait_start = Instant::now();
    try_wait_result(
        || -> Result<(), String> {
            let locks = rt
                .block_on(rep_txn_client.scan_locks(&scan_ts, .., 1024))
                .map_err(|e| format!("scan_locks failed: {e:?}"))?;
            assert!(locks.is_empty(), "locks: {:?}", locks); // Replication worker always return empty.

            for k in no_commit_keys.iter() {
                let Some(info) = get_mvcc_info(&mut client, k) else {
                    return Err("no-commit key mvcc info missing".into());
                };
                if info.has_lock() {
                    return Err("no-commit lock still exists".into());
                }
                if !has_write(
                    &info,
                    start_ts_no_commit.into_inner(),
                    kvproto::kvrpcpb::Op::Rollback,
                ) {
                    return Err("no-commit rollback record missing".into());
                }
            }

            for k in partial_keys.iter() {
                let Some(info) = get_mvcc_info(&mut client, k) else {
                    return Err("partial-commit key mvcc info missing".into());
                };
                if info.has_lock() {
                    return Err("partial-commit lock still exists".into());
                }
                if !has_write(
                    &info,
                    commit_ts_partial.into_inner(),
                    kvproto::kvrpcpb::Op::Put,
                ) {
                    return Err("partial-commit write record missing".into());
                }
            }

            Ok(())
        },
        30,
    )
    .unwrap_or_else(|e| {
        panic!(
            "wait for scan locks timed out after {:?}: {:?}",
            wait_start.elapsed(),
            e
        )
    });

    // Final assertions (ref store verification ensures full-commit and
    // partial-commit apply).
    for k in no_commit_keys.iter() {
        must_unlocked(&mut client, k);
        must_written_with_properties(
            &mut client,
            k,
            start_ts_no_commit,
            start_ts_no_commit,
            WriteType::Rollback,
        );
    }
    for k in partial_keys.iter() {
        must_unlocked(&mut client, k);
        must_written_with_properties(
            &mut client,
            k,
            start_ts_partial,
            commit_ts_partial,
            WriteType::Put,
        );
    }

    client.verify_data_with_ref_store();

    worker.shutdown();
    cluster.stop();
    oss.shutdown();
}
