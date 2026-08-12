// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::{thread, time::Duration};

use api_version::ApiV2;
use bytes::Bytes;
use futures::executor::block_on;
use kvproto::kvrpcpb::{self, ResolveLockRequest, ResolveLockResponse};
use rfstore::store::test_util::assert_stale_prepare_txn_file_result_is_ignored_after_registration;
use security::SecurityConfig;
use test_cloud_server::{
    ServerClusterBuilder, TikvWorkerOptions, alloc_node_id_vec,
    client::{
        ClusterClient, ClusterClientOptions, Error as ClientError, RequestOptions, TxnMutations,
        TxnWriteMethod,
    },
    oss::prepare_dfs,
    util::Mutation,
};
use test_pd_client::PdWrapper;
use tikv_util::{future::block_on_timeout, time::Instant};
use tokio::sync::oneshot::error::TryRecvError;
use txn_types::TimeStamp;

use crate::cases::cfg_notify_once;

const KEYSPACE_ID: u32 = 1;
const FAILPOINT_WAIT_TIMEOUT: Duration = Duration::from_secs(10);

#[test]
fn test_stale_prepare_txn_file_result_is_ignored_after_registration() {
    test_util::init_log_for_test();
    assert_stale_prepare_txn_file_result_is_ignored_after_registration();
}

#[test]
fn test_txn_file_conflict_scan_waits_for_overlapping_apply() {
    // Follow-up coverage for cloud-storage-engine#5705. Txn-file conflict
    // detection shares the WRITE_CF delta iterator and therefore uses its Skip
    // policy. That is safe here because the txn-file region latch waits for a
    // prior overlapping apply before starting the scan; this test pins both
    // that ordering and the resulting conflict visibility.
    test_util::init_log_for_test();

    let (_temp_dir, mut oss, dfs_config) = prepare_dfs("txn_file_conflict_scan_latch");
    let pd_wrapper = PdWrapper::new_test(1, &SecurityConfig::default(), None);
    let mut cluster = ServerClusterBuilder::new(alloc_node_id_vec(1), |_, conf| {
        conf.dfs = dfs_config.clone();
    })
    .pd(pd_wrapper)
    .build();
    cluster.start_tikv_workers(alloc_node_id_vec(1), TikvWorkerOptions::default());
    cluster.wait_region_replicated(&[], 1);

    let mut txn_file_client = cluster.new_client_opt(ClusterClientOptions {
        txn_file_max_chunk_size: Some(1024),
        ..Default::default()
    });
    txn_file_client.split_keyspace(KEYSPACE_ID);
    let mut writer_client = cluster.new_client();

    let key = txn_file_key(0);
    let txn_file_start_ts = txn_file_client.get_ts();
    let txn_file_mutations = block_on(TxnMutations::build(
        vec![Mutation {
            key: Bytes::from(key.clone()),
            value: Bytes::from_static(b"txn-file-value"),
            op: kvrpcpb::Op::Put,
            ..Default::default()
        }],
        TxnWriteMethod::FileBased,
        txn_file_client.txn_file_helper(),
    ))
    .unwrap();

    // Prepare a newer normal transaction, then pause its commit after apply
    // completes but before the scheduler releases its key latch.
    let writer_start_ts = writer_client.get_ts();
    let writer_mutations = TxnMutations::from_normal(vec![Mutation {
        key: Bytes::from(key.clone()),
        value: Bytes::from_static(b"newer-value"),
        op: kvrpcpb::Op::Put,
        ..Default::default()
    }]);
    writer_client
        .kv_prewrite(
            writer_mutations.primary(),
            None,
            writer_mutations.clone(),
            writer_start_ts,
        )
        .unwrap();
    let writer_commit_ts = writer_client.get_ts();

    let (writer_applied, _writer_applied_guard) = cfg_notify_once("scheduler_async_write_finish");
    let (txn_latch_blocked, _txn_latch_blocked_guard) =
        cfg_notify_once("txn_scheduler_acquire_fail");
    let (mut conflict_scan_started, _conflict_scan_started_guard) =
        cfg_notify_once("txn::before_get_txn_file_conflict_write");

    let writer = thread::spawn(move || {
        writer_client.kv_commit(writer_mutations, writer_start_ts, writer_commit_ts, false)
    });
    let resume_writer = block_on_timeout(writer_applied, FAILPOINT_WAIT_TIMEOUT)
        .expect("timed out waiting for the overlapping commit to finish apply")
        .expect("overlapping-commit failpoint callback was dropped");

    let txn_file_prewrite = thread::spawn(move || {
        txn_file_client.kv_prewrite(
            txn_file_mutations.primary(),
            None,
            txn_file_mutations,
            txn_file_start_ts,
        )
    });

    // The request reached the scheduler but could not acquire the txn-file
    // region latch while the overlapping commit still held its normal latch.
    block_on_timeout(txn_latch_blocked, FAILPOINT_WAIT_TIMEOUT)
        .expect("timed out waiting for the txn-file command to block on the region latch")
        .expect("txn-file latch failpoint callback was dropped")
        .send(())
        .unwrap();
    match conflict_scan_started.try_recv() {
        Err(TryRecvError::Empty) => {}
        Ok(resume_scan) => {
            let _ = resume_scan.send(());
            panic!("txn-file conflict scan started before overlapping apply released its latch");
        }
        Err(TryRecvError::Closed) => panic!("conflict-scan failpoint closed unexpectedly"),
    }

    resume_writer.send(()).unwrap();
    let resume_scan = block_on_timeout(conflict_scan_started, FAILPOINT_WAIT_TIMEOUT)
        .expect("timed out waiting for the txn-file conflict scan to start")
        .expect("conflict-scan failpoint callback was dropped");
    resume_scan.send(()).unwrap();

    let actual_commit_ts = writer.join().unwrap().unwrap();
    assert_eq!(actual_commit_ts, writer_commit_ts);
    let err = txn_file_prewrite.join().unwrap().unwrap_err();
    match err {
        ClientError::WriteConflict(conflict) => {
            assert_eq!(conflict.get_start_ts(), txn_file_start_ts.into_inner());
            assert_eq!(
                conflict.get_conflict_commit_ts(),
                writer_commit_ts.into_inner()
            );
        }
        err => panic!("expected write conflict, got {:?}", err),
    }

    cluster.stop();
    oss.shutdown();
}

#[test]
fn test_txn_file_resolve_lock_retries_after_stale_missing_snapshot() {
    test_util::init_log_for_test();

    let before_schedule_fp = "txn::before_schedule_txn_file_cmd";

    let (_temp_dir, mut oss, dfs_config) = prepare_dfs("txn_file_stale_resolve");
    let pd_wrapper = PdWrapper::new_test(1, &SecurityConfig::default(), None);
    let mut cluster = ServerClusterBuilder::new(alloc_node_id_vec(1), |_, conf| {
        conf.dfs = dfs_config.clone();
    })
    .pd(pd_wrapper)
    .build();
    cluster.start_tikv_workers(alloc_node_id_vec(1), TikvWorkerOptions::default());
    cluster.wait_region_replicated(&[], 1);
    let mut client = cluster.new_client_opt(ClusterClientOptions {
        txn_file_max_chunk_size: Some(1024),
        ..Default::default()
    });
    client.split_keyspace(KEYSPACE_ID);

    let key = txn_file_key(0);
    let value = b"txn-file-stale-resolve-lock".to_vec();
    let start_ts = client.get_ts();
    let commit_ts = client.get_ts();

    let (rx, _before_schedule_guard) = cfg_notify_once(before_schedule_fp);
    let mut stale_resolve_client = cluster.new_client();
    let resolve_key = key.clone();
    let h = thread::spawn(move || {
        send_txn_file_resolve_lock(&mut stale_resolve_client, &resolve_key, start_ts, commit_ts)
    });

    let tx = rx.blocking_recv().unwrap();

    prewrite_txn_file_put(&mut client, key.clone(), value.clone(), start_ts);
    assert_ne!(
        get_key_without_resolving_locks(&mut client, &key),
        Some(value.clone()),
        "prewritten txn-file lock should block reads before resolve"
    );

    tx.send(()).unwrap();
    let resp = h.join().unwrap();
    assert!(
        resp.has_region_error() && resp.get_region_error().has_stale_command(),
        "resp {:?}",
        resp
    );
    assert_ne!(
        get_key_without_resolving_locks(&mut client, &key),
        Some(value.clone()),
        "stale resolve lock must not commit the txn-file lock"
    );

    let resp = send_txn_file_resolve_lock(&mut client, &key, start_ts, commit_ts);
    assert!(
        !resp.has_region_error() && !resp.has_error(),
        "resp {:?}",
        resp
    );
    assert_eq!(client.get_key_version(&key, u64::MAX).unwrap(), Some(value));

    fail::remove(before_schedule_fp);
    cluster.stop();
    oss.shutdown();
}

fn prewrite_txn_file_put(
    client: &mut ClusterClient,
    key: Vec<u8>,
    value: Vec<u8>,
    start_ts: TimeStamp,
) {
    let txn_muts = block_on(TxnMutations::build(
        vec![Mutation {
            key: Bytes::from(key.clone()),
            value: Bytes::from(value),
            op: kvrpcpb::Op::Put,
            ..Default::default()
        }],
        TxnWriteMethod::FileBased,
        client.txn_file_helper(),
    ))
    .unwrap();
    client
        .kv_prewrite(txn_muts.primary(), None, txn_muts, start_ts)
        .unwrap();
}

fn send_txn_file_resolve_lock(
    client: &mut ClusterClient,
    key: &[u8],
    start_ts: TimeStamp,
    commit_ts: TimeStamp,
) -> ResolveLockResponse {
    let region = client.get_region_by_key(key);
    let ctx = client.new_rpc_ctx(region.id, key).unwrap();
    let kv_client = client.get_kv_client(ctx.get_peer().get_store_id());

    let mut txn_info = kvrpcpb::TxnInfo::default();
    txn_info.set_txn(start_ts.into_inner());
    txn_info.set_status(commit_ts.into_inner());
    txn_info.set_is_txn_file(true);

    let mut req = ResolveLockRequest::new();
    req.set_context(ctx);
    req.set_txn_infos(vec![txn_info].into());
    kv_client.kv_resolve_lock(&req).unwrap()
}

fn get_key_without_resolving_locks(client: &mut ClusterClient, key: &[u8]) -> Option<Vec<u8>> {
    client
        .get_key_version_opt(
            key,
            u64::MAX,
            Instant::now(),
            &RequestOptions::no_resolve_lock(),
        )
        .unwrap()
        .0
}

fn txn_file_key(i: usize) -> Vec<u8> {
    let mut key = ApiV2::get_keyspace_prefix_by_id(KEYSPACE_ID);
    key.extend(format!("txn_file_key_{i:08}").into_bytes());
    key
}
