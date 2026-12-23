// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::{panic::AssertUnwindSafe, thread, time::Duration};

use api_version::ApiV2;
use bytes::Bytes;
use cloud_encryption::EncryptionState;
use futures::executor::block_on;
use kvengine::{
    EXTRA_CF, LOCK_CF, UserMeta, WRITE_CF, encode_extra_txn_status_key,
    table::{InnerKey, TxnCtx, TxnFile, TxnFileId},
};
use kvproto::kvrpcpb::{self, ResolveLockRequest, ResolveLockResponse};
use rfstore::store::test_util::assert_stale_prepare_txn_file_result_is_ignored_after_registration;
use security::SecurityConfig;
use test_cloud_server::{
    ServerClusterBuilder, TikvWorkerOptions, alloc_node_id_vec,
    client::{
<<<<<<< HEAD
        ClusterClient, ClusterClientOptions, Error as ClientError, RequestOptions, TxnMutations,
=======
        ClusterClient, ClusterClientOptions, PrimaryFilter, RequestOptions, TxnMutations,
>>>>>>> 1b0bd3f663 (storage: fix optimistic txn-file prewrite ignoring in-memory pessimistic locks (#7488))
        TxnWriteMethod,
    },
    oss::prepare_dfs,
    try_wait,
    util::{Mutation, scan_locks_from_storage},
};
use test_pd_client::PdWrapper;
<<<<<<< HEAD
use tikv_util::{future::block_on_timeout, time::Instant};
use tokio::sync::oneshot::error::TryRecvError;
use txn_types::{Lock, LockType, TimeStamp};
=======
use tikv_util::{defer, time::Instant};
use txn_types::{Key, Lock, LockType, TimeStamp};
>>>>>>> 1b0bd3f663 (storage: fix optimistic txn-file prewrite ignoring in-memory pessimistic locks (#7488))

use crate::cases::{cfg_notify_after, cfg_notify_once};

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

#[test]
fn test_txn_file_latch_blocks_conflicting_memory_lock_between_batches() {
    test_util::init_log_for_test();
    let (_temp_dir, mut oss, dfs_config) = prepare_dfs("txn-file-memory-lock-between-batches");
    let node_ids = alloc_node_id_vec(1);
    let pd_wrapper = PdWrapper::new_test(1, &SecurityConfig::default(), None);
    let mut cluster = ServerClusterBuilder::new(node_ids.clone(), |_, conf| {
        conf.dfs = dfs_config.clone();
        conf.pessimistic_txn.pipelined = true;
        conf.pessimistic_txn.in_memory = Some(true);
        conf.storage.scheduler_worker_pool_size = 4;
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

    let left = txn_file_key(0);
    let right = txn_file_key(100);
    let gap = txn_file_key(5);
    let region = client.get_region_by_key(&left);
    assert_eq!(client.get_region_id(&right), region.id);
    let mut ctx = client.new_rpc_ctx(region.id, &left).unwrap();
    ctx.set_max_execution_duration_ms(60_000);
    let rpc = client.get_kv_client(ctx.get_peer().get_store_id());
    let make_lock_request = |keys: &[Vec<u8>], start_ts: TimeStamp, for_update_ts: TimeStamp| {
        let mut req = kvrpcpb::PessimisticLockRequest::new();
        req.set_context(ctx.clone());
        req.set_mutations(
            keys.iter()
                .map(|key| {
                    let mut mutation = kvrpcpb::Mutation::new();
                    mutation.set_op(kvrpcpb::Op::PessimisticLock);
                    mutation.set_key(key.clone());
                    mutation
                })
                .collect(),
        );
        req.set_primary_lock(keys[0].clone());
        req.set_start_version(start_ts.into_inner());
        req.set_for_update_ts(for_update_ts.into_inner());
        req.set_lock_ttl(120_000);
        req.set_wait_timeout(-1);
        req
    };
    let timeout = |secs| grpcio::CallOption::default().timeout(Duration::from_secs(secs));

    // Seed 65 memory-only locks inside the sparse file range so the scan
    // must continue past its first 64-key batch.
    let initial_keys = (10..=74).map(txn_file_key).collect::<Vec<_>>();
    let initial_ts = client.get_ts();
    let initial_for_update_ts = client.get_ts();
    let resp = rpc
        .kv_pessimistic_lock_opt(
            &make_lock_request(&initial_keys, initial_ts, initial_for_update_ts),
            timeout(10),
        )
        .unwrap();
    assert!(
        !resp.has_region_error() && resp.get_errors().is_empty(),
        "{:?}",
        resp
    );
    let txn_ext = cluster.get_txn_ext(region.id).unwrap();
    {
        let locks = txn_ext.pessimistic_locks.read();
        assert_eq!(locks.len(), initial_keys.len());
        for key in &initial_keys {
            let (lock, deleted) = locks.get(&Key::from_raw(key)).unwrap();
            assert_eq!(lock.start_ts, initial_ts);
            assert!(!deleted);
        }
    }
    let (persisted, _) = scan_locks_from_storage(&cluster, &region, None, None, 1);
    assert!(persisted.is_empty());

    let file_ts = client.get_ts();
    let file_keys = [left.clone(), right.clone()];
    let value = Bytes::from_static(b"file-value");
    let file_muts = block_on(TxnMutations::build(
        file_keys
            .iter()
            .map(|key| Mutation {
                key: Bytes::from(key.clone()),
                value: value.clone(),
                op: kvrpcpb::Op::Put,
                ..Default::default()
            })
            .collect(),
        vec![],
        TxnWriteMethod::FileBased,
        client.txn_file_helper(),
    ))
    .unwrap();
    let mut prewrite = kvrpcpb::PrewriteRequest::new();
    prewrite.set_context(ctx.clone());
    prewrite.set_primary_lock(left.clone());
    prewrite.set_start_version(file_ts.into_inner());
    prewrite.set_lock_ttl(120_000);
    prewrite.set_min_commit_ts(file_ts.into_inner() + 1);
    file_muts.set_prewrite_req(&mut prewrite);
    assert!(prewrite.get_mutations().is_empty());
    assert!(!prewrite.get_txn_file_chunks().is_empty());

    let gap_ts = client.get_ts();
    let gap_for_update_ts = client.get_ts();
    let gap_request = make_lock_request(std::slice::from_ref(&gap), gap_ts, gap_for_update_ts);
    let contender_ts = client.get_ts();
    let contender_for_update_ts = client.get_ts();
    let contender_request = make_lock_request(
        std::slice::from_ref(&left),
        contender_ts,
        contender_for_update_ts,
    );
    let timer = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .unwrap();

    thread::scope(|scope| {
        let (arrival, scan_guard) = cfg_notify_once("txn::txn_file_after_memory_lock_scan_batch");
        let prewrite_rpc = rpc.clone();
        let file = scope.spawn(move || prewrite_rpc.kv_prewrite_opt(&prewrite, timeout(60)));
        let resume = timer
            .block_on(async { tokio::time::timeout(Duration::from_secs(10), arrival).await })
            .expect("file prewrite should reach the scan batch boundary")
            .unwrap();

        // A key behind the scan cursor may be locked if it is absent from
        // the file. This also proves the read guard has been released.
        let resp = rpc
            .kv_pessimistic_lock_opt(&gap_request, timeout(10))
            .unwrap();
        assert!(
            !resp.has_region_error() && resp.get_errors().is_empty(),
            "{:?}",
            resp
        );
        {
            let locks = txn_ext.pessimistic_locks.read();
            let (lock, deleted) = locks.get(&Key::from_raw(&gap)).unwrap();
            assert_eq!(lock.start_ts, gap_ts);
            assert!(!deleted);
            assert_eq!(locks.len(), initial_keys.len() + 1);
        }
        assert!(!file.is_finished());
        assert!(
            cluster
                .get_snap(node_ids[0], &left)
                .get_lock_txn_file(file_ts.into_inner())
                .is_none()
        );

        // A key in the file must wait on the scheduler latch even though
        // the scan has also passed that key.
        let latch_fp = "txn_scheduler_acquire_fail";
        let (latch_tx, latch_rx) = std::sync::mpsc::channel();
        fail::cfg_callback(latch_fp, move || {
            let _ = latch_tx.send(());
        })
        .unwrap();
        defer!(fail::remove(latch_fp));
        let contender_rpc = rpc.clone();
        let contender = scope
            .spawn(move || contender_rpc.kv_pessimistic_lock_opt(&contender_request, timeout(60)));
        latch_rx
            .recv_timeout(Duration::from_secs(10))
            .expect("conflicting request should wait on the txn-file latch");
        assert!(!contender.is_finished());
        assert!(
            txn_ext
                .pessimistic_locks
                .read()
                .get(&Key::from_raw(&left))
                .is_none()
        );

        // Complete prewrite. The woken contender must see the applied file
        // lock and return a key error instead of adding its own memory lock.
        resume.send(()).unwrap();
        drop(scan_guard);
        let resp = file.join().unwrap().unwrap();
        assert!(
            !resp.has_region_error() && resp.get_errors().is_empty(),
            "{:?}",
            resp
        );
        let resp = contender.join().unwrap().unwrap();
        assert!(!resp.has_region_error(), "{:?}", resp);
        assert_eq!(resp.get_errors().len(), 1, "{:?}", resp);
        let err = &resp.get_errors()[0];
        assert!(err.has_locked(), "{:?}", err);
        let lock = err.get_locked();
        assert_eq!(lock.get_key(), left.as_slice());
        assert_eq!(lock.get_lock_version(), file_ts.into_inner());
        assert!(lock.get_is_txn_file(), "{:?}", lock);
        assert!(
            txn_ext
                .pessimistic_locks
                .read()
                .get(&Key::from_raw(&left))
                .is_none()
        );
    });

    // Finish all transactions and verify the file values and lock cleanup.
    let mut commit = kvrpcpb::CommitRequest::new();
    commit.set_context(ctx);
    commit.set_keys(vec![left.clone()].into());
    commit.set_start_version(file_ts.into_inner());
    commit.set_commit_version(client.get_ts().into_inner());
    commit.set_is_txn_file(true);
    let resp = rpc.kv_commit_opt(&commit, timeout(10)).unwrap();
    assert!(!resp.has_region_error() && !resp.has_error(), "{:?}", resp);
    for (keys, start_ts, for_update_ts) in [
        (initial_keys, initial_ts, initial_for_update_ts),
        (vec![gap], gap_ts, gap_for_update_ts),
    ] {
        let errors = client
            .kv_pessimistic_rollback(keys, start_ts, for_update_ts)
            .unwrap();
        assert!(errors.is_empty(), "{:?}", errors);
    }
    assert!(txn_ext.pessimistic_locks.read().is_empty());
    assert!(
        cluster
            .get_snap(node_ids[0], &left)
            .get_lock_txn_file(file_ts.into_inner())
            .is_none()
    );
    let read_ts = client.get_ts().into_inner();
    for key in file_keys {
        assert_eq!(
            client.get_key_version(&key, read_ts).unwrap(),
            Some(value.to_vec())
        );
    }
    cluster.stop();
    oss.shutdown();
}

#[rstest::rstest]
#[case::before_regroup(false)]
#[case::during_regroup(true)]
fn test_txn_file_merge_retry_latches_newly_covered_key(#[case] merge_during_regroup: bool) {
    test_util::init_log_for_test();
    let (_temp_dir, mut oss, dfs_config) = prepare_dfs("txn-file-merge-retry");
    let node_ids = alloc_node_id_vec(1);
    let pd_wrapper = PdWrapper::new_test(1, &SecurityConfig::default(), None);
    let mut cluster = ServerClusterBuilder::new(node_ids.clone(), |_, conf| {
        conf.dfs = dfs_config.clone();
        conf.pessimistic_txn.pipelined = true;
        conf.pessimistic_txn.in_memory = Some(true);
        conf.storage.scheduler_worker_pool_size = 4;
    })
    .pd(pd_wrapper)
    .build();
    cluster.start_tikv_workers(alloc_node_id_vec(1), TikvWorkerOptions::default());
    cluster.wait_region_replicated(&[], 1);
    cluster.get_pd_client().disable_default_operator();
    let mut client = cluster.new_client();
    client.split_keyspace(KEYSPACE_ID);
    client.try_split_by_pd(&txn_file_key(100), 20).unwrap();
    client.try_split_by_pd(&txn_file_key(250), 20).unwrap();

    let left = txn_file_key(10);
    let exposed = txn_file_key(110);
    let right = txn_file_key(190);
    let last = txn_file_key(230);
    let gap = txn_file_key(115);
    let file_keys = [left.clone(), exposed.clone(), right, last.clone()];
    let value = Bytes::from(vec![b'v'; 256]);
    let mut writer = cluster.new_client_opt(ClusterClientOptions {
        txn_file_max_chunk_size: Some(1024),
        req_timeout: Duration::from_secs(120),
        ..Default::default()
    });
    let file_muts = block_on(TxnMutations::build(
        file_keys
            .iter()
            .map(|key| Mutation {
                key: Bytes::from(key.clone()),
                value: value.clone(),
                op: kvrpcpb::Op::Put,
                ..Default::default()
            })
            .collect(),
        vec![],
        TxnWriteMethod::FileBased,
        writer.txn_file_helper(),
    ))
    .unwrap();
    let TxnMutations::Chunks { chunks, .. } = &file_muts else {
        panic!("expected txn-file mutations");
    };
    assert_eq!(chunks.len(), 2);
    assert_eq!(
        chunks[0].keys,
        file_keys[..3]
            .iter()
            .cloned()
            .map(Bytes::from)
            .collect::<Vec<_>>()
    );
    assert_eq!(chunks[1].keys, vec![Bytes::from(last.clone())]);
    let chunk_a = chunks[0].chunk_id;
    let chunk_b = chunks[1].chunk_id;

    // The first chunk crosses the Region boundary. The second chunk only
    // belongs to the source Region. Populate the writer's own Region cache.
    let target = writer.get_region_by_key(&left);
    let source = writer.get_region_by_key(&exposed);
    assert_ne!(target.id, source.id);
    assert_eq!(writer.get_region_id(&last), source.id);
    let groups = file_muts
        .group_by_regions(&mut writer, PrimaryFilter::All)
        .unwrap();
    assert_eq!(groups.len(), 2);
    for ((id_ver, group), (region, expected_chunks)) in groups
        .iter()
        .zip([(&target, vec![chunk_a]), (&source, vec![chunk_a, chunk_b])])
    {
        assert_eq!(*id_ver, region.id_ver());
        let mut req = kvrpcpb::PrewriteRequest::new();
        group.set_prewrite_req(&mut req);
        assert_eq!(req.get_txn_file_chunks(), expected_chunks.as_slice());
    }

    let file_ts = client.get_ts();
    let old_ctx = writer.new_rpc_ctx(source.id, &exposed).unwrap();
    let old_rpc = writer.get_kv_client(old_ctx.get_peer().get_store_id());
    let mut stale_get = kvrpcpb::GetRequest::new();
    stale_get.set_context(old_ctx);
    stale_get.set_key(exposed.clone());
    stale_get.set_version(file_ts.into_inner());
    let initial_keys = (120..=184).map(txn_file_key).collect::<Vec<_>>();
    let timeout = |secs| grpcio::CallOption::default().timeout(Duration::from_secs(secs));
    let timer = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .unwrap();
    let wait_for_pause =
        |arrival: tokio::sync::oneshot::Receiver<tokio::sync::oneshot::Sender<()>>| {
            timer
                .block_on(async { tokio::time::timeout(Duration::from_secs(20), arrival).await })
                .expect("expected failpoint to be reached")
                .unwrap()
        };

    let file_muts_for_write = file_muts.clone();
    let (initial_ts, initial_for_update_ts, gap_ts, gap_for_update_ts) = thread::scope(|scope| {
        let (arrival, rpc_guard) = cfg_notify_after("client::before_prewrite_rpc", 1);
        let file = scope.spawn(move || {
            writer.kv_prewrite_with_retry_opt(
                file_muts_for_write.primary(),
                None,
                file_muts_for_write,
                file_ts,
                false,
                120_000,
                TimeStamp::zero(),
            )
        });
        let resume = wait_for_pause(arrival);

        let old_file = cluster
            .get_snap(node_ids[0], &left)
            .get_lock_txn_file(file_ts.into_inner())
            .unwrap();
        assert_eq!(old_file.chunk_ids(), vec![chunk_a]);
        assert!(
            old_file
                .contains_key(InnerKey::from_outer_key(&left))
                .unwrap()
        );
        assert!(
            !old_file
                .contains_key(InnerKey::from_outer_key(&exposed))
                .unwrap()
        );
        assert!(
            cluster
                .get_snap(node_ids[0], &exposed)
                .get_lock_txn_file(file_ts.into_inner())
                .is_none()
        );

        if merge_during_regroup {
            // Remove the old source Region, then split the replacement between
            // A and B. The writer has cached neither resulting Region.
            assert!(client.try_merge_and_wait(&exposed, &txn_file_key(250), 20));
            client.clear_region_cache();
            client.try_split_by_pd(&txn_file_key(210), 20).unwrap();
        } else {
            assert!(client.try_merge_and_wait(&exposed, &left, 20));
        }

        // Ensure the paused secondary RPC will get RegionNotFound and invalidate
        // the original source cache entry before regrouping its chunks.
        assert!(try_wait(
            || {
                old_rpc
                    .kv_get_opt(&stale_get, timeout(2))
                    .is_ok_and(|resp| {
                        resp.has_region_error() && resp.get_region_error().has_region_not_found()
                    })
            },
            20
        ));

        let resume = if merge_during_regroup {
            // The first cache miss locates A's source-side keys. The second
            // miss is for B, which is now outside both cached Regions. Merge
            // while that lookup is paused so B sees the new target epoch. The
            // old A-only batches must be regrouped before the B-only batch
            // is sent, widening A's lock under its own scheduler latch.
            let (arrival, cache_guard) = cfg_notify_after("client::before_get_region_from_pd", 1);
            resume.send(()).unwrap();
            let resume = wait_for_pause(arrival);
            assert!(client.try_merge_and_wait(&exposed, &left, 20));
            assert!(client.try_merge_and_wait(&last, &left, 20));
            drop(cache_guard);
            resume
        } else {
            resume
        };
        drop(rpc_guard);

        client.clear_region_cache();
        let merged = client.get_region_by_key(&left);
        assert_eq!(merged.id, target.id);
        assert!(merged.epoch.version > target.epoch.version);
        assert_eq!(client.get_region_id(&exposed), merged.id);
        assert_eq!(client.get_region_id(&last), merged.id);
        let clipped = cluster
            .get_snap(node_ids[0], &exposed)
            .get_lock_txn_file(file_ts.into_inner())
            .unwrap();
        assert_eq!(clipped.chunk_ids(), vec![chunk_a]);
        assert!(
            !clipped
                .contains_key(InnerKey::from_outer_key(&exposed))
                .unwrap()
        );

        // Seed enough disjoint memory-only locks after the newly exposed key
        // to pause the widening prewrite after its scan has passed that key.
        let mut ctx = client.new_rpc_ctx(merged.id, &exposed).unwrap();
        ctx.set_max_execution_duration_ms(60_000);
        let rpc = client.get_kv_client(ctx.get_peer().get_store_id());
        let make_lock_request =
            |keys: &[Vec<u8>], start_ts: TimeStamp, for_update_ts: TimeStamp| {
                let mut req = kvrpcpb::PessimisticLockRequest::new();
                req.set_context(ctx.clone());
                req.set_mutations(
                    keys.iter()
                        .map(|key| {
                            let mut mutation = kvrpcpb::Mutation::new();
                            mutation.set_op(kvrpcpb::Op::PessimisticLock);
                            mutation.set_key(key.clone());
                            mutation
                        })
                        .collect(),
                );
                req.set_primary_lock(keys[0].clone());
                req.set_start_version(start_ts.into_inner());
                req.set_for_update_ts(for_update_ts.into_inner());
                req.set_lock_ttl(120_000);
                req.set_wait_timeout(-1);
                req
            };
        let initial_ts = client.get_ts();
        let initial_for_update_ts = client.get_ts();
        let resp = rpc
            .kv_pessimistic_lock_opt(
                &make_lock_request(&initial_keys, initial_ts, initial_for_update_ts),
                timeout(10),
            )
            .unwrap();
        assert!(
            !resp.has_region_error() && resp.get_errors().is_empty(),
            "{:?}",
            resp
        );
        let txn_ext = cluster.get_txn_ext(merged.id).unwrap();
        {
            let locks = txn_ext.pessimistic_locks.read();
            assert_eq!(locks.len(), initial_keys.len());
            for key in &initial_keys {
                let (lock, deleted) = locks.get(&Key::from_raw(key)).unwrap();
                assert_eq!(lock.start_ts, initial_ts);
                assert!(!deleted);
            }
        }
        let (persisted, _) = scan_locks_from_storage(
            &cluster,
            &merged,
            Some(&initial_keys[0]),
            Some(&txn_file_key(185)),
            100,
        );
        assert!(persisted.is_empty());
        let (arrival, scan_guard) = cfg_notify_once("txn::txn_file_after_memory_lock_scan_batch");
        resume.send(()).unwrap();
        let resume_scan = wait_for_pause(arrival);

        // A disjoint key behind the scan cursor can still acquire a memory lock.
        let gap_ts = client.get_ts();
        let gap_for_update_ts = client.get_ts();
        let resp = rpc
            .kv_pessimistic_lock_opt(
                &make_lock_request(std::slice::from_ref(&gap), gap_ts, gap_for_update_ts),
                timeout(10),
            )
            .unwrap();
        assert!(
            !resp.has_region_error() && resp.get_errors().is_empty(),
            "{:?}",
            resp
        );
        {
            let locks = txn_ext.pessimistic_locks.read();
            assert_eq!(locks.len(), initial_keys.len() + 1);
            let (lock, deleted) = locks.get(&Key::from_raw(&gap)).unwrap();
            assert_eq!(lock.start_ts, gap_ts);
            assert!(!deleted);
        }
        let clipped = cluster
            .get_snap(node_ids[0], &exposed)
            .get_lock_txn_file(file_ts.into_inner())
            .unwrap();
        assert!(
            !clipped
                .contains_key(InnerKey::from_outer_key(&exposed))
                .unwrap()
        );
        assert!(!file.is_finished());

        // The widened file must latch A's previously clipped key even when the
        // retry's grouping contains a separate B-only batch.
        let contender_ts = client.get_ts();
        let contender_for_update_ts = client.get_ts();
        let contender_req = make_lock_request(
            std::slice::from_ref(&exposed),
            contender_ts,
            contender_for_update_ts,
        );
        let latch_fp = "txn_scheduler_acquire_fail";
        let (latch_tx, latch_rx) = std::sync::mpsc::channel();
        fail::cfg_callback(latch_fp, move || {
            let _ = latch_tx.send(());
        })
        .unwrap();
        defer!(fail::remove(latch_fp));
        let contender =
            scope.spawn(move || rpc.kv_pessimistic_lock_opt(&contender_req, timeout(60)));
        latch_rx
            .recv_timeout(Duration::from_secs(10))
            .expect("newly exposed key should wait on the txn-file latch");
        assert!(!contender.is_finished());
        assert!(
            txn_ext
                .pessimistic_locks
                .read()
                .get(&Key::from_raw(&exposed))
                .is_none()
        );

        resume_scan.send(()).unwrap();
        drop(scan_guard);
        file.join().unwrap().unwrap();
        let resp = contender.join().unwrap().unwrap();
        assert!(!resp.has_region_error(), "{:?}", resp);
        assert_eq!(resp.get_errors().len(), 1, "{:?}", resp);
        let err = &resp.get_errors()[0];
        assert!(err.has_locked(), "{:?}", err);
        let lock = err.get_locked();
        assert_eq!(lock.get_key(), exposed.as_slice());
        assert_eq!(lock.get_lock_version(), file_ts.into_inner());
        assert!(lock.get_is_txn_file(), "{:?}", lock);
        assert!(
            txn_ext
                .pessimistic_locks
                .read()
                .get(&Key::from_raw(&exposed))
                .is_none()
        );
        (initial_ts, initial_for_update_ts, gap_ts, gap_for_update_ts)
    });

    // Commit through the same client grouping logic and verify all mutations
    // were applied, including the formerly clipped keys.
    let commit_ts = client.get_ts();
    client
        .kv_commit(file_muts, file_ts, commit_ts, false)
        .unwrap();
    for (keys, start_ts, for_update_ts) in [
        (initial_keys, initial_ts, initial_for_update_ts),
        (vec![gap], gap_ts, gap_for_update_ts),
    ] {
        let errors = client
            .kv_pessimistic_rollback(keys, start_ts, for_update_ts)
            .unwrap();
        assert!(errors.is_empty(), "{:?}", errors);
    }
    let region_id = client.get_region_id(&left);
    assert!(
        cluster
            .get_txn_ext(region_id)
            .unwrap()
            .pessimistic_locks
            .read()
            .is_empty()
    );
    assert!(
        cluster
            .get_snap(node_ids[0], &left)
            .get_lock_txn_file(file_ts.into_inner())
            .is_none()
    );
    let read_ts = client.get_ts().into_inner();
    for key in file_keys {
        assert_eq!(
            client.get_key_version(&key, read_ts).unwrap(),
            Some(value.to_vec())
        );
    }
    cluster.stop();
    oss.shutdown();
}

#[test]
fn test_txn_file_conflict_readers_see_concurrently_committed_extra_cf() {
    test_util::init_log_for_test();
    let (_temp_dir, mut oss, dfs_config) = prepare_dfs("txn_file_concurrent_extra_cf");
    let node_ids = alloc_node_id_vec(1);
    let node_id = node_ids[0];
    let pd_wrapper = PdWrapper::new_test(1, &SecurityConfig::default(), None);
    let mut cluster = ServerClusterBuilder::new(node_ids, |_, conf| {
        conf.dfs = dfs_config.clone();
    })
    .pd(pd_wrapper)
    .build();
    let result = std::panic::catch_unwind(AssertUnwindSafe(|| {
        cluster.start_tikv_workers(alloc_node_id_vec(1), TikvWorkerOptions::default());
        cluster.wait_region_replicated(&[], 1);
        let mut client = cluster.new_client_opt(ClusterClientOptions {
            txn_file_max_chunk_size: Some(1024),
            ..Default::default()
        });
        client.split_keyspace(KEYSPACE_ID);
        let timer = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .build()
            .unwrap();
        let mut outcomes = Vec::new();
        for (index, mode) in ["commit", "resolve_lock"].iter().copied().enumerate() {
            let outcome = std::panic::catch_unwind(AssertUnwindSafe(|| {
                // Build real txn chunks without installing a txn-file lock.
                let key = txn_file_key(index);
                let TxnMutations::Chunks { chunks, .. } = block_on(TxnMutations::build(
                    vec![Mutation {
                        key: Bytes::from(key.clone()),
                        value: Bytes::from_static(b"prospective-file-value"),
                        op: kvrpcpb::Op::Put,
                        ..Default::default()
                    }],
                    TxnWriteMethod::FileBased,
                    client.txn_file_helper(),
                ))
                .unwrap() else {
                    panic!("file-based mutations must produce chunks");
                };
                let region_id = client.get_region_id(&key);
                let engine = cluster.get_kvengine(node_id);
                let chunk_manager = engine.get_txn_chunk_manager();
                let chunks = chunks
                    .iter()
                    .map(|chunk| {
                        chunk_manager
                            .prepare(chunk.chunk_id, EncryptionState::Disabled)
                            .unwrap()
                    })
                    .collect();

                let lock_start_ts = client.get_ts();
                client
                    .kv_prewrite(
                        key.clone().into(),
                        None,
                        TxnMutations::from_normal(vec![Mutation {
                            key: Bytes::from(key.clone()),
                            op: kvrpcpb::Op::Lock,
                            ..Default::default()
                        }]),
                        lock_start_ts,
                    )
                    .unwrap();
                let target_start_ts = client.get_ts();
                let commit_ts = client.get_ts();
                assert!(lock_start_ts < target_start_ts && target_start_ts < commit_ts);
                let snap = engine.get_snap_access(region_id).unwrap();
                let mut prefix = Lock::new(
                    LockType::Put,
                    key.clone(),
                    target_start_ts,
                    3000,
                    None,
                    TimeStamp::zero(),
                    1,
                    target_start_ts.next(),
                );
                prefix.is_txn_file = true;
                let prospective = TxnFile::new(
                    TxnFileId::new(
                        snap.get_id(),
                        snap.get_version(),
                        target_start_ts.into_inner(),
                    ),
                    chunks,
                    TxnCtx::new(
                        Bytes::new(),
                        prefix.to_bytes().into(),
                        snap.get_mem_table_snap_version().into_inner(),
                        snap.get_inner_start(),
                        snap.get_inner_end(),
                    ),
                )
                .unwrap();
                assert!(!prospective.is_empty());
                assert!(
                    snap.get_lock_txn_file(target_start_ts.into_inner())
                        .is_none()
                );
                let (live_key, live_lock) = snap.get_txn_file_conflict_lock(&prospective).unwrap();
                let live_lock = live_lock.left().unwrap();
                assert_eq!(live_key, key);
                assert_eq!(live_lock.ts, lock_start_ts);
                assert!(!live_lock.is_txn_file);
                println!(
                    "{mode}: chunks_uploaded=true prospective_uninstalled=true lock={lock_start_ts:?} target={target_start_ts:?} commit={commit_ts:?} live_lock=true held_snapshot=true"
                );

                // When the normal finalizer has applied but has not returned, read the same
                // snapshot.
                let (arrival, guard) = cfg_notify_once("scheduler_async_write_finish");
                let mut finalizer_client = cluster.new_client();
                let finalizer_key = key.clone();
                let (observed, finalized) = thread::scope(|scope| {
                    let finalizer = scope.spawn(move || {
                        let context = finalizer_client
                            .new_rpc_ctx(region_id, &finalizer_key)
                            .unwrap();
                        let rpc = finalizer_client.get_kv_client(context.get_peer().get_store_id());
                        match mode {
                            "commit" => {
                                let mut request = kvrpcpb::CommitRequest::default();
                                request.set_context(context);
                                request.set_keys(vec![finalizer_key].into());
                                request.set_start_version(lock_start_ts.into_inner());
                                request.set_commit_version(commit_ts.into_inner());
                                rpc.kv_commit(&request).map(|response| {
                                    (
                                        !response.has_region_error() && !response.has_error(),
                                        format!("{response:?}"),
                                    )
                                })
                            }
                            "resolve_lock" => {
                                let mut request = ResolveLockRequest::default();
                                request.set_context(context);
                                request.set_keys(vec![finalizer_key].into());
                                request.set_start_version(lock_start_ts.into_inner());
                                request.set_commit_version(commit_ts.into_inner());
                                request.set_is_txn_file(false);
                                request.set_is_async(false);
                                rpc.kv_resolve_lock(&request).map(|response| {
                                    (
                                        !response.has_region_error() && !response.has_error(),
                                        format!("{response:?}"),
                                    )
                                })
                            }
                            _ => unreachable!(),
                        }
                    });
                    let resume = timer.block_on(async {
                        tokio::time::timeout(Duration::from_secs(30), arrival).await
                    });
                    let observed = std::panic::catch_unwind(AssertUnwindSafe(|| {
                        assert!(
                            matches!(&resume, Ok(Ok(_))),
                            "{}: hook arrival {:?}",
                            mode,
                            resume
                        );
                        let lock_absent = snap.get(LOCK_CF, &key, u64::MAX).value_len() == 0;
                        let write_absent = !snap.get(WRITE_CF, &key, u64::MAX).exists();
                        let status_key =
                            encode_extra_txn_status_key(&key, lock_start_ts.into_inner());
                        let status = snap.get(EXTRA_CF, &status_key, u64::MAX);
                        let physical = if status.exists() && !status.is_deleted() {
                            let meta = UserMeta::from_slice(status.user_meta());
                            Some((meta.start_ts, meta.commit_ts))
                        } else {
                            None
                        };
                        let lock_conflict_absent =
                            snap.get_txn_file_conflict_lock(&prospective).is_none();
                        let conflict = snap
                            .get_txn_file_conflict_write(&prospective)
                            .map(|(key, meta)| (key, meta.start_ts, meta.commit_ts));
                        println!(
                            "{mode}: hook=true same_snapshot=true lock_absent={lock_absent} write_absent={write_absent} exact_extra_key={status_key:?} physical={physical:?} lock_conflict_absent={lock_conflict_absent} write_helper={conflict:?}"
                        );
                        (
                            lock_absent,
                            write_absent,
                            physical,
                            lock_conflict_absent,
                            conflict,
                        )
                    }));
                    // Sender drop releases the hook even if a snapshot observation panicked.
                    drop(resume);
                    let finalized = finalizer.join();
                    drop(guard);
                    println!("{mode}: hook_released=true finalizer_joined=true guard_removed=true");
                    (observed, finalized)
                });
                let user_value = client.get_key_version(&key, u64::MAX);
                let final_snap = engine.get_snap_access(region_id).unwrap();
                let file_locks_absent = final_snap.get_lock_txn_files().is_empty();
                println!("{mode}: user_value={user_value:?} file_locks_absent={file_locks_absent}");
                let expected = (key, lock_start_ts.into_inner(), commit_ts.into_inner());
                (observed, finalized, user_value, file_locks_absent, expected)
            }));
            println!(
                "{mode}: fixture_released=true setup_completed={}",
                outcome.is_ok()
            );
            outcomes.push((mode, outcome));
        }
        outcomes
    }));
    cluster.stop();
    oss.shutdown();
    println!(
        "teardown: cluster_stopped=true oss_shutdown=true retained_snapshots_and_files_released=true"
    );

    // Then validate both schedules only after all finalizers and services have
    // stopped.
    let outcomes = result.unwrap();
    let mut missing_conflicts = Vec::new();
    for (mode, outcome) in outcomes {
        let (observed, finalized, user_value, file_locks_absent, expected) = outcome.unwrap();
        let (success, response) = finalized.unwrap().unwrap();
        assert!(success, "{}: finalizer {}", mode, response);
        assert_eq!(
            user_value.unwrap(),
            None,
            "{mode}: lock-only commit created data"
        );
        assert!(file_locks_absent, "{}: leaked txn-file lock", mode);
        let (lock_absent, write_absent, physical, lock_conflict_absent, conflict) =
            observed.unwrap();
        assert!(
            lock_absent && write_absent && lock_conflict_absent,
            "{}: unexpected live state",
            mode
        );
        assert_eq!(
            physical,
            Some((expected.1, expected.2)),
            "{mode}: exact EXTRA_CF status"
        );
        if conflict != Some(expected) {
            missing_conflicts.push((mode, conflict));
        }
    }
    assert!(
        missing_conflicts.is_empty(),
        "missing committed EXTRA_CF conflicts: {:?}",
        missing_conflicts
    );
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
