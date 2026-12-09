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

use std::{panic::AssertUnwindSafe, thread, time::Duration};

use api_version::ApiV2;
use bytes::Bytes;
use cloud_encryption::EncryptionState;
use file_system::IoType;
use futures::executor::block_on;
use kvengine::{
    EXTRA_CF, LOCK_CF, UserMeta, WRITE_CF, encode_extra_txn_status_key,
    table::{TxnCtx, TxnFile, TxnFileId},
};
use kvproto::kvrpcpb::{self, ResolveLockRequest, ResolveLockResponse};
use rfstore::store::test_util::assert_stale_prepare_txn_file_result_is_ignored_after_registration;
use security::SecurityConfig;
use test_cloud_server::{
    ServerClusterBuilder, TikvWorkerOptions, alloc_node_id_vec,
    client::{ClusterClient, ClusterClientOptions, RequestOptions, TxnMutations, TxnWriteMethod},
    oss::prepare_dfs,
    util::Mutation,
};
use test_pd_client::PdWrapper;
use tikv_util::time::Instant;
use txn_types::{Lock, LockType, TimeStamp};

use crate::cases::cfg_notify_once;

const KEYSPACE_ID: u32 = 1;

#[test]
fn test_stale_prepare_txn_file_result_is_ignored_after_registration() {
    test_util::init_log_for_test();
    assert_stale_prepare_txn_file_result_is_ignored_after_registration();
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
                    vec![],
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
                            .prepare(chunk.chunk_id, EncryptionState::Disabled, IoType::Other)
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
                let (live_key, live_lock) = snap
                    .get_txn_file_conflict_lock(&prospective)
                    .unwrap()
                    .unwrap();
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
                        let lock_absent =
                            snap.get(LOCK_CF, &key, u64::MAX).unwrap().value_len() == 0;
                        let write_absent = !snap.get(WRITE_CF, &key, u64::MAX).unwrap().exists();
                        let status_key =
                            encode_extra_txn_status_key(&key, lock_start_ts.into_inner());
                        let status = snap.get(EXTRA_CF, &status_key, u64::MAX).unwrap();
                        let physical = if status.exists() && !status.is_deleted() {
                            let meta = UserMeta::from_slice(status.user_meta());
                            Some((meta.start_ts, meta.commit_ts))
                        } else {
                            None
                        };
                        let lock_conflict_absent = snap
                            .get_txn_file_conflict_lock(&prospective)
                            .unwrap()
                            .is_none();
                        let conflict = snap
                            .get_txn_file_conflict_write(&prospective)
                            .unwrap()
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
        vec![],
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
