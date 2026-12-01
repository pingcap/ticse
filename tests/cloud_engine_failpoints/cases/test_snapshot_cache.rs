// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
// Copyright 2026 PingCAP, Inc.

use std::{
    sync::{Arc, Mutex, mpsc},
    thread,
    time::Duration,
};

use api_version::ApiV2;
use http::StatusCode;
use hyper::{Body, Client, Request};
use kvengine::{
    SnapAccess, WRITE_CF,
    context::{IaCtx, PrepareType, SnapCtx, new_meta_file_cache},
    table::{
        columnar::ColumnarMetaCache,
        fts::{FtsCache, FtsDeltaCache, FtsPreparedDocCache},
        sstable::BlockCache,
    },
};
use kvenginepb::ChangeSet;
use kvproto::{coprocessor::DelegateResponse, errorpb, kvrpcpb::Op};
use protobuf::Message;
use test_cloud_server::{
    ServerCluster, alloc_node_id, client::TxnMutations, must_wait, util::Mutation,
};
use tikv_util::{
    config::ReadableDuration,
    http::CONTENT_TYPE_PROTOBUF,
    memory::{MemoryLimiter, MemoryQuota},
};

use super::FailpointGuard;

fn dump_snapshot(uri: &str) -> (StatusCode, DelegateResponse) {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(async {
        let request = Request::get(uri).body(Body::empty()).unwrap();
        let response = Client::new().request(request).await.unwrap();
        let status = response.status();
        assert_eq!(response.headers()["x-cse-snapshot-cache-version"], "1");
        let body = hyper::body::to_bytes(response.into_body()).await.unwrap();
        let mut response = DelegateResponse::default();
        if status == StatusCode::NOT_MODIFIED {
            assert!(body.is_empty());
        } else {
            assert_eq!(status, StatusCode::OK, "{:?}", body);
            response.merge_from_bytes(&body).unwrap();
            assert!(!response.has_region_error(), "{:?}", response);
        }
        (status, response)
    })
}

fn cache_version(response: &DelegateResponse) -> (u64, u64) {
    assert!(!response.has_locked(), "{:?}", response);
    let mut change_set = ChangeSet::default();
    change_set
        .merge_from_bytes(response.get_snapshot())
        .unwrap();
    (change_set.get_sequence(), response.get_mem_table_sequence())
}

fn cached_request(base_uri: &str, version: (u64, u64)) -> String {
    format!("{base_uri}&meta_seq={}&write_seq={}", version.0, version.1)
}

/// Obtain a payload whose unchanged version can successfully return 304.
fn warm_cache(base_uri: &str) -> (u64, u64) {
    let (status, response) = dump_snapshot(base_uri);
    assert_eq!(status, StatusCode::OK);
    let mut version = cache_version(&response);
    must_wait(
        || {
            let (status, response) = dump_snapshot(&cached_request(base_uri, version));
            if status == StatusCode::NOT_MODIFIED {
                return true;
            }
            version = cache_version(&response);
            false
        },
        10,
        || "unchanged snapshot did not return 304".to_owned(),
    );
    version
}

fn pause_once(name: &'static str) -> (mpsc::Receiver<()>, mpsc::SyncSender<()>, FailpointGuard) {
    let (entered_tx, entered_rx) = mpsc::sync_channel(1);
    let (resume_tx, resume_rx) = mpsc::sync_channel(1);
    let resume_rx = Mutex::new(Some(resume_rx));
    let guard = FailpointGuard::new().cfg_callback(name, move || {
        let Some(resume_rx) = resume_rx.lock().unwrap().take() else {
            return;
        };
        if entered_tx.send(()).is_ok() {
            // Dropping the sender also releases the worker on test failure.
            match resume_rx.recv_timeout(Duration::from_secs(30)) {
                Ok(()) | Err(mpsc::RecvTimeoutError::Disconnected) => {}
                Err(mpsc::RecvTimeoutError::Timeout) => panic!("timed out resuming {}", name),
            }
        }
    });
    (entered_rx, resume_tx, guard)
}

fn snapshot_leader_check_fixture() -> (ServerCluster, String, u64, u64) {
    let node_id = alloc_node_id();
    let cluster = ServerCluster::new(vec![node_id], |_, config| {
        config.raft_store.raft_store_max_leader_lease = ReadableDuration::secs(0);
    });
    // A committed write ensures the leader has applied its current term.
    let mut client = cluster.new_client();
    let keyspace_id = 42;
    client.split_keyspace(keyspace_id);
    let key = [
        ApiV2::get_txn_keyspace_prefix(keyspace_id).as_slice(),
        b"key",
    ]
    .concat();
    client
        .kv_mutate(vec![Mutation {
            op: Op::Put,
            key: key.clone().into(),
            value: b"value".as_slice().into(),
            ..Default::default()
        }])
        .unwrap();
    let shard_id = client.get_region_id(&key);
    let shard = cluster.get_kvengine(node_id).get_shard(shard_id).unwrap();
    let addr = cluster.status_addr(node_id);
    (cluster, addr, shard_id, shard.ver)
}

#[test]
fn test_snapshot_read_index_error_uses_http_error() {
    let (_cluster, addr, shard_id, shard_ver) = snapshot_leader_check_fixture();
    let query = format!("shard_ver={shard_ver}");
    let endpoints = [
        format!("snapshot/{shard_id}?{query}&start_ts={}", u64::MAX),
        format!("online-snapshot/capture/{shard_id}?{query}&branch_ts=1"),
        format!("online-snapshot/file-refs/{shard_id}?{query}"),
    ];
    let _guard = FailpointGuard::new().cfg("before_propose_readindex", "return(false)");

    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(async {
        let client = Client::new();
        for endpoint in endpoints {
            let uri = format!("http://{addr}/kvengine/{endpoint}");
            let response = client.get(uri.parse().unwrap()).await.unwrap();
            assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
            assert_eq!(
                response.headers()[http::header::CONTENT_TYPE],
                CONTENT_TYPE_PROTOBUF
            );
            let body = hyper::body::to_bytes(response.into_body()).await.unwrap();
            let mut error = errorpb::Error::default();
            error.merge_from_bytes(&body).unwrap();
            assert!(
                error
                    .get_message()
                    .contains("can not read due to injected failure")
            );
        }
    });
}

#[test]
fn test_snapshot_read_index_timeout_uses_http_error() {
    let (_cluster, addr, shard_id, shard_ver) = snapshot_leader_check_fixture();
    let uri: hyper::Uri = format!(
        "http://{addr}/kvengine/online-snapshot/file-refs/{shard_id}?shard_ver={shard_ver}"
    )
    .parse()
    .unwrap();
    let (paused, resume, guard) = pause_once("before_propose_readindex");

    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(async {
        let client = Client::new();
        let response = tokio::time::timeout(Duration::from_secs(15), client.get(uri.clone()))
            .await
            .expect("the server should time out the stalled leader check")
            .unwrap();
        paused.try_recv().expect("read index must still be paused");
        assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
        let body = hyper::body::to_bytes(response.into_body()).await.unwrap();
        assert!(
            std::str::from_utf8(&body)
                .unwrap()
                .contains("check leader timed out")
        );

        resume.send(()).unwrap();
        drop(guard);
        let response = tokio::time::timeout(Duration::from_secs(15), client.get(uri))
            .await
            .expect("the retry should proceed after the timed-out request returns")
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
    });
}

#[test]
fn test_snapshot_cache_rejects_resolve_after_snapshot() {
    for crossbeam in [false, true] {
        check_snapshot_cache_rejects_resolve(crossbeam, SnapshotRace::ResolveAfterCapture);
    }
}

#[test]
fn test_snapshot_cache_rejects_resolve_before_write_sequence_publication() {
    for crossbeam in [false, true] {
        check_snapshot_cache_rejects_resolve(
            crossbeam,
            SnapshotRace::ResolveBeforeSequencePublication,
        );
    }
}

#[test]
fn test_snapshot_cache_rejects_resolve_and_memtable_switch_after_snapshot() {
    for crossbeam in [false, true] {
        check_snapshot_cache_rejects_resolve(crossbeam, SnapshotRace::SwitchAfterCapture);
    }
}

#[test]
fn test_snapshot_cache_rejects_memtable_switch_during_snapshot_capture() {
    for crossbeam in [false, true] {
        check_snapshot_cache_rejects_resolve(crossbeam, SnapshotRace::SwitchDuringCapture);
    }
}

#[derive(Clone, Copy)]
enum SnapshotRace {
    ResolveAfterCapture,
    ResolveBeforeSequencePublication,
    SwitchAfterCapture,
    SwitchDuringCapture,
}

fn check_snapshot_cache_rejects_resolve(crossbeam: bool, race: SnapshotRace) {
    let node_id = alloc_node_id();
    let mut cluster = ServerCluster::new(vec![node_id], |_, config| {
        config.kvengine.enable_crossbeam_memtable = crossbeam;
    });
    cluster.wait_region_replicated(&[], 1);
    let mut client = cluster.new_client();
    client.split_keyspace(42);
    client.split_keyspace(43);
    let key = |keyspace_id: u32, name: &[u8]| {
        [ApiV2::get_txn_keyspace_prefix(keyspace_id).as_slice(), name].concat()
    };
    let put = |key: &[u8], value: &[u8]| {
        let mut mutation = Mutation::default();
        mutation.set_op(Op::Put);
        mutation.set_key(key.to_vec());
        mutation.set_value(value.to_vec());
        mutation
    };
    let primary = key(43, b"primary");
    let secondary = key(42, b"secondary");
    client.kv_mutate(vec![put(&secondary, b"old")]).unwrap();
    let old_read_ts = client.get_ts();

    // Commit only the primary in another Region. A historical payload ignores
    // the future secondary lock and does not contain its pending new value.
    let start_ts = client.get_ts();
    client
        .kv_prewrite(
            primary.clone().into(),
            None,
            TxnMutations::from_normal(vec![put(&primary, b"primary"), put(&secondary, b"new")]),
            start_ts,
        )
        .unwrap();
    let proposed_commit_ts = client.get_ts();
    let commit_ts = client
        .kv_commit(
            TxnMutations::from_normal(vec![put(&primary, b"primary")]),
            start_ts,
            proposed_commit_ts,
            false,
        )
        .unwrap();
    let read_ts = client.get_ts();
    let region_id = client.get_region_id(&secondary);
    assert_ne!(region_id, client.get_region_id(&primary));
    let engine = cluster.get_kvengine(node_id);
    let shard = engine.get_shard(region_id).unwrap();
    let base_uri = format!(
        "http://{}/kvengine/snapshot/{region_id}?shard_ver={}",
        cluster.status_addr(node_id),
        shard.ver,
    );
    let cached_version = warm_cache(&format!("{base_uri}&start_ts={old_read_ts}"));
    let read_uri = format!("{base_uri}&start_ts={read_ts}");
    let (_, locked) = dump_snapshot(&cached_request(&read_uri, cached_version));
    assert!(locked.has_locked(), "{:?}", locked);

    // Pause after reading the old sequence, either before or after capturing
    // ShardData, then resolve the secondary before cache validation.
    let pause_point = if matches!(race, SnapshotRace::SwitchDuringCapture) {
        "kvengine_snapshot_after_read_write_sequence"
    } else {
        "snapshot_cache_before_check_locks"
    };
    let (snapshot_entered, resume_snapshot, snapshot_guard) = pause_once(pause_point);
    let request_uri = cached_request(&read_uri, cached_version);
    let request = thread::spawn(move || dump_snapshot(&request_uri));
    snapshot_entered
        .recv_timeout(Duration::from_secs(30))
        .unwrap();
    let apply_pause = matches!(race, SnapshotRace::ResolveBeforeSequencePublication)
        .then(|| pause_once("kvengine_before_publish_write_sequence"));
    let resolve_key = secondary.clone();
    let mut resolve = Some(thread::spawn(move || {
        client
            .kv_resolve_lock(
                start_ts.into_inner(),
                Some(commit_ts.into_inner()),
                resolve_key,
                false,
                &mut Default::default(),
            )
            .unwrap();
    }));
    if let Some((entered, ..)) = &apply_pause {
        entered.recv_timeout(Duration::from_secs(30)).unwrap();
        assert_eq!(shard.get_write_sequence(), cached_version.1);
    } else {
        resolve.take().unwrap().join().unwrap();
        assert!(shard.get_write_sequence() > cached_version.1);
        if matches!(
            race,
            SnapshotRace::SwitchAfterCapture | SnapshotRace::SwitchDuringCapture
        ) {
            cluster.flush_memtable(region_id).unwrap();
            assert!(
                !shard
                    .get_writable_mem_table()
                    .has_write_started_after(kvengine::table::SnapVersion::zero()),
            );
        }
    }
    resume_snapshot.send(()).unwrap();
    let (status, response) = request.join().unwrap();
    drop(snapshot_guard);

    // Release apply before checking the response, so an assertion cannot leave
    // the cluster blocked. This also permits a subsequent unchanged cache hit.
    if let Some((_, resume_apply, guard)) = apply_pause {
        resume_apply.send(()).unwrap();
        resolve.take().unwrap().join().unwrap();
        drop(guard);
    }
    assert_eq!(status, StatusCode::OK);
    assert!(!response.has_locked(), "{:?}", response);
    if matches!(race, SnapshotRace::SwitchDuringCapture) {
        assert!(response.get_mem_table_sequence() > cached_version.1);
    }

    // Reconstruct the complete response: after a retried capture the resolved
    // value may already be in an SST instead of the serialized memtables.
    let snap_ctx = SnapCtx {
        dfs: engine.get_dfs(),
        master_key: engine.get_master_key(),
        block_cache: BlockCache::None,
        vector_index_cache: None,
        columnar_file_cache: None,
        fts_cache: FtsCache::disabled(),
        fts_delta_cache: FtsDeltaCache::disabled(),
        fts_prepared_doc_cache: FtsPreparedDocCache::disabled(),
        schema_files: None,
        txn_chunk_manager: engine.get_txn_chunk_manager(),
        ia_ctx: IaCtx::Disabled(engine.transition_limiter()),
        prepare_type: PrepareType::SstOnly,
        read_columnar: false,
        prepare_on_caller: false,
        meta_file_cache: new_meta_file_cache(1024 * 1024),
        columnar_meta_cache: ColumnarMetaCache::default(),
        encryption_key_manager: engine.get_encryption_key_manager(),
        strict_file_memory_quota: Arc::new(MemoryQuota::new(usize::MAX)),
        strict_file_memory_quota_wait_timeout: Duration::from_secs(2),
        coprocessor_streaming: None,
    };
    let (snapshot, _memory_guard) = snap_ctx
        .dfs
        .get_runtime()
        .block_on(SnapAccess::construct_snapshot(
            "test_snapshot_cache",
            &snap_ctx,
            response.get_mem_table_data(),
            response.get_snapshot(),
            MemoryLimiter::new(u64::MAX, None),
        ))
        .unwrap();
    let value = snapshot.get(WRITE_CF, &secondary, read_ts.into_inner());
    assert_eq!(value.version, commit_ts.into_inner());
    assert_eq!(value.get_value(), b"new");
    warm_cache(&read_uri);
    cluster.stop();
}
