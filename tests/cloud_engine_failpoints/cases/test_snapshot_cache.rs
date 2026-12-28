// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
// Copyright 2026 PingCAP, Inc.

use std::{
    sync::{Arc, Mutex, mpsc},
    thread,
    time::{Duration, Instant},
};

use api_version::ApiV2;
use concurrency_manager::ConcurrencyManager;
use http::StatusCode;
use hyper::{Body, Client, Request};
use kvengine::{
    SnapAccess, WRITE_CF,
    context::{IaCtx, PrepareType, SnapCtx, new_meta_file_cache},
    table::{
        columnar::ColumnarMetaCache,
        fts::{FtsCache, FtsDeltaCache},
        sstable::BlockCache,
    },
};
use kvenginepb::ChangeSet;
use kvproto::{
    coprocessor::DelegateResponse,
    errorpb,
    kvrpcpb::{Op, PrewriteRequest},
};
use protobuf::Message;
use test_cloud_server::{
    ServerCluster, ServerClusterBuilder, alloc_node_id, alloc_node_id_vec, client::TxnMutations,
    must_wait, util::Mutation,
};
use tikv_util::{
    config::ReadableDuration,
    http::CONTENT_TYPE_PROTOBUF,
    memory::{MemoryLimiter, MemoryQuota},
};
use txn_types::TimeStamp;

use super::FailpointGuard;

fn request_snapshot(uri: &str) -> (StatusCode, bool, hyper::body::Bytes) {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(async {
        let request = Request::get(uri).body(Body::empty()).unwrap();
        let response = Client::new().request(request).await.unwrap();
        let status = response.status();
        let supported = response
            .headers()
            .get("x-cse-snapshot-cache-version")
            .is_some_and(|v| v == "1");
        let body = hyper::body::to_bytes(response.into_body()).await.unwrap();
        (status, supported, body)
    })
}

fn dump_snapshot(uri: &str) -> (StatusCode, DelegateResponse) {
    let (status, supported, body) = request_snapshot(uri);
    assert!(supported);
    let mut response = DelegateResponse::default();
    if status == StatusCode::NOT_MODIFIED {
        assert!(body.is_empty());
    } else {
        assert_eq!(status, StatusCode::OK, "{:?}", body);
        response.merge_from_bytes(&body).unwrap();
        assert!(!response.has_region_error(), "{:?}", response);
    }
    (status, response)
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
fn warm_cache(base_uri: &str) -> DelegateResponse {
    let (status, mut cached) = dump_snapshot(base_uri);
    assert_eq!(status, StatusCode::OK);
    must_wait(
        || {
            let (status, response) =
                dump_snapshot(&cached_request(base_uri, cache_version(&cached)));
            if status == StatusCode::NOT_MODIFIED {
                return true;
            }
            cached = response;
            false
        },
        10,
        || "unchanged snapshot did not return 304".to_owned(),
    );
    cached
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
        format!("snapshot/{shard_id}?{query}&start_ts=1"),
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
    let cached_version = cache_version(&warm_cache(&format!("{base_uri}&start_ts={old_read_ts}")));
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
    let (version, value) = snapshot_value(&engine, &response, &secondary, read_ts);
    assert_eq!(version, commit_ts.into_inner());
    assert_eq!(value, b"new");
    warm_cache(&read_uri);
    cluster.stop();
}

fn snapshot_value(
    engine: &kvengine::Engine,
    response: &DelegateResponse,
    key: &[u8],
    read_ts: TimeStamp,
) -> (u64, Vec<u8>) {
    let snap_ctx = SnapCtx {
        dfs: engine.get_dfs(),
        master_key: engine.get_master_key(),
        block_cache: BlockCache::None,
        vector_index_cache: None,
        columnar_file_cache: None,
        fts_cache: FtsCache::disabled(),
        fts_delta_cache: FtsDeltaCache::disabled(),
        schema_files: None,
        txn_chunk_manager: engine.get_txn_chunk_manager(),
        ia_ctx: IaCtx::Disabled(engine.transition_limiter()),
        prepare_type: PrepareType::SstOnly,
        prepare_on_caller: false,
        read_columnar: false,
        meta_file_cache: new_meta_file_cache(1024 * 1024),
        columnar_meta_cache: ColumnarMetaCache::default(),
        encryption_key_manager: engine.get_encryption_key_manager(),
        strict_file_memory_quota: Arc::new(MemoryQuota::new(usize::MAX)),
        strict_file_memory_quota_wait_timeout: Duration::from_secs(2),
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
<<<<<<< HEAD
    let value = snapshot.get(WRITE_CF, &secondary, read_ts.into_inner());
    assert_eq!(value.version, commit_ts.into_inner());
    assert_eq!(value.get_value(), b"new");
    warm_cache(&read_uri);
    cluster.stop();
=======
    let value = snapshot.get(WRITE_CF, key, read_ts.into_inner()).unwrap();
    (value.version, value.get_value().to_vec())
}

fn snapshot_fixture() -> (ServerCluster, u16, ConcurrencyManager, Vec<u8>) {
    let node_id = alloc_node_id();
    let (send, receive) = mpsc::channel();
    let cluster = ServerClusterBuilder::new(vec![node_id], |_, _| {})
        .before_run_server(move |_, server| {
            send.send(server.get_concurrency_manager().clone()).unwrap();
        })
        .build();
    let manager = receive.try_recv().unwrap();
    let mut client = cluster.new_client();
    client.split_keyspace(42);
    let key = [ApiV2::get_txn_keyspace_prefix(42).as_slice(), b"key"].concat();
    client
        .kv_mutate(vec![Mutation {
            op: Op::Put,
            key: key.clone().into(),
            value: b"old".as_slice().into(),
            ..Default::default()
        }])
        .unwrap();
    (cluster, node_id, manager, key)
}

#[test]
fn test_snapshot_checks_timestamp_before_publication_and_cache_hit() {
    let (cluster, node_id, manager, key) = snapshot_fixture();
    let shard_id = cluster.new_client().get_region_id(&key);
    let shard = cluster.get_kvengine(node_id).get_shard(shard_id).unwrap();
    let base = format!(
        "http://{}/kvengine/snapshot/{shard_id}?shard_ver={}",
        cluster.status_addr(node_id),
        shard.ver,
    );
    // Keep background TSO updates below a known maximum while testing rejection.
    let now = TimeStamp::physical_now();
    let published = TimeStamp::compose(now + 40_000, 0);
    let uri = format!("{base}&start_ts={published}");
    let version = {
        let _guard = FailpointGuard::new().cfg("test_raftstore_get_tso", "return(0)");
        cache_version(&warm_cache(&uri))
    };
    assert_eq!(manager.max_ts(), published);
    let invalid = format!("{base}&start_ts={}", u64::MAX - 1);
    for request in [&invalid, &cached_request(&invalid, version)] {
        assert_eq!(request_snapshot(request).0, StatusCode::BAD_REQUEST);
        assert_eq!(manager.max_ts(), published);
    }

    // A tighter online drift setting applies only to advancing timestamps.
    manager.set_max_ts_drift_allowance(Duration::from_secs(20));
    let read_ts = TimeStamp::compose(now + 55_000, 0);
    let future = format!("{base}&start_ts={read_ts}");
    let cached = cached_request(&future, version);
    {
        let _guard = FailpointGuard::new().cfg("test_raftstore_get_tso", "return(0)");
        // Reject R with no usable successor even when PD is unavailable.
        assert_eq!(request_snapshot(&invalid).0, StatusCode::BAD_REQUEST);
        assert_eq!(manager.max_ts(), published);
        assert_eq!(
            dump_snapshot(&cached_request(&uri, version)).0,
            StatusCode::NOT_MODIFIED
        );
        for request in [&future, &cached] {
            assert_eq!(request_snapshot(request).0, StatusCode::SERVICE_UNAVAILABLE);
            assert_eq!(manager.max_ts(), published);
        }
    }
    {
        let _guard = FailpointGuard::new().cfg("test_raftstore_get_tso", "return(30000)");
        let (status, _, body) = request_snapshot(&cached);
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
        assert!(std::str::from_utf8(&body).unwrap().contains("timed out"));
        assert_eq!(manager.max_ts(), published);
    }

    // PD is ahead of both the local clock and a cached limit. It confirms R
    // at the drift boundary without invoking the manager's blocking PD check.
    manager.set_max_ts_limit(TimeStamp::now());
    cluster
        .get_pd_client()
        .set_tso(TimeStamp::compose(now + 35_000, 0));
    assert_eq!(dump_snapshot(&cached).0, StatusCode::NOT_MODIFIED);
    assert_eq!(manager.max_ts(), read_ts);
    assert_eq!(dump_snapshot(&future).0, StatusCode::OK);
}

#[test]
fn test_snapshot_redirects_before_tso_and_rechecks_after_memory_scan() {
    let cluster = ServerCluster::new(alloc_node_id_vec(3), |_, _| {});
    cluster.wait_region_replicated(&[], 3);
    let pd = cluster.get_pd_client();
    pd.disable_default_operator();
    let mut client = cluster.new_client();
    client.split_keyspace(42);
    let key = ApiV2::get_txn_keyspace_prefix(42);
    cluster.wait_region_replicated(&key, 3);
    let region = client.get_region_id(&key);
    let leader = cluster.leader_of_region(region).unwrap();
    let follower = cluster.get_other_peer(region).unwrap();
    let now = TimeStamp::physical_now();
    let read_ts = TimeStamp::compose(now + 90_000, 0);
    let uri = |store_id| {
        let node = cluster.get_server_node_id(store_id).unwrap();
        let shard = cluster.get_kvengine(node).get_shard(region).unwrap();
        format!(
            "http://{}/kvengine/snapshot/{region}?shard_ver={}&start_ts={read_ts}",
            cluster.status_addr(node),
            shard.ver
        )
    };
    let assert_redirect = |(status, supported, body): (StatusCode, bool, hyper::body::Bytes)| {
        assert_eq!(status, StatusCode::OK);
        assert!(supported);
        let response: DelegateResponse = protobuf::parse_from_bytes(&body).unwrap();
        assert!(
            response.get_region_error().has_not_leader(),
            "{:?}",
            response
        );
    };

    // A follower must redirect before the five-second TSO timeout.
    {
        let _guard = FailpointGuard::new().cfg("test_raftstore_get_tso", "return(30000)");
        let start = Instant::now();
        assert_redirect(request_snapshot(&uri(follower.get_store_id())));
        let elapsed = start.elapsed();
        assert!(
            elapsed < Duration::from_secs(4),
            "redirect took {:?}",
            elapsed
        );
    }

    // PD can confirm R, but leadership changes after the memory scan.
    pd.set_tso(TimeStamp::compose(now + 45_000, 0));
    let request = uri(leader.get_store_id());
    let (paused, resume, _guard) = pause_once("cm_after_read_range_check");
    let worker = thread::spawn(move || request_snapshot(&request));
    paused.recv_timeout(Duration::from_secs(10)).unwrap();
    cluster.transfer_leader(region, follower);
    resume.send(()).unwrap();
    assert_redirect(worker.join().unwrap());
}

#[rstest::rstest]
fn test_snapshot_retries_when_keyspace_tso_leads_default_group(
    #[values(false, true)] kv_get: bool,
) {
    let (cluster, node_id, manager, key) = snapshot_fixture();
    let mut client = cluster.new_client();
    let shard_id = client.get_region_id(&key);
    let shard = cluster.get_kvengine(node_id).get_shard(shard_id).unwrap();
    let endpoint = format!(
        "http://{}/kvengine/snapshot/{shard_id}",
        cluster.status_addr(node_id)
    );
    let base = format!("{endpoint}?shard_ver={}", shard.ver);

    // Keep group 0 ahead of the wall clock but below the warmed maximum.
    // Group 1 leads both clocks by more than the default 60 s allowance.
    let pd = cluster.get_pd_client();
    let group_zero = TimeStamp::physical_now() + 10_000;
    pd.set_group_tso(1, TimeStamp::compose(group_zero + 65_000, 0).into_inner());
    pd.set_group_tso(0, TimeStamp::compose(group_zero, 0).into_inner());
    pd.set_keyspace_tso_group(42, 1);
    let published = TimeStamp::compose(group_zero + 10_000, 0);
    let version = cache_version(&warm_cache(&format!("{base}&start_ts={published}")));
    let read_ts = pd.get_tso_for_keyspace(42);
    assert!(read_ts.physical() > TimeStamp::physical_now() + 60_000);
    assert_eq!(manager.max_ts(), published);
    let full = format!("{base}&start_ts={read_ts}");
    let cached = cached_request(&full, version);
    for uri in [&full, &cached] {
        assert_eq!(request_snapshot(uri).0, StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(manager.max_ts(), published);
    }

    // Routing errors take precedence over the provisional timestamp result.
    let (status, _, body) = {
        let _guard = FailpointGuard::new().cfg("check_leader_peer_is_leader", "return(false)");
        request_snapshot(&cached)
    };
    assert_eq!(status, StatusCode::OK);
    let redirect: DelegateResponse = protobuf::parse_from_bytes(&body).unwrap();
    assert!(redirect.get_region_error().has_not_leader());
    let stale = format!("{endpoint}?shard_ver={}&start_ts={read_ts}", shard.ver + 1);
    let (status, _, body) = request_snapshot(&stale);
    assert_eq!(status, StatusCode::OK);
    let redirect: DelegateResponse = protobuf::parse_from_bytes(&body).unwrap();
    assert!(redirect.get_region_error().has_epoch_not_match());
    assert_eq!(manager.max_ts(), published);

    if kv_get {
        // Ordinary KV Get publishes R on this store even while group 0 lags.
        let value = client.get_key_version(&key, read_ts.into_inner()).unwrap();
        assert_eq!(value.unwrap(), b"old");
        assert_eq!(manager.max_ts(), read_ts);
    } else {
        // Group 0 catches up enough to confirm R within the drift allowance.
        pd.set_group_tso(0, published.into_inner());
    }
    assert_eq!(dump_snapshot(&full).0, StatusCode::OK);
    assert_eq!(manager.max_ts(), read_ts);
    assert_eq!(dump_snapshot(&cached).0, StatusCode::NOT_MODIFIED);
}

#[test]
fn test_snapshot_rejects_failed_checks_before_cache_validation() {
    let (cluster, node_id, _, key) = snapshot_fixture();
    let mut client = cluster.new_client();
    let engine = cluster.get_kvengine(node_id);
    let shard = engine.get_shard(client.get_region_id(&key)).unwrap();
    let base = format!(
        "http://{}/kvengine/snapshot/{}?shard_ver={}",
        cluster.status_addr(node_id),
        shard.id,
        shard.ver,
    );
    let uri = format!("{base}&start_ts={}", client.get_ts());
    let version = cache_version(&warm_cache(&uri));
    let legacy = format!("{base}&start_ts={}", u64::MAX);
    let (status, supported, body) = request_snapshot(&cached_request(&legacy, version));
    assert_eq!(status, StatusCode::NOT_MODIFIED);
    assert!(!supported && body.is_empty());

    let encoded_key = log_wrappers::hex_encode_upper(&key);
    let empty = format!("start_key={encoded_key}&end_key={encoded_key}");
    for range in ["start_key=ZZ", "end_key=00", "start_key=FF", &empty] {
        let invalid = cached_request(&format!("{uri}&{range}"), version);
        assert_eq!(request_snapshot(&invalid).0, StatusCode::BAD_REQUEST);
    }
    let clipped = format!("{uri}&start_key=00&end_key=FF");
    assert_eq!(
        dump_snapshot(&cached_request(&clipped, version)).0,
        StatusCode::NOT_MODIFIED
    );

    // Bypass the transaction layer to exercise a real LOCK_CF decoding error.
    let mut batch = kvengine::WriteBatch::default();
    batch.reset(shard.id);
    batch.set_sequence(shard.get_write_sequence() + 1);
    batch.put(kvengine::LOCK_CF, &key, &[0xff], 0, &[], 0);
    engine.write(&mut batch, &[]);
    let current = (shard.get_meta_sequence(), shard.get_write_sequence());
    for request in [uri.clone(), cached_request(&uri, current)] {
        assert_eq!(
            request_snapshot(&request).0,
            StatusCode::INTERNAL_SERVER_ERROR
        );
    }
}

#[derive(Clone, Copy, Debug)]
enum CommitMode {
    OnePc,
    AsyncCommit,
}

#[rstest::rstest]
#[case::prewrite_first(CommitMode::OnePc, true)]
#[case::snapshot_first(CommitMode::OnePc, false)]
#[case::prewrite_first_async(CommitMode::AsyncCommit, true)]
#[case::snapshot_first_async(CommitMode::AsyncCommit, false)]
fn test_snapshot_fast_commit(
    #[case] mode: CommitMode,
    #[case] prewrite_first: bool,
    #[values(false, true)] cached: bool,
) {
    let (cluster, node_id, manager, key) = snapshot_fixture();
    let mut client = cluster.new_client();
    let region_id = client.get_region_id(&key);
    let engine = cluster.get_kvengine(node_id);
    let shard = engine.get_shard(region_id).unwrap();
    let base = format!(
        "http://{}/kvengine/snapshot/{region_id}?shard_ver={}",
        cluster.status_addr(node_id),
        shard.ver,
    );
    must_wait(
        || {
            cluster
                .get_txn_ext(region_id)
                .is_some_and(|ext| ext.is_max_ts_synced())
        },
        10,
        || "leader max_ts is not synced".to_owned(),
    );
    // Warm at an earlier timestamp so the cache setup cannot publish R.
    let payload = cached.then(|| warm_cache(&format!("{base}&start_ts={}", client.get_ts())));
    let start_ts = client.get_ts();
    // Leave room for background TSO updates, within the server's drift allowance.
    let read_ts = TimeStamp::compose(start_ts.max(manager.max_ts()).physical() + 10_000, 0);
    let read_uri = format!("{base}&start_ts={read_ts}");
    let uri = match &payload {
        Some(response) => cached_request(&read_uri, cache_version(response)),
        None => read_uri,
    };
    let mutations = TxnMutations::from_normal(vec![Mutation {
        op: Op::Put,
        key: key.clone().into(),
        value: b"new".as_slice().into(),
        ..Default::default()
    }]);
    let ctx = client.new_rpc_ctx(region_id, &key).unwrap();
    let rpc = client.get_kv_client(ctx.get_peer().get_store_id());
    let mut request = PrewriteRequest::default();
    request.set_context(ctx);
    mutations.set_prewrite_req(&mut request);
    request.set_primary_lock(key.clone());
    request.set_start_version(start_ts.into_inner());
    request.set_min_commit_ts(read_ts.into_inner());
    request.set_lock_ttl(30_000);
    request.set_txn_size(1);
    match mode {
        CommitMode::OnePc => request.set_try_one_pc(true),
        CommitMode::AsyncCommit => request.set_use_async_commit(true),
    }

    let prewrite = move || rpc.kv_prewrite(&request).unwrap();
    let response = if prewrite_first {
        let (paused, resume, guard) = pause_once("after_prewrite_one_key");
        let worker = thread::spawn(prewrite);
        paused.recv_timeout(Duration::from_secs(30)).unwrap();
        let (_, earlier) = dump_snapshot(&format!("{base}&start_ts={}", read_ts.prev()));
        let encoded_key = log_wrappers::hex_encode_upper(&key);
        let (_, excluded) =
            dump_snapshot(&format!("{base}&start_ts={read_ts}&end_key={encoded_key}"));
        // A covered R still has to check in-range memory locks on every read.
        assert!(manager.max_ts() >= read_ts);
        let (status, pending) = dump_snapshot(&uri);
        let (_, included) = dump_snapshot(&format!(
            "{base}&start_ts={read_ts}&start_key={encoded_key}"
        ));
        // Latest reads need the pending lock even though they publish no timestamp.
        let published = manager.max_ts();
        let mut latest = format!("{base}&start_ts={}", u64::MAX);
        if let Some(cached) = &payload {
            let version = cache_version(cached);
            let (status, supported, body) = request_snapshot(&cached_request(&latest, version));
            assert_eq!(status, StatusCode::NOT_MODIFIED);
            assert!(!supported && body.is_empty());
            latest = cached_request(&latest, (version.0, version.1 + 1));
        }
        let (latest_status, supported, body) = request_snapshot(&latest);
        assert_eq!(manager.max_ts(), published);
        // A follower must redirect even when the local check fails.
        let routing_responses = {
            let _guard = FailpointGuard::new().cfg("check_leader_peer_is_leader", "return(false)");
            [
                request_snapshot(&uri),
                request_snapshot(&format!("{uri}&end_key=00")),
                request_snapshot(&format!("{base}&start_ts={}", u64::MAX - 1)),
            ]
        };
        resume.send(()).unwrap();
        let response = worker.join().unwrap();
        drop(guard);
        assert!(!earlier.has_locked() && !excluded.has_locked());
        assert_eq!(status, StatusCode::OK);
        assert!(pending.has_locked(), "missing pending lock for {:?}", mode);
        assert_eq!(pending.get_locked().get_key(), key);
        assert_eq!(
            pending.get_locked().get_min_commit_ts(),
            read_ts.into_inner()
        );
        assert!(pending.get_snapshot().is_empty() && pending.get_mem_table_data().is_empty());
        assert!(included.has_locked());
        assert_eq!(latest_status, StatusCode::OK);
        assert!(!supported);
        let latest: DelegateResponse = protobuf::parse_from_bytes(&body).unwrap();
        assert_eq!(latest.get_locked(), pending.get_locked());
        assert!(latest.get_snapshot().is_empty() && latest.get_mem_table_data().is_empty());
        for (routing_status, supported, body) in routing_responses {
            assert_eq!(routing_status, StatusCode::OK);
            assert!(supported);
            let mut routing = DelegateResponse::default();
            routing.merge_from_bytes(&body).unwrap();
            assert!(routing.get_region_error().has_not_leader());
            assert!(!routing.has_locked());
        }
        response
    } else {
        assert!(manager.max_ts() < read_ts);
        let (status, response) = dump_snapshot(&uri);
        let first = match &payload {
            Some(cached) => {
                assert_eq!(status, StatusCode::NOT_MODIFIED);
                cached
            }
            None => {
                assert_eq!(status, StatusCode::OK);
                &response
            }
        };
        assert_eq!(snapshot_value(&engine, first, &key, read_ts).1, b"old");
        assert!(manager.max_ts() >= read_ts, "snapshot failed to publish R");
        prewrite()
    };
    assert!(
        !response.has_region_error() && response.get_errors().is_empty(),
        "{:?}",
        response
    );
    let commit_ts = match mode {
        CommitMode::OnePc => {
            assert_ne!(response.get_one_pc_commit_ts(), 0, "1PC fell back to 2PC");
            TimeStamp::new(response.get_one_pc_commit_ts())
        }
        CommitMode::AsyncCommit => {
            let min_ts = TimeStamp::new(response.get_min_commit_ts());
            assert!(!min_ts.is_zero(), "async commit fell back to 2PC");
            // After apply the persisted lock takes over from the memory lock.
            assert_eq!(dump_snapshot(&uri).1.has_locked(), prewrite_first);
            client.kv_commit(mutations, start_ts, min_ts, true).unwrap()
        }
    };
    let (status, second) = dump_snapshot(&uri);
    assert_eq!(status, StatusCode::OK);
    assert!(!second.has_locked());
    let (version, value) = snapshot_value(&engine, &second, &key, read_ts);
    if prewrite_first {
        assert_eq!(commit_ts, read_ts);
        assert_eq!(version, commit_ts.into_inner());
        assert_eq!(value, b"new");
    } else {
        assert!(commit_ts > read_ts);
        assert_eq!(value, b"old");
        assert_eq!(snapshot_value(&engine, &second, &key, commit_ts).1, b"new");
    }
>>>>>>> 567c146d55 (status_server: preserve columnar snapshot isolation during 1PC and async commit (#7515))
}
