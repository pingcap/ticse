// Copyright 2026 PingCAP, Inc.

use std::{
    io,
    path::{Path, PathBuf},
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    thread,
    time::{Duration, Instant},
};

use grpcio::{ChannelBuilder, EnvBuilder};
use kvengine::{
    NUM_CFS, new_blob_filename, parse_file_id_from_path, table::sstable::BlockCacheType,
};
use kvproto::{
    kvrpcpb::{GetRequest, GetResponse},
    tikvpb::TikvClient,
};
use security::SecurityConfig;
use test_cloud_server::{
    ServerClusterBuilder, TikvWorkerOptions, alloc_node_id,
    client::{ClusterClientOptions, CommitAction, MutateOptions, TxnWriteMethod},
    must_wait,
    oss::prepare_dfs,
};
use test_pd_client::PdWrapper;
use tikv::{config::TikvConfig, storage::pause_next_kv_get_after_snapshot};
use tikv_util::config::{ReadableDuration, ReadableSize};
use uuid::Uuid;

use crate::cases::{FailpointGuard, cfg_notify_hit, i_to_key, i_to_keyspace_key, i_to_val};

fn kvengine_local_dirs(config: &TikvConfig) -> Vec<PathBuf> {
    let mut dirs = Vec::with_capacity(1 + config.kvengine.extra_dirs.len());
    dirs.push(Path::new(&config.storage.data_dir).join("db"));
    dirs.extend(config.kvengine.extra_dirs.iter().map(PathBuf::from));
    dirs
}

fn kvengine_txn_dirs(config: &TikvConfig) -> Vec<PathBuf> {
    kvengine_local_dirs(config)
        .into_iter()
        .map(|dir| dir.join("txn"))
        .collect()
}

fn list_files_with_ext_in_dirs(dirs: &[PathBuf], ext: &str) -> Vec<PathBuf> {
    let mut files = Vec::new();
    for dir in dirs {
        let entries = match std::fs::read_dir(dir) {
            Ok(entries) => entries,
            Err(err) if err.kind() == io::ErrorKind::NotFound => continue,
            Err(err) => panic!("failed to read directory {:?}: {}", dir, err),
        };
        files.extend(
            entries
                .filter_map(|e| e.ok())
                .map(|e| e.path())
                .filter(|path| path.extension().is_some_and(|path_ext| path_ext == ext)),
        );
    }
    files
}

fn count_files_with_ext_in_dirs(dirs: &[PathBuf], ext: &str) -> usize {
    list_files_with_ext_in_dirs(dirs, ext).len()
}

fn raw_get(client: &mut test_cloud_server::client::ClusterClient, key: &[u8]) -> GetResponse {
    let region_id = client.get_region_id(key);
    let ctx = client.new_rpc_ctx(region_id, key).unwrap();
    let kv_client = client.get_kv_client(ctx.get_peer().get_store_id());
    let mut req = GetRequest::default();
    req.set_context(ctx);
    req.set_key(key.to_vec());
    req.set_version(u64::MAX);
    kv_client.kv_get(&req).unwrap()
}

#[test]
fn test_retired_sst_snapshot_requires_fd_eviction_before_data_is_not_ready() {
    run_retired_sst_snapshot_lifecycle(false);
}

#[test]
fn test_async_retired_sst_snapshot_returns_data_is_not_ready() {
    run_retired_sst_snapshot_lifecycle(true);
}

fn run_retired_sst_snapshot_lifecycle(force_async: bool) {
    let node_id = alloc_node_id();
    let mut cluster = test_cloud_server::ServerCluster::new(vec![node_id], |_, cfg| {
        cfg.raft_store.peer_long_check_interval = ReadableDuration::millis(100);
        cfg.raft_store.local_file_gc_timeout = ReadableDuration::hours(1);
        cfg.rocksdb.writecf.write_buffer_size = ReadableSize::kb(1);
        cfg.kvengine.block_cache_type = BlockCacheType::None;
        cfg.readpool.unified.min_thread_count = 4;
        cfg.readpool.unified.max_thread_count = 4;
        cfg.server.grpc_concurrency = 4;
        cfg.server.grpc_keepalive_time = ReadableDuration::secs(60);
        cfg.server.grpc_keepalive_timeout = ReadableDuration::secs(60);
    });
    let compact_guard = FailpointGuard::new().cfg("kvengine_compact", "return");
    let mut client = cluster.new_client();
    let key = i_to_key(0);
    let expected = i_to_val(0);
    let region_id = client.get_region_id(&key);
    for start in (0..1_000).step_by(100) {
        client.put_kv(start..start + 100, i_to_key, i_to_val);
        cluster.flush_memtable(region_id).unwrap();
        assert!(cluster.wait_for_memtable_flushed(region_id, Duration::from_secs(10)));
    }

    let engine = cluster.get_kvengine(node_id);
    must_wait(
        || engine.get_shard_stat(region_id).compaction_score > 1.0,
        10,
        || "test setup did not create compactable L0 SSTs".to_owned(),
    );
    let old_paths = list_files_with_ext_in_dirs(
        &kvengine_local_dirs(cluster.get_node_config(node_id)),
        "sst",
    );
    let old_ids = old_paths
        .iter()
        .map(|path| parse_file_id_from_path(path).unwrap())
        .collect::<Vec<_>>();
    assert!(!old_ids.is_empty(), "test setup created no SSTs");

    let primed_response = raw_get(&mut client, &key);
    assert!(!primed_response.has_region_error(), "{:?}", primed_response);
    assert_eq!(primed_response.get_value(), expected);

    let _async_guard = force_async
        .then(|| FailpointGuard::new().cfg("kvengine_force_async_snapshot", "return(false)"));
    let (async_dispatch_rx, _async_dispatch_guard) = if force_async {
        let (rx, guard) = cfg_notify_hit("kv_get_async_dispatch");
        (Some(rx), Some(guard))
    } else {
        (None, None)
    };
    let (entered_rx, resume_expired) = pause_next_kv_get_after_snapshot(region_id);
    let mut expired_req = GetRequest::default();
    let expired_ctx = client.new_rpc_ctx(region_id, &key).unwrap();
    expired_req.set_context(expired_ctx);
    expired_req.set_key(key.clone());
    expired_req.set_version(u64::MAX);
    let fresh_req = expired_req.clone();
    let server_addr = cluster.get_node_config(node_id).server.addr.clone();
    let env = Arc::new(EnvBuilder::new().cq_count(1).build());
    let channel = ChannelBuilder::new(env)
        .keepalive_time(Duration::from_secs(60))
        .keepalive_timeout(Duration::from_secs(60))
        .connect(&server_addr);
    let expired_tikv = TikvClient::new(channel);
    let expired_request = thread::spawn(move || expired_tikv.kv_get(&expired_req).unwrap());
    entered_rx
        .blocking_recv()
        .expect("get did not retain the old snapshot");

    drop(compact_guard);
    must_wait(
        || engine.get_shard_stat(region_id).l0_table_count == 0,
        30,
        || "compaction did not replace the retained snapshots' L0 SSTs".to_owned(),
    );
    let current_ids = (0..NUM_CFS)
        .flat_map(|cf| engine.get_cf_levels_files(region_id, cf))
        .flatten()
        .map(|(id, ..)| id)
        .collect::<Vec<_>>();
    assert!(
        old_ids.iter().all(|id| !current_ids.contains(id)),
        "compaction metadata still references an old SST"
    );

    let (fresh_entered_rx, resume_fresh) = pause_next_kv_get_after_snapshot(region_id);
    let fresh_env = Arc::new(EnvBuilder::new().cq_count(1).build());
    let fresh_channel = ChannelBuilder::new(fresh_env)
        .keepalive_time(Duration::from_secs(60))
        .keepalive_timeout(Duration::from_secs(60))
        .connect(&server_addr);
    let fresh_tikv = TikvClient::new(fresh_channel);
    let fresh_request = thread::spawn(move || fresh_tikv.kv_get(&fresh_req).unwrap());
    fresh_entered_rx
        .blocking_recv()
        .expect("fresh get did not retain the replacement snapshot");

    for path in &old_paths {
        std::fs::remove_file(path).unwrap();
    }

    for file_id in &old_ids {
        engine.remove_fd_cache(*file_id);
    }
    resume_expired.send(()).unwrap();
    let expired_response = expired_request.join().unwrap();
    assert!(
        expired_response.has_region_error(),
        "{:?}",
        expired_response
    );
    let region_error = expired_response.get_region_error();
    assert!(
        region_error.has_data_is_not_ready(),
        "{:?}",
        expired_response
    );
    let expired = region_error.get_data_is_not_ready();
    assert_eq!(expired.get_region_id(), region_id);
    assert_eq!(expired.get_peer_id(), 0);
    assert_eq!(expired.get_safe_ts(), 0);

    resume_fresh.send(()).unwrap();
    let fresh_response = fresh_request.join().unwrap();
    assert!(!fresh_response.has_region_error(), "{:?}", fresh_response);
    assert_eq!(fresh_response.get_value(), expected);
    if let Some(async_dispatch_rx) = async_dispatch_rx {
        async_dispatch_rx
            .blocking_recv()
            .expect("expired get did not use async read dispatch");
    }
    cluster.stop();
}

// To reproduce https://github.com/tidbcloud/cloud-storage-engine/issues/3281, where file gc
// mistakenly deletes files that have already been loaded locally but haven't
// been applied to the kvengine yet.
#[test]
fn test_no_mistakenly_delete_pending_flushed_files() {
    let node_id = alloc_node_id();
    let cluster = test_cloud_server::ServerCluster::new(vec![node_id], |_, cfg| {
        // Set a short GC timeout and tick interval to trigger the GC procedure faster
        cfg.raft_store.local_file_gc_timeout = ReadableDuration::millis(300);
        cfg.raft_store.local_file_gc_tick_interval = ReadableDuration::millis(300);
        // Set a small write buffer size to trigger flush faster
        cfg.rocksdb.writecf.write_buffer_size = ReadableSize::kb(1);
        // Set a short file TTL to ensure file reads happen.
        cfg.kvengine.file_ttl = 1;
    });

    // Enable failpoint to pause after load local files before apply.
    fail::cfg("after_load_local_files", "pause").unwrap();

    // Write some data to trigger flush
    let mut client = cluster.new_client();
    client.put_kv(0..100, i_to_key, i_to_val);

    // Wait for GC to run
    thread::sleep(Duration::from_secs(1));

    // Remove failpoint and wait for apply and ttl cache expire
    fail::remove("after_load_local_files");
    thread::sleep(Duration::from_secs(2));

    // This will trigger a local file read in contains_in_older_table.
    client.del_kv(0..10, i_to_key);
}

// This test verifies that local file GC takes a snapshot of the filesystem at
// the beginning of its process, and any new files created after the snapshot
// (e.g., by post-split region) will be ignored and not participate in the GC
// process. This ensures that GC only considers files that existed at the time
// the snapshot was taken, preventing accidental deletion of newly created
// files.
#[test]
fn test_no_mistakenly_delete_files_when_region_split() {
    let node_id = alloc_node_id();
    let cluster = test_cloud_server::ServerCluster::new(vec![node_id], |_, cfg| {
        // Set a short GC timeout and tick interval to trigger the GC procedure faster
        cfg.raft_store.local_file_gc_timeout = ReadableDuration::millis(300);
        cfg.raft_store.local_file_gc_tick_interval = ReadableDuration::millis(300);
        // Set a small write buffer size to trigger flush faster
        cfg.rocksdb.writecf.write_buffer_size = ReadableSize::kb(1);
        // Set a short file TTL to ensure file reads happen.
        cfg.kvengine.file_ttl = 1;
    });

    // Enable failpoint to pause after load local files before apply.
    fail::cfg("after_load_local_files", "pause").unwrap();

    // Write some data to trigger flush
    let mut client = cluster.new_client();
    client.put_kv(0..100, i_to_key, i_to_val);

    // Wait for GC to run
    fail::cfg("after_gc_collect_kvengine_files", "pause").unwrap();
    thread::sleep(Duration::from_secs(1));

    // Split a new shard and write some data to the new shard to trigger flush on
    // the new shard.
    let split_key = b"xkey50";
    client.split(split_key);
    cluster.wait_pd_region_count(2);
    client.put_kv(0..100, i_to_key, i_to_val);

    // Wait for files to exceeds the local_file_gc_timeout.
    thread::sleep(Duration::from_secs(1));

    // Remove failpoint to resume GC.
    fail::remove("after_gc_collect_kvengine_files");
    // Wait for GC to finish.
    thread::sleep(Duration::from_secs(1));

    // Verify that SST files are not deleted.
    let config = cluster.get_node_config(node_id);
    let local_dirs = kvengine_local_dirs(config);
    let sst_count = count_files_with_ext_in_dirs(&local_dirs, "sst");
    assert_ne!(sst_count, 0, "the number of SST files should not be 0");
}

#[test]
fn test_gc_collects_leaked_blob_file() {
    let node_id = alloc_node_id();
    let cluster = test_cloud_server::ServerCluster::new(vec![node_id], |_, cfg| {
        cfg.raft_store.local_file_gc_timeout = ReadableDuration::millis(200);
        cfg.raft_store.local_file_gc_tick_interval = ReadableDuration::millis(100);
    });

    let config = cluster.get_node_config(node_id);
    let local_dirs = kvengine_local_dirs(config);
    let leaked_blob = local_dirs[0].join(new_blob_filename(0xdead_beef_dead_beef));
    std::fs::write(&leaked_blob, b"orphan blob").unwrap();
    assert!(
        leaked_blob.exists(),
        "test setup failed: leaked blob missing"
    );

    thread::sleep(Duration::from_millis(500));

    let start = Instant::now();
    while leaked_blob.exists() {
        if start.elapsed() > Duration::from_secs(5) {
            panic!("leaked blob file was not collected: {:?}", leaked_blob);
        }
        thread::sleep(Duration::from_millis(100));
    }
}

// This test verifies that txn files are properly protected from GC during their
// lifecycle. The test:
// 1. Pauses txn file apply using failpoint after files are downloaded but
//    before apply
// 2. Lets GC run while files are in this intermediate state
// 3. Verifies that GC correctly protects these files and does not delete them
// This ensures the GC protection mechanism works for files that are downloaded
// but not yet applied.
#[test]
fn test_no_mistakenly_delete_txn_files() {
    const KEYSPACE_ID: u32 = 10;
    let (_temp_dir, mut oss, dfs_config) = prepare_dfs("test");
    let pd_wrapper = PdWrapper::new_test(1, &SecurityConfig::default(), None);

    let node_id = alloc_node_id();
    let mut cluster = ServerClusterBuilder::new(vec![node_id], |_, cfg| {
        cfg.dfs = dfs_config.clone();
        // Set a short GC timeout and tick interval to trigger the GC procedure faster
        cfg.raft_store.local_file_gc_timeout = ReadableDuration::secs(1);
        cfg.raft_store.local_file_gc_tick_interval = ReadableDuration::secs(1);
        // Set a short file TTL to ensure file reads happen.
        cfg.kvengine.file_ttl = 1;
    })
    .pd(pd_wrapper)
    .build();
    cluster.start_tikv_workers(vec![alloc_node_id()], TikvWorkerOptions::default());
    cluster.wait_region_replicated(&[], 1);

    // Enable failpoint to pause after load local files before apply.
    fail::cfg("after_load_local_txn_files", "pause").unwrap();

    let mut client = cluster.new_client_opt(ClusterClientOptions {
        txn_file_max_chunk_size: Some(1024),
        ..Default::default()
    });
    client.split_keyspace(KEYSPACE_ID);

    // Write data using txn file method to generate txn files. We use a separate
    // thread instead of the main thread, because pausing
    // `after_load_local_txn_files` will block the `try_put_kv` procedure and
    // thus block the main thread.
    let write_handle = thread::spawn(move || {
        let gen_key = i_to_keyspace_key(KEYSPACE_ID);
        client
            .try_put_kv(
                0..100,
                &gen_key,
                |i: usize| format!("value_{:03}", i).into_bytes().repeat(3),
                MutateOptions {
                    commit_action: CommitAction::AsyncCommitSecondaryKeys(Duration::ZERO),
                    write_method: TxnWriteMethod::FileBased,
                    ..Default::default()
                },
            )
            .unwrap();
    });

    // Wait for GC to run (while txn file apply is paused)
    thread::sleep(Duration::from_secs(1));

    // Async prepare tracks unapplied txn files before apply resumes, so GC
    // must not delete the downloaded files while apply is paused here.
    // Check txn directory: <temp_dir>/cluster_<id>/<node_id>/db/txn/ Assert txn
    // files should NOT be empty (should be protected from GC)
    let config = cluster.get_node_config(node_id);
    let txn_dirs = kvengine_txn_dirs(config);
    let txn_files = list_files_with_ext_in_dirs(&txn_dirs, "txn");
    assert!(
        !txn_files.is_empty(),
        "test failed: all txn files were deleted by GC!"
    );
    fail::remove("after_load_local_txn_files");
    write_handle.join().unwrap();
    oss.shutdown();
}

// This test verifies that local file GC takes a snapshot of the filesystem at
// the beginning of its process, and any new files created after the snapshot
// (e.g., by post-split region) will be ignored and not participate in the GC
// process. This ensures that GC only considers files that existed at the time
// the snapshot was taken, preventing accidental deletion of newly created
// files.
#[test]
fn test_no_mistakenly_delete_txn_files_when_region_split() {
    const KEYSPACE_ID: u32 = 10;
    let (_temp_dir, mut oss, dfs_config) = prepare_dfs("test");
    let pd_wrapper = PdWrapper::new_test(1, &SecurityConfig::default(), None);

    let node_id = alloc_node_id();
    let mut cluster = ServerClusterBuilder::new(vec![node_id], |_, cfg| {
        cfg.dfs = dfs_config.clone();
        // Set a short GC timeout and tick interval to trigger the GC procedure faster
        cfg.raft_store.local_file_gc_timeout = ReadableDuration::millis(500);
        cfg.raft_store.local_file_gc_tick_interval = ReadableDuration::millis(500);
        // Set a short file TTL to ensure file reads happen.
        cfg.kvengine.file_ttl = 1;
    })
    .pd(pd_wrapper)
    .build();
    cluster.start_tikv_workers(vec![alloc_node_id()], TikvWorkerOptions::default());
    cluster.wait_region_replicated(&[], 1);

    // Enable failpoint to pause after file download but before apply
    fail::cfg("after_load_local_txn_files", "pause").unwrap();
    fail::cfg("after_gc_collect_kvengine_files", "pause").unwrap();

    // Create client with txn file support and write data using txn file method
    let mut client = cluster.new_client_opt(ClusterClientOptions {
        txn_file_max_chunk_size: Some(1024),
        ..Default::default()
    });
    let config = cluster.get_node_config(node_id);
    client.split_keyspace(KEYSPACE_ID);

    // Write data using txn file method to generate txn files then split the
    // region to generate another newer txn files.
    //
    // See comments in test_no_mistakenly_delete_txn_files for the purpose of
    // using a separate thread.
    let write_handle = thread::spawn(move || {
        let gen_key = i_to_keyspace_key(KEYSPACE_ID);
        client
            .try_put_kv(
                0..100,
                &gen_key,
                |i: usize| format!("value_{:03}", i).into_bytes().repeat(3),
                MutateOptions {
                    commit_action: CommitAction::AsyncCommitSecondaryKeys(Duration::ZERO),
                    write_method: TxnWriteMethod::FileBased,
                    ..Default::default()
                },
            )
            .unwrap();
        // Wait for txn files to be collected by local gc procedure.
        thread::sleep(Duration::from_secs(1));

        let split_key = b"xkey50";
        client.split(split_key);
        thread::sleep(Duration::from_millis(300));
        // Create new txn file by the post-split region.
        client
            .try_put_kv(
                0..100,
                &gen_key,
                |i: usize| format!("value_{:03}", i).into_bytes().repeat(3),
                MutateOptions {
                    commit_action: CommitAction::AsyncCommitSecondaryKeys(Duration::ZERO),
                    write_method: TxnWriteMethod::FileBased,
                    ..Default::default()
                },
            )
            .unwrap();
    });

    // Wait for txn files to be collected by local gc procedure.
    thread::sleep(Duration::from_secs(1));
    fail::remove("after_load_local_txn_files");
    // Wait for region split + put finish.
    thread::sleep(Duration::from_secs(1));

    // Continue GC.
    fail::remove("after_gc_collect_kvengine_files");
    // Wait for GC to finish
    thread::sleep(Duration::from_secs(1));

    // Check txn directory: <temp_dir>/cluster_<id>/<node_id>/db/txn/
    // Assert txn files should NOT be empty (should be protected from GC)
    let txn_dirs = kvengine_txn_dirs(config);
    let txn_files = list_files_with_ext_in_dirs(&txn_dirs, "txn");
    assert!(
        !txn_files.is_empty(),
        "test failed: all txn files were deleted by GC!"
    );
    write_handle.join().unwrap();
    oss.shutdown();
}

// This test verifies that files are protected during node restart when shard
// meta is successfully persisted. The test simulates a scenario where:
// 1. Files are preprocessed and shard meta is successfully persisted to disk
// 2. During TiKVServer::setup, the persisted changeset is applied to kvengine
// 3. When GC worker starts later in TiKVServer::run, these files are already
//    tracked in kvengine's metadata
// 4. GC correctly protects these files from deletion since they are properly
//    tracked
// This ensures that files are safe from GC when they are properly recorded in
// kvengine's metadata through successful shard meta persistence and apply.
#[test]
fn test_no_mistakenly_delete_files_when_node_restart() {
    let node_id = alloc_node_id();
    let mut cluster = test_cloud_server::ServerCluster::new(vec![node_id], |_, cfg| {
        // Set a short GC timeout and tick interval to trigger the GC procedure faster
        cfg.raft_store.local_file_gc_timeout = ReadableDuration::millis(300);
        cfg.raft_store.local_file_gc_tick_interval = ReadableDuration::millis(300);
        // Set a small write buffer size to trigger flush faster
        cfg.rocksdb.writecf.write_buffer_size = ReadableSize::kb(1);
        // Set a short file TTL to ensure file reads happen.
        cfg.kvengine.file_ttl = 1;
    });

    // Enable failpoint to pause after load local files before apply.
    fail::cfg("after_load_local_files", "pause").unwrap();

    // Write some data to trigger flush
    let mut client = cluster.new_client();
    client.put_kv(0..100, i_to_key, i_to_val);
    // Wait for ShardMeta is persisted to the disk, so that recover_change_set()
    // will apply the change set to kvengine during TikvServer::setup().
    thread::sleep(Duration::from_secs(1));

    // Stop the node.
    cluster.stop_node(node_id);
    // Enable skip tracking files in preprocess change set.
    fail::cfg("before_track_pending_files", "return").unwrap();

    cluster.start_node(node_id, |_, cfg| {
        // Set a short GC timeout and tick interval to trigger the GC procedure faster
        cfg.raft_store.local_file_gc_timeout = ReadableDuration::millis(300);
        cfg.raft_store.local_file_gc_tick_interval = ReadableDuration::millis(300);
        // Set a small write buffer size to trigger flush faster
        cfg.rocksdb.writecf.write_buffer_size = ReadableSize::kb(1);
        // Set a short file TTL to ensure file reads happen.
        cfg.kvengine.file_ttl = 1;
    });

    // Wait for GC to run
    thread::sleep(Duration::from_secs(1));

    let config = cluster.get_node_config(node_id);
    let local_dirs = kvengine_local_dirs(config);
    let sst_count = count_files_with_ext_in_dirs(&local_dirs, "sst");
    assert_ne!(sst_count, 0, "the number of SST files should not be 0");
}

// This test verifies the handling of files during node restart when shard meta
// persistence is unpersisted. The test simulates a scenario where:
// 1. Files are preprocessed but shard meta (preprocess index) is not persisted
//    to disk yet.
// 2. Node restarts in this intermediate state
// 3. GC runs and might mistakenly delete these files
// 4. Preprocess is re-executed and files are re-downloaded
// This ensures that even if GC deletes files that weren't properly tracked due
// to incomplete shard meta persistence, the system can recover by
// re-downloading the files during preprocess.
#[test]
fn test_no_mistakenly_delete_files_when_node_restart_and_failed_to_persist_shard_meta() {
    const KEYSPACE_ID: u32 = 10;
    let (_temp_dir, mut oss, dfs_config) = prepare_dfs("test");
    let pd_wrapper = PdWrapper::new_test(1, &SecurityConfig::default(), None);

    let node_id = alloc_node_id();
    let mut cluster = ServerClusterBuilder::new(vec![node_id], |_, cfg| {
        cfg.dfs = dfs_config.clone();
        // Set a small write buffer size to trigger flush faster
        cfg.rocksdb.writecf.write_buffer_size = ReadableSize::kb(1);
    })
    .pd(pd_wrapper)
    .build();
    cluster.start_tikv_workers(vec![alloc_node_id()], TikvWorkerOptions::default());
    cluster.wait_region_replicated(&[], 1);

    // Enable failpoint to pause after load local files before apply.
    fail::cfg("after_load_local_files", "pause").unwrap();
    fail::cfg("skip_apply_flush_shard_meta", "return").unwrap();

    // Write some data to trigger flush (creates SST files)
    let mut client = cluster.new_client();
    client.put_kv(0..100, i_to_key, i_to_val);

    // Create client with txn file support and write data using txn file method
    // (creates Txn files)
    let mut txn_client = cluster.new_client_opt(ClusterClientOptions {
        txn_file_max_chunk_size: Some(1024),
        ..Default::default()
    });
    txn_client.split_keyspace(KEYSPACE_ID);

    // Write data using txn file method to generate txn files
    let write_handle = thread::spawn(move || {
        let gen_key = i_to_keyspace_key(KEYSPACE_ID);
        txn_client
            .try_put_kv(
                0..50,
                &gen_key,
                |i: usize| format!("txn_value_{:03}", i).into_bytes().repeat(3),
                MutateOptions {
                    commit_action: CommitAction::AsyncCommitSecondaryKeys(Duration::ZERO),
                    write_method: TxnWriteMethod::FileBased,
                    ..Default::default()
                },
            )
            .unwrap();
    });

    // Wait for ShardMeta is persisted to the disk, so that recover_change_set()
    // will apply the change set to kvengine during TikvServer::setup().
    thread::sleep(Duration::from_secs(1));

    // Wait for txn file write to complete
    write_handle.join().unwrap();

    // Stop the node.
    cluster.stop_node(node_id);

    let config = cluster.get_node_config(node_id);
    let local_dirs = kvengine_local_dirs(config);
    let txn_dirs: Vec<_> = local_dirs.iter().map(|dir| dir.join("txn")).collect();

    // Manually delete all SST files from data_dir to simulate GC deletion
    // Note: Simulating GC deletion during preprocessing is not simple to implement,
    // so we use manual file deletion to achieve similar effects.
    let sst_files = list_files_with_ext_in_dirs(&local_dirs, "sst");
    for sst_file in sst_files {
        if let Err(e) = std::fs::remove_file(&sst_file) {
            panic!("failed to delete SST file {:?}: {}", sst_file, e);
        }
    }

    // Manually delete all Txn files from txn directory to simulate GC deletion
    let txn_files = list_files_with_ext_in_dirs(&txn_dirs, "txn");
    for txn_file in txn_files {
        if let Err(e) = std::fs::remove_file(&txn_file) {
            panic!("failed to delete Txn file {:?}: {}", txn_file, e);
        }
    }

    cluster.start_node(node_id, |_, cfg| {
        // Set a short GC timeout and tick interval to trigger the GC procedure faster
        cfg.raft_store.local_file_gc_timeout = ReadableDuration::millis(300);
        cfg.raft_store.local_file_gc_tick_interval = ReadableDuration::millis(300);
        // Set a small write buffer size to trigger flush faster
        cfg.rocksdb.writecf.write_buffer_size = ReadableSize::kb(1);
        // Set a short file TTL to ensure file reads happen.
        cfg.kvengine.file_ttl = 1;
    });
    // Wait for preprocess load files
    thread::sleep(Duration::from_secs(1));

    // Verify SST files are re-downloaded
    let sst_count = count_files_with_ext_in_dirs(&local_dirs, "sst");
    assert_ne!(sst_count, 0, "the number of SST files should not be 0");

    // Verify Txn files are re-downloaded
    let txn_count = count_files_with_ext_in_dirs(&txn_dirs, "txn");
    assert_ne!(txn_count, 0, "the number of Txn files should not be 0");

    oss.shutdown();
}

// This test verifies that even if a previous change set apply is aborted
// abnormally (e.g., abort by shard version not match), leaving tracked pending
// files behind, subsequent normal writes or change set applies will clean up
// these leftover tracked files during their own apply process, thus preventing
// memory leaks in unapplied_pending_files.
#[test]
fn test_no_pending_files_leak_when_abort_change_set_apply() {
    let node_id = alloc_node_id();
    let cluster = test_cloud_server::ServerCluster::new(vec![node_id], |_, cfg| {
        // Set a small write buffer size to trigger flush faster
        cfg.rocksdb.writecf.write_buffer_size = ReadableSize::kb(1);
    });

    // Keep cleanup disabled until a flushed change set has definitely left
    // pending files behind.
    fail::cfg("before_cleanup_unapplied_pending_files", "return").unwrap();

    let mut client = cluster.new_client();
    let shard_id = client.get_region_id(&i_to_key(0));
    client.put_kv(0..100, i_to_key, i_to_val);
    cluster.flush_memtable(shard_id).unwrap();
    assert!(cluster.wait_for_memtable_flushed(shard_id, Duration::from_secs(10)));

    let engine = cluster.get_kvengine(node_id);
    let shard = engine.get_shard(shard_id).unwrap();
    must_wait(
        || !shard.get_unapplied_pending_files().is_empty(),
        10,
        || "aborted change set did not leave pending files".to_string(),
    );

    fail::remove("before_cleanup_unapplied_pending_files");
    client.put_kv(100..101, i_to_key, i_to_val);
    cluster.flush_memtable(shard_id).unwrap();
    assert!(cluster.wait_for_memtable_flushed(shard_id, Duration::from_secs(10)));
    must_wait(
        || shard.get_unapplied_pending_files().is_empty(),
        10,
        || "pending files were not cleaned up by the next change set".to_string(),
    );
}

// This test verifies that even if a previous txn file apply is aborted
// abnormally, leaving tracked pending files behind, subsequent normal writes or
// txn file applies will clean up these leftover tracked files during their own
// apply process, thus preventing memory leaks in unapplied_pending_files.
#[test]
fn test_no_pending_files_leak_when_abort_txn_file_apply() {
    const KEYSPACE_ID: u32 = 10;
    let (_temp_dir, mut oss, dfs_config) = prepare_dfs("test");
    let pd_wrapper = PdWrapper::new_test(1, &SecurityConfig::default(), None);

    let node_id = alloc_node_id();
    let mut cluster = ServerClusterBuilder::new(vec![node_id], |_, cfg| {
        cfg.dfs = dfs_config.clone();
    })
    .pd(pd_wrapper)
    .build();
    cluster.start_tikv_workers(vec![alloc_node_id()], TikvWorkerOptions::default());
    cluster.wait_region_replicated(&[], 1);

    // Configure failpoint to abort the first cleanup by returning early.
    // This simulates a scenario where the first txn file apply is aborted,
    // leaving tracked pending files. When the subsequent txn file is applied,
    // it should clean up all pending files including those left by the first abort.
    fail::cfg("before_cleanup_unapplied_pending_files", "1*return").unwrap();

    let mut client = cluster.new_client_opt(ClusterClientOptions {
        txn_file_max_chunk_size: Some(1024),
        ..Default::default()
    });
    client.split_keyspace(KEYSPACE_ID);

    let shard_id = client.get_region_id(&i_to_key(0));
    let gen_key = i_to_keyspace_key(KEYSPACE_ID);
    // Will generate two txn file logs because the size exceeds the
    // `txn_file_max_chunk_size`.
    client
        .try_put_kv(
            0..100,
            &gen_key,
            |i: usize| format!("value_{:03}", i).into_bytes().repeat(3),
            MutateOptions {
                commit_action: CommitAction::AsyncCommitSecondaryKeys(Duration::ZERO),
                write_method: TxnWriteMethod::FileBased,
                ..Default::default()
            },
        )
        .unwrap();

    let engine = cluster.get_kvengine(node_id);
    let shard = engine.get_shard(shard_id).unwrap();
    let pending_files = shard.get_unapplied_pending_files();
    assert!(
        pending_files.is_empty(),
        "pending files should be empty after cleanup"
    );
    fail::remove("before_cleanup_unapplied_pending_files");
    oss.shutdown();
}

// Verifies GC tolerates NotFound when tmp SST is renamed to SST during metadata
// check.
//
// T1: pause GC at before_gc_check_tmp_metadata and writer at
//     before_rename_tmp_to_sst.
// T2: unblock writer so tmp->sst completes before GC checks metadata.
// T3: resume GC; it should handle NotFound and continue processing.
#[test]
fn test_gc_tmp_file_metadata_race() {
    let node_id = alloc_node_id();
    let cluster = test_cloud_server::ServerCluster::new(vec![node_id], |_, cfg| {
        cfg.raft_store.local_file_gc_timeout = ReadableDuration::millis(50);
        cfg.raft_store.local_file_gc_tick_interval = ReadableDuration::millis(50);
        cfg.rocksdb.writecf.write_buffer_size = ReadableSize::kb(1);
    });

    let mut client = cluster.new_client();
    let gc_failed = Arc::new(AtomicBool::new(false));
    fail::cfg_callback("gc_kv_files_failed", {
        let gc_failed = gc_failed.clone();
        move || {
            gc_failed.store(true, Ordering::SeqCst);
        }
    })
    .unwrap();

    // T1: pause GC at metadata check and writer at rename.
    fail::cfg("before_gc_check_tmp_metadata", "pause").unwrap();
    fail::cfg("before_rename_tmp_to_sst", "pause").unwrap();

    let writer_handle = thread::spawn(move || {
        client.put_kv(0..200, i_to_key, i_to_val);
    });
    // Wait for writer to create tmp files before GC starts processing.
    thread::sleep(Duration::from_millis(500));

    // T2: unblock writer so tmp->sst completes before GC checks metadata.
    fail::remove("before_rename_tmp_to_sst");
    thread::sleep(Duration::from_millis(500));
    // T3: resume GC; it should handle NotFound and continue processing.
    fail::remove("before_gc_check_tmp_metadata");
    thread::sleep(Duration::from_millis(500));

    writer_handle
        .join()
        .expect("writer thread should not panic");
    fail::remove("gc_kv_files_failed");
    assert!(!gc_failed.load(Ordering::SeqCst), "GC should not fail");
}

// Verifies GC tolerates NotFound when tmp SST is deleted between metadata check
// and removal.
//
// T1: pause GC at before_gc_remove_tmp_file and writer at
//     before_rename_tmp_to_sst.
// T2: unblock writer so tmp->sst completes and tmp files are removed.
// T3: resume GC; it should handle NotFound and continue processing.
#[test]
fn test_gc_tmp_file_remove_race() {
    let node_id = alloc_node_id();
    let cluster = test_cloud_server::ServerCluster::new(vec![node_id], |_, cfg| {
        cfg.raft_store.local_file_gc_timeout = ReadableDuration::millis(50);
        cfg.raft_store.local_file_gc_tick_interval = ReadableDuration::millis(50);
        cfg.rocksdb.writecf.write_buffer_size = ReadableSize::kb(1);
    });

    let mut client = cluster.new_client();
    let gc_failed = Arc::new(AtomicBool::new(false));
    fail::cfg_callback("gc_kv_files_failed", {
        let gc_failed = gc_failed.clone();
        move || {
            gc_failed.store(true, Ordering::SeqCst);
        }
    })
    .unwrap();

    // T1: pause GC at remove and writer at rename.
    fail::cfg("before_gc_remove_tmp_file", "pause").unwrap();
    fail::cfg("before_rename_tmp_to_sst", "pause").unwrap();

    let writer_handle = thread::spawn(move || {
        client.put_kv(0..200, i_to_key, i_to_val);
    });
    // Wait for tmp files to be created and GC to check metadata.
    thread::sleep(Duration::from_millis(500));

    // T2: unblock writer so tmp->sst completes and tmp files are removed.
    fail::remove("before_rename_tmp_to_sst");
    thread::sleep(Duration::from_millis(500));
    // T3: resume GC; it should handle NotFound and continue processing.
    fail::remove("before_gc_remove_tmp_file");
    thread::sleep(Duration::from_millis(500));

    writer_handle
        .join()
        .expect("writer thread should not panic");
    fail::remove("gc_kv_files_failed");
    assert!(!gc_failed.load(Ordering::SeqCst), "GC should not fail");
}

// Verifies GC tolerates NotFound when txn tmp files are renamed to txn during
// metadata check.
//
// T1: pause GC at before_gc_check_txn_tmp_metadata and writer at
//     before_rename_tmp_to_txn.
// T2: unblock writer so tmp->txn completes before GC checks metadata.
// T3: resume GC; it should handle NotFound and continue processing.
#[test]
fn test_gc_txn_tmp_metadata_race() {
    const KEYSPACE_ID: u32 = 10;
    let (_temp_dir, mut oss, dfs_config) = prepare_dfs("test");
    let pd_wrapper = PdWrapper::new_test(1, &SecurityConfig::default(), None);

    let node_id = alloc_node_id();
    let mut cluster = ServerClusterBuilder::new(vec![node_id], |_, cfg| {
        cfg.dfs = dfs_config.clone();
        cfg.raft_store.enable_inner_key_offset = true;
        cfg.raft_store.local_file_gc_timeout = ReadableDuration::millis(100);
        cfg.raft_store.local_file_gc_tick_interval = ReadableDuration::millis(50);
    })
    .pd(pd_wrapper)
    .build();
    cluster.start_tikv_workers(vec![alloc_node_id()], TikvWorkerOptions::default());
    cluster.wait_region_replicated(&[], 1);

    let mut client = cluster.new_client_opt(ClusterClientOptions {
        txn_file_max_chunk_size: Some(1024),
        ..Default::default()
    });
    client.split_keyspace(KEYSPACE_ID);
    let gen_key = i_to_keyspace_key(KEYSPACE_ID);
    let gc_failed = Arc::new(AtomicBool::new(false));
    fail::cfg_callback("gc_kv_files_failed", {
        let gc_failed = gc_failed.clone();
        move || {
            gc_failed.store(true, Ordering::SeqCst);
        }
    })
    .unwrap();

    // T1: pause GC at metadata check and writer at rename.
    fail::cfg("before_gc_check_txn_tmp_metadata", "pause").unwrap();
    fail::cfg("before_rename_tmp_to_txn", "pause").unwrap();

    let writer_handle = thread::spawn(move || {
        client
            .try_put_kv(
                0..100,
                &gen_key,
                |i: usize| format!("value_{:03}", i).into_bytes().repeat(3),
                MutateOptions {
                    commit_action: CommitAction::AsyncCommitSecondaryKeys(Duration::ZERO),
                    write_method: TxnWriteMethod::FileBased,
                    ..Default::default()
                },
            )
            .expect("writer should succeed");
    });
    // Wait for txn tmp files to be generated before GC interleaves.
    thread::sleep(Duration::from_millis(500));

    // T2: unblock writer so tmp->txn completes before GC checks metadata.
    fail::remove("before_rename_tmp_to_txn");
    thread::sleep(Duration::from_millis(500));
    // T3: resume GC; it should handle NotFound and continue processing.
    fail::remove("before_gc_check_txn_tmp_metadata");
    thread::sleep(Duration::from_millis(500));

    writer_handle
        .join()
        .expect("writer thread should not panic");
    fail::remove("gc_kv_files_failed");
    assert!(!gc_failed.load(Ordering::SeqCst), "GC should not fail");
    oss.shutdown();
}

// Verifies GC tolerates NotFound when txn tmp files are deleted between
// metadata check and removal.
//
// T1: pause GC at before_gc_remove_txn_tmp_file and writer at
//     before_rename_tmp_to_txn.
// T2: unblock writer so tmp->txn completes and tmp files are removed.
// T3: resume GC; it should handle NotFound and continue processing.
#[test]
fn test_gc_txn_tmp_remove_race() {
    const KEYSPACE_ID: u32 = 10;
    let (_temp_dir, mut oss, dfs_config) = prepare_dfs("test");
    let pd_wrapper = PdWrapper::new_test(1, &SecurityConfig::default(), None);

    let node_id = alloc_node_id();
    let mut cluster = ServerClusterBuilder::new(vec![node_id], |_, cfg| {
        cfg.dfs = dfs_config.clone();
        cfg.raft_store.enable_inner_key_offset = true;
        cfg.raft_store.local_file_gc_timeout = ReadableDuration::millis(100);
        cfg.raft_store.local_file_gc_tick_interval = ReadableDuration::millis(50);
    })
    .pd(pd_wrapper)
    .build();
    cluster.start_tikv_workers(vec![alloc_node_id()], TikvWorkerOptions::default());
    cluster.wait_region_replicated(&[], 1);

    let mut client = cluster.new_client_opt(ClusterClientOptions {
        txn_file_max_chunk_size: Some(1024),
        ..Default::default()
    });
    client.split_keyspace(KEYSPACE_ID);
    let gen_key = i_to_keyspace_key(KEYSPACE_ID);
    let gc_failed = Arc::new(AtomicBool::new(false));
    fail::cfg_callback("gc_kv_files_failed", {
        let gc_failed = gc_failed.clone();
        move || {
            gc_failed.store(true, Ordering::SeqCst);
        }
    })
    .unwrap();
    // T1: pause GC at remove and writer at rename.
    fail::cfg("before_gc_check_txn_tmp_metadata", "pause").unwrap();
    fail::cfg("before_gc_remove_txn_tmp_file", "pause").unwrap();
    fail::cfg("before_rename_tmp_to_txn", "pause").unwrap();

    let writer_handle = thread::spawn(move || {
        client
            .try_put_kv(
                0..100,
                &gen_key,
                |i: usize| format!("value_{:03}", i).into_bytes().repeat(3),
                MutateOptions {
                    commit_action: CommitAction::AsyncCommitSecondaryKeys(Duration::ZERO),
                    write_method: TxnWriteMethod::FileBased,
                    ..Default::default()
                },
            )
            .expect("writer should succeed");
    });
    // Wait for txn tmp files to exist and GC to check metadata.
    thread::sleep(Duration::from_millis(500));

    fail::remove("before_gc_check_txn_tmp_metadata");
    thread::sleep(Duration::from_millis(500));
    // T2: unblock writer so tmp->txn completes and tmp files are removed.
    fail::remove("before_rename_tmp_to_txn");
    thread::sleep(Duration::from_millis(500));
    // T3: resume GC; it should handle NotFound and continue processing.
    fail::remove("before_gc_remove_txn_tmp_file");
    thread::sleep(Duration::from_millis(500));

    writer_handle
        .join()
        .expect("writer thread should not panic");
    fail::remove("gc_kv_files_failed");
    assert!(!gc_failed.load(Ordering::SeqCst), "GC should not fail");
    oss.shutdown();
}

// Verifies GC tolerates NotFound when importer file is deleted before metadata
// check.
//
// T1: create old importer SST file and pause GC at
//     before_gc_check_importer_metadata.
// T2: another thread deletes the file while GC is blocked.
// T3: resume GC; it should handle NotFound and continue processing.
#[test]
fn test_gc_importer_file_metadata_race() {
    let node_id = alloc_node_id();
    let cluster = test_cloud_server::ServerCluster::new(vec![node_id], |_, cfg| {
        cfg.raft_store.local_file_gc_timeout = ReadableDuration::millis(200);
        cfg.raft_store.local_file_gc_tick_interval = ReadableDuration::millis(100);
    });

    let config = cluster.get_node_config(node_id);
    let import_dir = Path::new(&config.storage.data_dir).join("import");
    std::fs::create_dir_all(&import_dir).unwrap();

    let gc_failed = Arc::new(AtomicBool::new(false));
    fail::cfg_callback("gc_importer_files_failed", {
        let gc_failed = gc_failed.clone();
        move || {
            gc_failed.store(true, Ordering::SeqCst);
        }
    })
    .unwrap();

    let uuid = Uuid::new_v4();
    let file_name = format!("{}_{}_{}_{}_default.sst", uuid, 42, 1, 1);
    let path_for_delete = import_dir.join(file_name);
    // T1: create old importer SST file and pause GC at metadata check.
    fail::cfg("before_gc_check_importer_metadata", "pause").unwrap();

    std::fs::write(&path_for_delete, b"fake sst data").unwrap();
    // Wait for file to become old enough (timeout 200ms) and GC to reach failpoint.
    thread::sleep(Duration::from_millis(500));

    // T2: another thread deletes the file while GC is blocked.
    let path_for_delete_clone = path_for_delete.clone();
    let delete_thread = thread::spawn(move || {
        let _ = std::fs::remove_file(path_for_delete_clone);
    });
    thread::sleep(Duration::from_millis(500));
    // T3: resume GC; it should handle NotFound and continue processing.
    fail::remove("before_gc_check_importer_metadata");
    thread::sleep(Duration::from_millis(500));

    delete_thread
        .join()
        .expect("delete thread should not panic");
    fail::remove("gc_importer_files_failed");
    assert!(!gc_failed.load(Ordering::SeqCst), "GC should not fail");
}

// Verifies GC tolerates NotFound when importer file is deleted during delete
// operation.
//
// T1: create old importer SST file and pause GC at
//     before_gc_remove_importer_file (after metadata check).
// T2: another thread deletes the file while GC is blocked.
// T3: resume GC; delete_file should handle NotFound and continue processing.
#[test]
fn test_gc_importer_file_remove_race() {
    let node_id = alloc_node_id();
    let cluster = test_cloud_server::ServerCluster::new(vec![node_id], |_, cfg| {
        cfg.raft_store.local_file_gc_timeout = ReadableDuration::millis(200);
        cfg.raft_store.local_file_gc_tick_interval = ReadableDuration::millis(100);
    });

    let config = cluster.get_node_config(node_id);
    let import_dir = Path::new(&config.storage.data_dir).join("import");
    std::fs::create_dir_all(&import_dir).unwrap();

    let gc_failed = Arc::new(AtomicBool::new(false));
    fail::cfg_callback("gc_importer_files_failed", {
        let gc_failed = gc_failed.clone();
        move || {
            gc_failed.store(true, Ordering::SeqCst);
        }
    })
    .unwrap();

    let uuid = Uuid::new_v4();
    let file_name = format!("{}_{}_{}_{}_default.sst", uuid, 42, 1, 1);
    let path_for_delete = import_dir.join(file_name);
    // T1: create old importer SST file and pause GC at remove (after metadata
    // check).
    fail::cfg("before_gc_remove_importer_file", "pause").unwrap();

    std::fs::write(&path_for_delete, b"fake sst data").unwrap();
    // Wait for file to become old enough (timeout 200ms) and GC to check metadata
    // and reach failpoint.
    thread::sleep(Duration::from_millis(500));

    // T2: another thread deletes the file while GC is blocked.
    // delete_file checks path.exists() first, but race between exists() and
    // remove_file() can still cause NotFound, which should be handled gracefully.
    let path_for_delete_clone = path_for_delete.clone();
    let delete_thread = thread::spawn(move || {
        let _ = std::fs::remove_file(path_for_delete_clone);
    });
    thread::sleep(Duration::from_millis(500));
    // T3: resume GC; it should handle NotFound and continue processing.
    fail::remove("before_gc_remove_importer_file");
    thread::sleep(Duration::from_millis(500));

    delete_thread
        .join()
        .expect("delete thread should not panic");
    fail::remove("gc_importer_files_failed");
    assert!(!gc_failed.load(Ordering::SeqCst), "GC should not fail");
}
