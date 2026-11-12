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

use kvengine::new_blob_filename;
use security::SecurityConfig;
use test_cloud_server::{
    ServerClusterBuilder, TikvWorkerOptions, alloc_node_id,
    client::{ClusterClientOptions, CommitAction, MutateOptions, TxnWriteMethod},
    must_wait,
    oss::prepare_dfs,
};
use test_pd_client::PdWrapper;
use tikv::config::TikvConfig;
use tikv_util::config::{ReadableDuration, ReadableSize};
use uuid::Uuid;

use crate::cases::{i_to_key, i_to_keyspace_key, i_to_val};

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

fn pause_at_failpoint(
    name: &'static str,
) -> (std::sync::mpsc::Receiver<()>, std::sync::mpsc::Sender<()>) {
    let (ready_tx, ready_rx) = std::sync::mpsc::channel();
    let (resume_tx, resume_rx) = std::sync::mpsc::channel();
    let resume_rx = std::sync::Mutex::new(resume_rx);
    fail::cfg_callback(name, move || {
        ready_tx.send(()).unwrap();
        resume_rx.lock().unwrap().recv().unwrap();
    })
    .unwrap();
    (ready_rx, resume_tx)
}

// Pause the real writer after writing its temp file, run a complete GC pass
// with zero grace time, then allow publication. Channels fix the interleaving.
fn check_active_writer(
    failpoint: &'static str,
    dirs: &[PathBuf],
    write: impl FnOnce() + Send + 'static,
    mut gc: impl FnMut(),
) {
    let (ready_rx, resume_tx) = pause_at_failpoint(failpoint);
    let writer = thread::spawn(write);
    ready_rx.recv_timeout(Duration::from_secs(30)).unwrap();
    let temporary_files = list_files_with_ext_in_dirs(dirs, "tmp");
    assert!(!temporary_files.is_empty());
    gc();
    assert!(temporary_files.iter().all(|p| p.exists()));
    resume_tx.send(()).unwrap();
    writer.join().unwrap();
    fail::remove(failpoint);
    assert!(temporary_files.iter().all(|p| !p.exists()));
}

#[test]
fn test_gc_preserves_active_sst_and_txn_writers() {
    use bytes::Bytes;
    use kvengine::dfs::FileType;
    use rfstore::store::worker::{GcRunner, GcTask};
    use tikv_util::worker::Runnable;

    let node = alloc_node_id();
    let mut cluster = test_cloud_server::ServerCluster::new(vec![node], |_, cfg| {
        cfg.raft_store.local_file_gc_tick_interval = ReadableDuration::hours(1);
        cfg.raft_store.local_file_gc_timeout = ReadableDuration::hours(1);
    });
    let kv = cluster.get_kvengine(node);
    let mut gc = GcRunner::new(kv.clone(), None, Duration::ZERO);
    let id = u64::MAX;
    let writer = kv.clone();
    check_active_writer(
        "before_rename_tmp_to_sst",
        &kv.opts.local_dirs,
        move || {
            writer
                .write_local_file_if_not_exists(id, Bytes::from_static(b"data"), FileType::Sst)
                .unwrap();
        },
        || gc.run(GcTask {}),
    );
    assert_eq!(
        &kv.read_local_file(id, FileType::Sst, 0, None, false)
            .unwrap()[..],
        b"data"
    );
    gc.run(GcTask {});
    kv.read_local_file(id, FileType::Sst, 0, None, true)
        .unwrap_err();

    let manager = kv.get_txn_chunk_manager();
    let writer = manager.clone();
    let txn_dirs = kv
        .opts
        .local_dirs
        .iter()
        .map(|d| d.join("txn"))
        .collect::<Vec<_>>();
    check_active_writer(
        "before_rename_tmp_to_txn",
        &txn_dirs,
        move || {
            writer
                .write_local_chunk(id, Bytes::from_static(b"chunk"))
                .unwrap();
        },
        || gc.run(GcTask {}),
    );
    assert_eq!(&manager.read_local_chunk(id, false).unwrap()[..], b"chunk");
    gc.run(GcTask {});
    manager.read_local_chunk(id, true).unwrap_err();
    cluster.stop();
}

#[test]
fn test_gc_preserves_active_ia_segment_writer() {
    use bytes::Bytes;
    use kvengine::{
        dfs::new_dfs_from_config,
        ia::{
            gc::{IaFileGcState, IaGcConfig, IaGcRunner},
            manager::IaManager,
            util::{IaCapacity, IaManagerOptionsBuilder, LocalFileStore, LocalStore},
        },
    };

    let (dir, mut oss, config) = prepare_dfs("test");
    let path = dir.path().join("segments");
    std::fs::create_dir_all(&path).unwrap();
    let paths = vec![path.clone()];
    let rt = tokio::runtime::Runtime::new().unwrap();
    let opts = IaManagerOptionsBuilder::default()
        .capacity(IaCapacity::MemoryAndDiskCap(
            0.into(),
            paths.clone(),
            1024.into(),
        ))
        .build()
        .unwrap();
    let manager = IaManager::new(
        opts,
        new_dfs_from_config(config),
        None,
        rt.handle().clone().into(),
    )
    .unwrap();
    let mut gc = IaGcRunner::new(
        IaGcConfig {
            segment_interval: ReadableDuration::ZERO,
            tmp_lifetime: ReadableDuration::ZERO,
            ..Default::default()
        },
        manager,
        Arc::new(vec![]),
    );
    let store = Arc::new(LocalFileStore::new(paths.clone(), 1));
    let writer = store.clone();
    check_active_writer(
        "before_rename_ia_segment",
        &paths,
        move || {
            writer
                .save(1, "1-0-7.seg", Bytes::from_static(b"segment"))
                .unwrap();
        },
        || {
            assert_eq!(gc.segment_gc(|_| IaFileGcState::NotLive).unwrap(), 0);
        },
    );
    assert_eq!(
        store.read(1, "1-0-7.seg", 0, 7).unwrap().unwrap(),
        Bytes::from_static(b"segment")
    );
    // A failed rename releases both leases, leaving its temp file reclaimable.
    let invalid_target = path.join("2-0-7.seg");
    std::fs::create_dir(&invalid_target).unwrap();
    store
        .save(2, "2-0-7.seg", Bytes::from_static(b"segment"))
        .unwrap_err();
    std::fs::remove_dir(&invalid_target).unwrap();
    assert_eq!(gc.segment_gc(|_| IaFileGcState::NotLive).unwrap(), 2);
    assert!(std::fs::read_dir(&path).unwrap().next().is_none());
    oss.shutdown();
}

#[test]
fn test_gc_preserves_prepare_without_shard_through_publication() {
    use kvengine::{
        PrepareOpts, dfs,
        table::{InnerKey, NO_COMPRESSION, blobtable::builder::BlobTableBuilder},
    };
    use rfstore::store::worker::{GcRunner, GcTask};
    use tikv_util::worker::Runnable;

    let (_dir, mut oss, dfs_config) = prepare_dfs("test");
    let node = alloc_node_id();
    let mut cluster = test_cloud_server::ServerCluster::new(vec![node], |_, cfg| {
        cfg.dfs = dfs_config.clone();
        cfg.raft_store.local_file_gc_tick_interval = ReadableDuration::hours(1);
        cfg.raft_store.local_file_gc_timeout = ReadableDuration::hours(1);
        cfg.storage.block_cache.capacity = Some(ReadableSize(0).into());
    });
    let kv = cluster.get_kvengine(node);
    let id = u64::MAX;
    let mut builder = BlobTableBuilder::new(id, NO_COMPRESSION, 0, 0, 32, None);
    let blob_ref = builder
        .add_blob(InnerKey::from_inner_buf(b"key"), 1, b"value", None)
        .unwrap();
    let data = builder.finish();
    let mut blob = kvenginepb::BlobCreate::default();
    blob.set_id(id);
    blob.set_meta_offset(builder.meta_offset() as u32);
    let mut change = kvenginepb::ChangeSet::default();
    change.set_shard_id(id);
    change.set_shard_ver(1);
    change.mut_ingest_files().mut_blob_creates().push(blob);
    let dfs_opts = dfs::Options::default()
        .with_shard(id, 1)
        .with_type(dfs::FileType::Blob);
    kv.fs
        .get_runtime()
        .block_on(kv.fs.create(id, data, dfs_opts))
        .unwrap();
    assert!(kv.get_shard(id).is_none());

    let (ready_rx, resume_tx) = pause_at_failpoint("after_publish_local_table_before_open");
    let preparing = kv.clone();
    let task = thread::spawn(move || {
        preparing
            .prepare_change_set(change, PrepareOpts::default())
            .unwrap()
    });
    ready_rx.recv_timeout(Duration::from_secs(30)).unwrap();
    let path = kvengine::table::get_local_dir(&kv.opts.local_dirs, id).join(new_blob_filename(id));
    assert!(path.exists());
    let mut gc = GcRunner::new(kv.clone(), None, Duration::ZERO);
    gc.run(GcTask {});
    assert!(
        path.exists(),
        "publication must stay protected before opening the reader"
    );
    resume_tx.send(()).unwrap();
    let prepared = task.join().unwrap();
    fail::remove("after_publish_local_table_before_open");

    // Preparation still has no Shard/pending root. The returned object owns the
    // file even if the caller abandons the ChangeSet rather than applying it.
    let reader = prepared.blob_tables.get(&id).unwrap().clone();
    drop(prepared);
    kv.remove_fd_cache(id);
    gc.run(GcTask {});
    assert_eq!(
        reader.get_by_ref(&blob_ref, &mut vec![], None).unwrap(),
        b"value"
    );
    drop(reader);
    gc.run(GcTask {});
    assert!(!path.exists());
    cluster.stop();
    oss.shutdown();
}

#[test]
fn test_gc_preserves_ia_meta_writer_after_cancellation() {
    use bytes::Bytes;
    use kvengine::{
        dfs::{self, FileType, new_dfs_from_config},
        ia::{
            gc::{IaFileGcState, IaGcConfig, IaGcRunner},
            ia_file::{IaFile, table_meta_file_local_path},
            manager::IaManager,
            util::{IaCapacity, IaManagerOptionsBuilder},
        },
    };

    let (dir, mut oss, config) = prepare_dfs("test");
    let meta_dir = dir.path().join("meta");
    std::fs::create_dir_all(&meta_dir).unwrap();
    let rt = tokio::runtime::Runtime::new().unwrap();
    let dfs = new_dfs_from_config(config);
    let opts = IaManagerOptionsBuilder::default()
        .capacity(IaCapacity::MemoryCap(1024.into()))
        .build()
        .unwrap();
    let manager = IaManager::new(opts, dfs.clone(), None, rt.handle().clone().into()).unwrap();
    rt.block_on(dfs.create(
        1,
        Bytes::from_static(b"metadata"),
        dfs::Options::default().with_type(FileType::Blob),
    ))
    .unwrap();
    let mut gc = IaGcRunner::new(
        IaGcConfig {
            meta_lifetime: ReadableDuration::ZERO,
            tmp_lifetime: ReadableDuration::ZERO,
            ..Default::default()
        },
        manager.clone(),
        Arc::new(vec![meta_dir.clone()]),
    );
    let (ready_rx, resume_tx) = pause_at_failpoint("before_rename_ia_meta");
    let path = meta_dir.clone();
    let task = rt.spawn(async move {
        IaFile::prepare_table_meta(
            1,
            FileType::Blob,
            0,
            &path,
            &dfs::Options::default(),
            &manager,
            None,
        )
        .await
    });
    ready_rx.recv_timeout(Duration::from_secs(30)).unwrap();
    // Aborting the parent future cannot cancel its already running blocking IO.
    task.abort();
    assert!(rt.block_on(task).unwrap_err().is_cancelled());
    let temporary_files = list_files_with_ext_in_dirs(std::slice::from_ref(&meta_dir), "tmp");
    assert_eq!(temporary_files.len(), 1);
    assert_eq!(gc.meta_file_gc(|_| IaFileGcState::NotLive).unwrap(), 0);
    assert!(temporary_files[0].exists());
    resume_tx.send(()).unwrap();
    let final_path = table_meta_file_local_path(1, FileType::Blob, &meta_dir);
    must_wait(
        || final_path.exists(),
        5,
        || "detached metadata writer did not finish".into(),
    );
    assert_eq!(std::fs::read(&final_path).unwrap(), b"metadata");
    fail::remove("before_rename_ia_meta");
    must_wait(
        || gc.meta_file_gc(|_| IaFileGcState::NotLive).unwrap() == 1,
        5,
        || "cancelled preparation retained its lease".into(),
    );
    assert!(!final_path.exists());

    oss.shutdown();
}
