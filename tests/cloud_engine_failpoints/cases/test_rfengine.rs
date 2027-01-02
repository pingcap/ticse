// Copyright 2025 PingCAP, Inc.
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
    fs, io,
    path::Path,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
        mpsc,
    },
    thread,
    time::Duration,
};

use api_version::ApiV2;
use kvproto::{kvrpcpb::Op, raft_serverpb::RegionLocalState};
use protobuf::Message;
use raft::eraftpb::Entry;
use rfengine::{
    RFENGINE_DFS_WORKER_HEALTHY_GAUGE, RfEngine, RfEngineConfig, WriteBatch, region_state_key,
};
use test_cloud_server::{
    ServerCluster, alloc_node_id_vec,
    client::{MutateOptions, PrewriteExt, TxnMutations},
    must_wait,
    oss::prepare_dfs,
    util::Mutation,
};
use tikv::config::TikvConfig;
use tikv_util::{config::ReadableSize, info};

use crate::cases::{FailpointGuard, i_to_key, i_to_keyspace_key, random_value_1kb};

fn new_lock_mutation(key: Vec<u8>) -> Mutation {
    Mutation {
        key: key.into(),
        value: vec![].into(),
        op: Op::Lock,
        ..Default::default()
    }
}

fn new_shared_lock_mutation(key: Vec<u8>) -> Mutation {
    Mutation {
        key: key.into(),
        value: vec![].into(),
        op: Op::SharedLock,
        ..Default::default()
    }
}

#[test]
fn test_rfengine_recover_from_unhealthy() {
    const KEYSPACE_ID: u32 = 1;
    let s3fs_put_wal_chunks_error_fp = "s3fs_put_wal_chunks_error";

    let (_temp_dir, mut oss, dfs_config) = prepare_dfs("t");

    // Create a cluster with a single store. As we use the metric
    // RFENGINE_DFS_WORKER_HEALTHY_GAUGE to detect the unhealthy, which is shared by
    // all stores.
    let mut cluster = ServerCluster::new(alloc_node_id_vec(1), |_, conf: &mut TikvConfig| {
        conf.dfs = dfs_config.clone();
        conf.rfengine.target_file_size = ReadableSize::kb(512);
        conf.rfengine.wal_chunk_target_file_size = ReadableSize::kb(32);
        conf.rfengine.wal_sync_dir = "${data-dir}/raft-wal".to_string();
        conf.rfengine.lightweight_backup = true;
    });
    cluster.wait_region_replicated(&[], 1);
    let mut client = cluster.new_client();
    client.split_keyspace(KEYSPACE_ID);

    let gen_key = i_to_keyspace_key(KEYSPACE_ID);
    client.put_kv(0..1000, &gen_key, random_value_1kb);
    client.verify_data_with_ref_store();

    // Workload to continuously generate WAL.
    let (tx, rx) = std::sync::mpsc::sync_channel(0);
    let workload_handle = {
        let mut client = cluster.new_client();
        std::thread::spawn(move || {
            while let Err(std::sync::mpsc::TryRecvError::Empty) = rx.try_recv() {
                let _ = client.try_put_kv(
                    10000..10050,
                    &gen_key,
                    random_value_1kb,
                    MutateOptions::default(),
                );
                let _ = client.try_del_kv(10000..10050, &gen_key, MutateOptions::default());
            }
        })
    };

    fail::cfg(s3fs_put_wal_chunks_error_fp, "return").unwrap();
    must_wait(
        || RFENGINE_DFS_WORKER_HEALTHY_GAUGE.get() == 0,
        30,
        || "wait for dfs worker unhealthy timeout".to_string(),
    );
    info!("DFS worker is unhealthy");

    fail::remove(s3fs_put_wal_chunks_error_fp);
    must_wait(
        || RFENGINE_DFS_WORKER_HEALTHY_GAUGE.get() == 1,
        30,
        || "wait for dfs worker healthy timeout".to_string(),
    );
    info!("DFS worker is healthy");

    tx.send(()).unwrap();
    workload_handle.join().unwrap();

    client.verify_data_with_ref_store();
    cluster.stop();
    oss.shutdown();
}

// A failed directory fsync must leave compaction unpublished. Recover an image
// without the new rlogs to model losing their unsynced directory entries.
#[test]
fn test_rlog_loss_from_ignored_sync_dir_error() {
    let source = tempfile::tempdir().unwrap();
    let image = tempfile::tempdir().unwrap();
    let mut cfg = RfEngineConfig::default();
    cfg.target_file_size = ReadableSize::kb(16);
    let engine = RfEngine::open(source.path(), &cfg, None, None).unwrap();

    let (writes_done_tx, writes_done_rx) = mpsc::channel();
    let writes_done_rx = std::sync::Mutex::new(writes_done_rx);
    let (captured_tx, captured_rx) = mpsc::channel();
    let attempts = Arc::new(AtomicUsize::new(0));
    let attempts_clone = attempts.clone();
    let source_path = source.path().to_path_buf();
    let image_path = image.path().to_path_buf();
    let guard =
        FailpointGuard::new().cfg_callback("rfengine::compact_before_sync_dir", move || {
            match attempts_clone.fetch_add(1, Ordering::SeqCst) {
                0 => {
                    // Only this isolated engine can consume the injected failure.
                    // Wait for foreground writes so the recovery image is stable.
                    writes_done_rx
                        .lock()
                        .unwrap()
                        .recv_timeout(Duration::from_secs(20))
                        .unwrap();
                    fail::cfg("file_system::sync_dir_error", "1*return").unwrap();
                }
                1 => {
                    let result = (|| -> io::Result<()> {
                        for entry in fs::read_dir(&source_path)? {
                            let entry = entry?;
                            let name = entry.file_name();
                            if name != "LOCK"
                                && entry.path().extension().is_none_or(|ext| ext != "rlog")
                            {
                                fs::copy(entry.path(), image_path.join(name))?;
                            }
                        }
                        Ok(())
                    })();
                    captured_tx.send(result).unwrap();
                }
                _ => {}
            }
        });

    // The third batch rotates the WAL, scheduling compaction of the first two.
    let start_epoch = engine.get_epoch_offset().0;
    for index in 1..=3 {
        let mut batch = WriteBatch::new();
        let mut entry = Entry::new();
        entry.set_index(index);
        entry.set_term(1);
        entry.set_data(vec![index as u8].into());
        batch.append_raft_log(11, 21, 0, &entry);
        engine.write(batch).unwrap();
    }
    assert_eq!(engine.get_epoch_offset().0, start_epoch + 1);
    writes_done_tx.send(()).unwrap();
    captured_rx
        .recv_timeout(Duration::from_secs(20))
        .unwrap()
        .unwrap();
    // The retry proves the sync error was propagated, and the manifest must
    // still be empty when the retry reaches the publication boundary.
    assert_eq!(
        fs::metadata(image.path().join("MANIFEST")).unwrap().len(),
        0
    );
    engine.stop_worker(false);
    fail::remove("file_system::sync_dir_error");
    drop(guard);
    drop(engine);

    cfg.disable_compaction = true;
    let reopened = RfEngine::open(image.path(), &cfg, None, None).unwrap();
    let mut entries = Vec::new();
    assert_eq!(
        reopened
            .fetch_raft_entries_to(11, 1, 4, None, &mut entries, None)
            .unwrap(),
        3
    );
    for (entry, index) in entries.iter().zip(1..=3) {
        assert_eq!(entry.get_index(), index);
        assert_eq!(entry.get_data(), &[index as u8]);
    }
    reopened.stop_worker(false);
}

#[test]
fn test_cross_keyspace_reopen_across_compaction_publish() {
    let source = tempfile::tempdir().unwrap();
    let before = tempfile::tempdir().unwrap();
    let after = tempfile::tempdir().unwrap();
    let mut cfg = RfEngineConfig::default();
    // The header, two small batches, and the EOF marker occupy four 4 KiB
    // blocks. The third batch rotates before being written to the next epoch.
    cfg.target_file_size = ReadableSize::kb(16);
    cfg.compaction_batch_size = 1;
    let engine = RfEngine::open(source.path(), &cfg, None, None).unwrap();

    let (captured, images) = mpsc::channel();
    let capture = |target: &Path| {
        let source = source.path().to_path_buf();
        let target = target.to_path_buf();
        let captured = captured.clone();
        move || {
            // Rotate is queued after the successor is persisted. The foreground
            // writes are finished, and the compactor itself is copying the files.
            let result = (|| -> io::Result<()> {
                for entry in fs::read_dir(&source)? {
                    let entry = entry?;
                    if entry.file_name() != "LOCK" {
                        fs::copy(entry.path(), target.join(entry.file_name()))?;
                    }
                }
                Ok(())
            })();
            let _ = captured.send(result);
        }
    };
    let guard = FailpointGuard::new()
        .cfg_callback("rfengine::compact_before_sync_dir", capture(before.path()))
        .cfg_callback(
            "rfengine::compact_after_manifest_persist",
            capture(after.path()),
        );

    let peers = [(11, 21, 1), (12, 22, 2)];
    let states = [
        (1, b"predecessor".as_slice()),
        (2, b"envelope"),
        (3, b"successor"),
    ];
    let start_epoch = engine.get_epoch_offset().0;
    for (index, state) in states {
        let mut batch = WriteBatch::new();
        for (peer_id, region_id, keyspace_id) in peers {
            let mut entry = Entry::new();
            entry.set_index(u64::from(index));
            entry.set_term(1);
            entry.set_data(vec![keyspace_id, index].into());
            let keyspace_id = u32::from(keyspace_id);
            if index == 1 {
                // WAL replay derives the keyspace from the region state.
                let (start_key, end_key) = ApiV2::get_txn_keyspace_range(keyspace_id);
                let mut local_state = RegionLocalState::new();
                let region = local_state.mut_region();
                region.set_id(region_id);
                region.set_start_key(start_key);
                region.set_end_key(end_key);
                batch.set_state(
                    peer_id,
                    region_id,
                    keyspace_id,
                    &region_state_key(1),
                    &local_state.write_to_bytes().unwrap(),
                );
            }
            batch.append_raft_log(peer_id, region_id, keyspace_id, &entry);
            batch.set_state(peer_id, region_id, keyspace_id, state, entry.get_data());
            batch.set_state(peer_id, region_id, keyspace_id, b"latest", entry.get_data());
        }
        engine.write(batch).unwrap();
        assert_eq!(
            engine.get_epoch_offset().0,
            start_epoch + u32::from(index == 3)
        );
    }
    for _ in 0..2 {
        images
            .recv_timeout(Duration::from_secs(20))
            .unwrap()
            .unwrap();
    }
    drop(guard);
    engine.stop_worker(false);

    cfg.disable_compaction = true;
    for (image, published) in [(before, false), (after, true)] {
        let manifest = fs::metadata(image.path().join("MANIFEST")).unwrap();
        assert_eq!(manifest.len() > 0, published);
        let reopened = RfEngine::open(image.path(), &cfg, None, None).unwrap();
        for (peer_id, region_id, keyspace_id) in peers {
            let stats = reopened.get_peer_stats(peer_id);
            assert_eq!(stats.region_id, region_id);
            assert_eq!(stats.keyspace_id, u32::from(keyspace_id));
            // After publication only the successor comes from WAL. Fetching
            // the same range must stitch the compacted .rlog and WAL entries.
            assert_eq!(stats.first_idx, if published { 3 } else { 1 });
            assert_eq!(reopened.get_last_index(peer_id), Some(3));
            let mut entries = Vec::new();
            assert_eq!(
                reopened
                    .fetch_raft_entries_to(peer_id, 1, 4, None, &mut entries, None)
                    .unwrap(),
                3
            );
            for (entry, (index, state)) in entries.iter().zip(states) {
                let data = [keyspace_id, index];
                assert_eq!(entry.get_index(), u64::from(index));
                assert_eq!(entry.get_term(), 1);
                assert_eq!(entry.get_data(), data);
                assert_eq!(
                    reopened.get_state(peer_id, state).as_deref(),
                    Some(data.as_slice())
                );
            }
            assert_eq!(
                reopened.get_state(peer_id, b"latest").as_deref(),
                Some([keyspace_id, 3].as_slice())
            );
        }
    }
}

#[test]
fn test_shared_lock_logs_survive_compaction_and_restart() {
    const COMPACT_BEFORE_SYNC_DIR_FP: &str = "rfengine::compact_before_sync_dir";

    test_util::init_log_for_test();

    let compact_count = Arc::new(AtomicUsize::new(0));
    let compact_count_clone = compact_count.clone();
    fail::cfg_callback(COMPACT_BEFORE_SYNC_DIR_FP, move || {
        compact_count_clone.fetch_add(1, Ordering::SeqCst);
    })
    .unwrap();
    tikv_util::defer!({
        fail::remove(COMPACT_BEFORE_SYNC_DIR_FP);
    });

    let nodes = alloc_node_id_vec(1);
    let node_id = nodes[0];
    let mut cluster = ServerCluster::new(nodes, |_, conf: &mut TikvConfig| {
        conf.pessimistic_txn.pipelined = false;
        conf.raft_store.raft_log_gc_count_limit = Some(1_000_000);
        conf.raft_store.raft_log_gc_threshold = 100_000;
        conf.raft_store.raft_log_reserve_max_ticks = 1_000_000;
        conf.rfengine.target_file_size = ReadableSize::kb(2);
        conf.rfengine.rlog_soft_memory_limit = ReadableSize::kb(8);
    });
    cluster.wait_region_replicated(&[], 1);

    let mut client = cluster.new_client();
    let keyspace_id = ApiV2::get_u32_keyspace_id_by_key(&i_to_key(0)).unwrap();
    client.split_keyspace(keyspace_id);

    let key = i_to_key(240);
    let pk1 = i_to_key(241);
    let pk2 = i_to_key(242);

    let start_ts_1 = client.get_ts();
    let for_update_ts_1 = client.get_ts();
    client
        .kv_pessimistic_lock(
            pk1.clone().into(),
            vec![pk1.clone().into()],
            start_ts_1,
            3000,
            for_update_ts_1,
            None,
        )
        .unwrap();
    client
        .kv_shared_pessimistic_lock(
            pk1.clone().into(),
            vec![key.clone().into()],
            start_ts_1,
            3000,
            for_update_ts_1,
            None,
        )
        .unwrap();

    let start_ts_2 = client.get_ts();
    let for_update_ts_2 = client.get_ts();
    client
        .kv_pessimistic_lock(
            pk2.clone().into(),
            vec![pk2.clone().into()],
            start_ts_2,
            3000,
            for_update_ts_2,
            None,
        )
        .unwrap();
    client
        .kv_shared_pessimistic_lock(
            pk2.clone().into(),
            vec![key.clone().into()],
            start_ts_2,
            3000,
            for_update_ts_2,
            None,
        )
        .unwrap();

    let mut txn_1 = client.begin_transaction(Some(start_ts_1));
    client
        .kv_prewrite_ext(
            pk1.clone().into(),
            Some(&vec![key.clone().into()]),
            TxnMutations::from_normal(vec![
                new_lock_mutation(pk1.clone()),
                new_shared_lock_mutation(key.clone()),
            ]),
            &mut txn_1,
            PrewriteExt {
                for_update_ts: for_update_ts_1,
                ..Default::default()
            },
        )
        .unwrap();
    let mut txn_2 = client.begin_transaction(Some(start_ts_2));
    client
        .kv_prewrite_ext(
            pk2.clone().into(),
            Some(&vec![key.clone().into()]),
            TxnMutations::from_normal(vec![
                new_lock_mutation(pk2.clone()),
                new_shared_lock_mutation(key.clone()),
            ]),
            &mut txn_2,
            PrewriteExt {
                for_update_ts: for_update_ts_2,
                ..Default::default()
            },
        )
        .unwrap();

    let commit_ts_1 = client.get_ts();
    client
        .kv_commit(
            TxnMutations::from_normal(vec![
                new_lock_mutation(pk1.clone()),
                new_shared_lock_mutation(key.clone()),
            ]),
            start_ts_1,
            commit_ts_1,
            false,
        )
        .unwrap();

    let compact_count_before_noise = compact_count.load(Ordering::SeqCst);
    let large_value = vec![b'x'; 1024];
    client.put_kv(1000..3000, i_to_key, |_| large_value.clone());
    must_wait(
        || compact_count.load(Ordering::SeqCst) > compact_count_before_noise,
        30,
        || "wait for rfengine compaction after shared-lock traffic timeout".to_string(),
    );

    cluster.restart_node(node_id, Duration::from_secs(0), false, |_, _| {});
    thread::sleep(Duration::from_secs(1));
    cluster.wait_region_replicated(&key, 1);

    let mut restarted_client = cluster.new_client();
    let start_ts_3 = restarted_client.get_ts();
    let for_update_ts_3 = restarted_client.get_ts();
    let (_results, key_errors) = restarted_client
        .kv_pessimistic_lock(
            key.clone().into(),
            vec![key.clone().into()],
            start_ts_3,
            3000,
            for_update_ts_3,
            Some(1),
        )
        .unwrap();
    assert_eq!(key_errors.len(), 1);
    assert!(
        key_errors[0].has_locked(),
        "expected persisted shared lock after compaction and restart"
    );

    let commit_ts_2 = restarted_client.get_ts();
    restarted_client
        .kv_commit(
            TxnMutations::from_normal(vec![
                new_lock_mutation(pk2.clone()),
                new_shared_lock_mutation(key.clone()),
            ]),
            start_ts_2,
            commit_ts_2,
            false,
        )
        .unwrap();

    let start_ts_4 = restarted_client.get_ts();
    let for_update_ts_4 = restarted_client.get_ts();
    let (_results, key_errors) = restarted_client
        .kv_pessimistic_lock(
            key.clone().into(),
            vec![key.clone().into()],
            start_ts_4,
            3000,
            for_update_ts_4,
            None,
        )
        .unwrap();
    assert!(key_errors.is_empty());

    let mvcc_info = restarted_client
        .kv_get_mvcc_by_key(&key)
        .expect("kv_get_mvcc_by_key failed")
        .expect("mvcc info missing");
    let writes = mvcc_info.get_writes();
    assert!(
        writes
            .iter()
            .any(|w| { w.get_start_ts() == start_ts_1.into_inner() && w.get_type() == Op::Lock }),
        "missing first shared-lock write after restart"
    );
    assert!(
        writes
            .iter()
            .any(|w| { w.get_start_ts() == start_ts_2.into_inner() && w.get_type() == Op::Lock }),
        "missing second shared-lock write after restart"
    );
    cluster.stop();
}

fn repair_config(root: &Path) -> RfEngineConfig {
    let mut cfg = RfEngineConfig::default();
    cfg.disable_compaction = true;
    cfg.target_file_size = ReadableSize::kb(64);
    cfg.wal_sync_dir = root.join("primary").display().to_string();
    cfg.wal_secondary_dir = root.join("secondary").display().to_string();
    cfg
}

#[test]
#[ignore = "subprocess entry point for interrupted WAL repair"]
fn interrupt_repair() {
    let root = std::path::PathBuf::from(std::env::var_os("RAFT_REPAIR_ROOT").unwrap());
    let boundary = if std::env::var_os("RAFT_REPAIR_WRITTEN").is_some() {
        "rfengine::before_repair_sync"
    } else {
        "rfengine::before_repair_write"
    };
    let _fp = FailpointGuard::new().cfg_callback(boundary, || std::process::exit(83));
    let _engine = RfEngine::open(&root.join("data"), &repair_config(&root), None, None).unwrap();
    panic!("repair boundary was not reached");
}

#[test]
fn test_double_wal_repair_retry_after_failure_or_exit() {
    use std::{os::unix::fs::FileExt, process::Command};

    for stale in ["primary", "secondary"] {
        for failure in ["before-write", "before-sync", "sync-error"] {
            let root = tempfile::tempdir().unwrap();
            let root = root.path();
            let cfg = repair_config(root);
            let open = || RfEngine::open(&root.join("data"), &cfg, None, None);
            let engine = open().unwrap();
            let batch = |index: u64| {
                let mut wb = WriteBatch::new();
                for (peer, ks) in [(10, 42), (20, 44)] {
                    let entry = Entry {
                        index,
                        term: 1,
                        data: vec![ks as u8, index as u8].into(),
                        ..Default::default()
                    };
                    wb.append_raft_log(peer, peer * 10, ks, &entry);
                    wb.set_state(peer, peer * 10, ks, b"seq", &index.to_le_bytes());
                }
                wb
            };
            engine.write(batch(1)).unwrap();
            let (epoch, offset) = engine.get_epoch_offset();
            engine.write(batch(2)).unwrap();
            let end = engine.get_epoch_offset();
            assert_eq!(epoch, end.0);
            engine.close_writer();
            drop(engine);
            let path = root
                .join(stale)
                .join(format!("{}.wal", epoch as usize % cfg.epoch_rotate_len));
            let file = fs::File::options().write(true).open(&path).unwrap();
            file.write_all_at(&[0; rfengine::BATCH_HEADER_SIZE], offset)
                .unwrap();
            file.sync_all().unwrap();
            drop(file);
            if failure == "sync-error" {
                let _guard = FailpointGuard::new().cfg("rfengine::before_repair_sync", "return");
                let Err(err) = open() else {
                    panic!("repair error ignored")
                };
                assert!(
                    err.to_string().contains("injected WAL repair sync failure"),
                    "{:?}",
                    err
                );
            } else {
                let mut child = Command::new(std::env::current_exe().unwrap());
                child
                    .args([
                        "--ignored",
                        "--exact",
                        "cases::test_rfengine::interrupt_repair",
                    ])
                    .env("RAFT_REPAIR_ROOT", root)
                    .env_remove("RAFT_REPAIR_WRITTEN");
                if failure == "before-sync" {
                    child.env("RAFT_REPAIR_WRITTEN", "1");
                }
                assert_eq!(child.status().unwrap().code(), Some(83));
            }
            for _ in 0..2 {
                let engine = open().unwrap();
                assert_eq!(engine.get_epoch_offset(), end);
                for (peer, ks) in [(10, 42), (20, 44)] {
                    assert_eq!(
                        engine.get_state(peer, b"seq").unwrap().as_ref(),
                        &2u64.to_le_bytes()
                    );
                    for index in [1, 2] {
                        let entry = engine.get_raft_entry(peer, index).unwrap();
                        assert_eq!(entry.data.as_ref(), &[ks, index as u8]);
                    }
                }
                engine.close_writer();
            }
        }
    }
}
