// Copyright 2025 PingCAP, Inc.

use std::{
    convert::TryInto,
    fs,
    path::Path,
    sync::{Arc, mpsc},
    time::Duration,
};

use kvengine::dfs::{Dfs, new_dfs_from_config};
use kvproto::{metapb::Region, raft_serverpb::RegionLocalState};
use protobuf::Message;
use raft_proto::eraftpb::{Entry, EntryType};
use rand::RngCore;
use rfengine::{MAX_EPOCH_BACKWARD, WriteBatch, region_state_key};
use test_cloud_server::{must_wait, oss::prepare_dfs};
use tikv_util::config::{ReadableDuration, ReadableSize};

#[test]
fn test_rfengine_dfs_worker() {
    let (temp_dir, mut oss, mut dfs_conf) = prepare_dfs("rfengine_dfs_worker");
    // By modifying the dispatch_timeout and write_timeout_per_mb, we can make
    // dfs_worker fail.
    dfs_conf.conn_options.dispatch_timeout = ReadableDuration::millis(100);
    dfs_conf.conn_options.write_timeout_per_mb = ReadableDuration::millis(100);

    dfs_conf.conn_options.max_retry_count = 1;

    let mut rf_cfg = rfengine::RfEngineConfig::default();
    rf_cfg.wal_chunk_target_file_size = ReadableSize::kb(128);
    rf_cfg.target_file_size = ReadableSize::kb(512);
    rf_cfg.lightweight_backup = true;
    rf_cfg.wal_sync_dir = format!("{}/wal", temp_dir.path().to_str().unwrap());
    fs::create_dir_all(&rf_cfg.wal_sync_dir).unwrap();
    let dir = temp_dir.path().join("raftdb");
    let dfs = new_dfs_from_config(dfs_conf);
    let mut raft = open_engine(dir.as_path(), &rf_cfg, dfs.clone());
    init_raft_data(&raft);

    // The dfs worker starts healthy after init.
    wait_health(&raft, true, "wait init");

    // Make DFS fail all so the worker becomes unhealthy.
    oss.set_fail_all(true);
    let mut entry_index = 1;
    let entry_size = 64 * 1024;
    write_wal_to_epoch(&raft, &mut entry_index, entry_size, 6);
    wait_health(&raft, false, "wait unhealthy");
    raft.stop_worker(false);

    // Restart the engine while the worker is unhealthy; it should remain unhealthy.
    raft = open_engine(dir.as_path(), &rf_cfg, dfs.clone());
    std::thread::sleep(Duration::from_secs(1));
    assert!(!raft.is_dfs_worker_healthy());

    // Restore OSS so WAL uploads can succeed again, but the worker should
    // recover healthy after a snapshot is persisted.
    oss.set_fail_all(false);
    oss.set_put_delay("snapshots", Duration::from_secs(1));
    write_wal_to_epoch(&raft, &mut entry_index, entry_size, 9);
    assert!(
        !raft.is_dfs_worker_healthy(),
        "dfs worker should remain unhealthy until snapshot upload finishes"
    );
    oss.set_put_delay("snapshots", Duration::from_millis(0));
    write_wal_to_epoch(&raft, &mut entry_index, entry_size, 10);
    wait_health(&raft, true, "wait recover after snapshot");
    raft.stop_worker(false);

    // Restart the engine while healthy; it should remain healthy after restart.
    raft = open_engine(dir.as_path(), &rf_cfg, dfs);
    wait_health(&raft, true, "stay healthy after restart");
    oss.set_fail_all(true);
    write_wal_to_epoch(&raft, &mut entry_index, entry_size, 11);
    wait_health(&raft, false, "became unhealthy after oss fail");
    oss.set_fail_all(false);
    write_wal_to_epoch(&raft, &mut entry_index, entry_size, 17);
    wait_health(&raft, true, "recover healthy after snapshot");

    write_wal_to_epoch(&raft, &mut entry_index, entry_size, 56);
    std::thread::sleep(Duration::from_secs(1));
    assert!(raft.is_dfs_worker_healthy()); // snap 48 should be succeed.
    // tolerate snapshot fail, still healthy
    oss.set_put_delay("snapshots", Duration::from_secs(1));

    // snap 144 fails, but still not lag too much.
    write_wal_to_epoch(
        &raft,
        &mut entry_index,
        entry_size,
        48 + MAX_EPOCH_BACKWARD - 1,
    );
    std::thread::sleep(Duration::from_secs(1));
    assert!(raft.is_dfs_worker_healthy());

    // if snapshot lag too much, it became unhealthy.
    write_wal_to_epoch(
        &raft,
        &mut entry_index,
        entry_size,
        48 + MAX_EPOCH_BACKWARD + 1,
    );
    // snap 152 fail, lag too much
    wait_health(&raft, false, "wait snap lag too much");

    oss.set_put_delay("snapshots", Duration::from_secs(0));
    write_wal_to_epoch(
        &raft,
        &mut entry_index,
        entry_size,
        48 + MAX_EPOCH_BACKWARD + 10,
    );
    wait_health(&raft, true, "recover by snapshot");

    raft.stop_worker(false);
    oss.shutdown();
}

#[test]
fn test_rfengine_runtime_lightweight_backup_toggle() {
    let (temp_dir, mut oss, dfs_conf) = prepare_dfs("rfengine_toggle_lightweight_backup");

    let mut rf_cfg = rfengine::RfEngineConfig::default();
    rf_cfg.wal_chunk_target_file_size = ReadableSize::kb(128);
    rf_cfg.target_file_size = ReadableSize::kb(512);
    rf_cfg.lightweight_backup = false;
    rf_cfg.rlog_cache_size_threshold = ReadableSize(0);
    rf_cfg.wal_sync_dir = format!("{}/wal", temp_dir.path().to_str().unwrap());
    fs::create_dir_all(&rf_cfg.wal_sync_dir).unwrap();

    let dir = temp_dir.path().join("raftdb");
    let dfs = new_dfs_from_config(dfs_conf);
    let raft = open_engine(dir.as_path(), &rf_cfg, dfs.clone());
    init_raft_data(&raft);
    assert!(!raft.is_lightweight_backup_enabled());
    assert!(!raft.is_dfs_worker_healthy());

    futures::executor::block_on(raft.set_lightweight_backup_enabled(true));
    assert!(raft.is_lightweight_backup_enabled());
    wait_health(&raft, true, "wait no-write enable healthy");
    futures::executor::block_on(raft.set_lightweight_backup_enabled(false));
    assert!(!raft.is_lightweight_backup_enabled());
    wait_health(&raft, false, "wait no-write disable unhealthy");

    let mut entry_index = 1;
    let entry_size = 64 * 1024;
    let objects_before_enable = list_rfengine_objects(dfs.as_ref());
    write_wal_to_epoch(&raft, &mut entry_index, entry_size, 7);
    futures::executor::block_on(raft.upload_wal_chunk());
    std::thread::sleep(Duration::from_millis(500));
    assert_eq!(objects_before_enable, list_rfengine_objects(dfs.as_ref()));

    futures::executor::block_on(raft.set_lightweight_backup_enabled(true));
    assert!(raft.is_lightweight_backup_enabled());
    wait_health(&raft, true, "wait lightweight backup re-enabled");

    write_wal_to_epoch(&raft, &mut entry_index, entry_size, 12);
    let backup = request_lightweight_backup(&raft).unwrap();

    futures::executor::block_on(raft.set_lightweight_backup_enabled(false));
    assert!(!raft.is_lightweight_backup_enabled());
    must_wait(
        || has_complete_lightweight_backup(dfs.as_ref(), &backup),
        15,
        || "wait disable to flush backup data".to_string(),
    );
    let epoch_before_reenable = raft.get_epoch_offset().0;

    futures::executor::block_on(raft.set_lightweight_backup_enabled(true));
    assert_eq!(epoch_before_reenable, raft.get_epoch_offset().0);
    assert!(raft.is_lightweight_backup_enabled());
    wait_health(&raft, true, "wait same-epoch re-enabled");
    let backup_after_reenable = request_lightweight_backup(&raft).unwrap();
    futures::executor::block_on(raft.upload_wal_chunk());
    must_wait(
        || has_complete_lightweight_backup(dfs.as_ref(), &backup_after_reenable),
        15,
        || "wait same-epoch re-enable backup data uploaded".to_string(),
    );

    futures::executor::block_on(raft.set_lightweight_backup_enabled(false));
    assert!(!raft.is_lightweight_backup_enabled());
    let objects_after_disable = list_rfengine_objects(dfs.as_ref());
    let epoch_before_disabled_writes = raft.get_epoch_offset().0;

    write_wal_to_epoch(&raft, &mut entry_index, entry_size, 15);
    futures::executor::block_on(raft.upload_wal_chunk());
    std::thread::sleep(Duration::from_millis(500));
    assert_eq!(objects_after_disable, list_rfengine_objects(dfs.as_ref()));
    assert!(raft.get_epoch_offset().0 > epoch_before_disabled_writes);

    futures::executor::block_on(raft.set_lightweight_backup_enabled(true));
    assert!(raft.is_lightweight_backup_enabled());
    wait_health(&raft, true, "wait next-epoch re-enabled");
    let backup_after_next_epoch_reenable = request_lightweight_backup(&raft).unwrap();
    must_wait(
        || has_complete_lightweight_backup(dfs.as_ref(), &backup_after_next_epoch_reenable),
        15,
        || "wait next-epoch re-enable backup data uploaded".to_string(),
    );

    raft.stop_worker(false);
    oss.shutdown();
}

fn init_raft_data(raft: &rfengine::RfEngine) {
    let mut wb = WriteBatch::new();
    let key = region_state_key(1);
    let mut region_local_state = RegionLocalState::new();
    let mut region = Region::new();
    region.set_id(1);
    region_local_state.set_region(region);
    let val = region_local_state.write_to_bytes().unwrap();
    wb.set_state_bytes(1, 1, 0, key, val.into());
    raft.write(wb).unwrap();
}

fn write_wal_to_epoch(
    engine: &rfengine::RfEngine,
    entry_index: &mut u64,
    payload: usize,
    target_epoch: u32,
) {
    let mut current_epoch = engine.get_epoch_offset().0;
    while current_epoch < target_epoch {
        append_logs(engine, entry_index, payload, 1);
        let new_epoch = engine.get_epoch_offset().0;
        if new_epoch != current_epoch {
            // avoid dfs worker fall behind and WAL be overwritten.
            std::thread::sleep(Duration::from_millis(50));
            current_epoch = new_epoch;
        }
    }
}

fn open_engine(
    dir: &Path,
    cfg: &rfengine::RfEngineConfig,
    dfs: Arc<dyn Dfs>,
) -> rfengine::RfEngine {
    let raft = rfengine::RfEngine::open(dir, cfg, None, Some(dfs)).unwrap();
    raft.set_engine_id(100);
    raft
}

fn wait_health(raft: &rfengine::RfEngine, healthy: bool, label: &str) {
    must_wait(
        || raft.is_dfs_worker_healthy() == healthy,
        15,
        || label.to_string(),
    );
}

fn request_lightweight_backup(
    raft: &rfengine::RfEngine,
) -> rfengine::Result<rfenginepb::StoreBackupMeta> {
    let (tx, rx) = mpsc::channel();
    let task = rfengine::BackupTask::new(
        Box::new(move |res| {
            tx.send(res).unwrap();
        }),
        rfengine::BackupConfig {
            lightweight: true,
            ..Default::default()
        },
    );
    raft.backup(task);
    rx.recv_timeout(Duration::from_secs(10))
        .unwrap_or_else(|err| panic!("wait lightweight backup result failed: {:?}", err))
}

fn list_rfengine_objects(dfs: &dyn Dfs) -> Vec<String> {
    let (objects, has_more) = dfs.list_objects("", Some("store_backup/"), None).unwrap();
    assert_eq!(has_more, None);
    let mut keys = objects
        .into_iter()
        .map(|object| object.key)
        .collect::<Vec<_>>();
    keys.sort();
    keys
}

fn has_complete_lightweight_backup(dfs: &dyn Dfs, backup: &rfenginepb::StoreBackupMeta) -> bool {
    let Some(snapshot_epoch) = latest_complete_snapshot_epoch(dfs, backup.store_id, backup.epoch)
    else {
        return false;
    };
    wal_chunks_cover(dfs, backup, snapshot_epoch)
}

fn latest_complete_snapshot_epoch(dfs: &dyn Dfs, store_id: u64, backup_epoch: u32) -> Option<u32> {
    let keys = list_rfengine_objects(dfs);
    keys.iter()
        .filter_map(|key| rfengine::parse_delayed_to_epoch_from_snapshot_key(Some(key)))
        .filter(|epoch| *epoch <= backup_epoch)
        .filter(|epoch| {
            let meta_key = rfengine::snapshot_store_meta_key(store_id, *epoch);
            keys.iter().any(|key| key.ends_with(&meta_key))
        })
        .max()
}

fn wal_chunks_cover(
    dfs: &dyn Dfs,
    backup: &rfenginepb::StoreBackupMeta,
    snapshot_epoch: u32,
) -> bool {
    if snapshot_epoch >= backup.epoch {
        return true;
    }
    (snapshot_epoch + 1..=backup.epoch).all(|epoch| wal_epoch_complete(dfs, backup, epoch))
}

fn wal_epoch_complete(dfs: &dyn Dfs, backup: &rfenginepb::StoreBackupMeta, epoch: u32) -> bool {
    let prefix = rfengine::wal_chunk_file_prefix(backup.store_id, epoch);
    let (objects, has_more) = dfs.list_objects("", Some(&prefix), None).unwrap();
    assert_eq!(has_more, None);
    let mut chunks = objects
        .into_iter()
        .filter_map(|object| object.key.try_into().ok())
        .collect::<Vec<rfengine::WalChunkMeta>>();
    chunks.sort_by_key(|chunk| (chunk.start_off, chunk.end_off));
    let (_, last_end_off, has_last) = rfengine::get_integral_wal_chunks(&chunks, epoch);
    if epoch < backup.epoch {
        has_last
    } else {
        last_end_off >= backup.offset
    }
}

// Helper to append some raft logs to advance WAL progress.
fn append_logs(engine: &rfengine::RfEngine, entry_index: &mut u64, payload: usize, count: usize) {
    let mut rng = rand::thread_rng();
    for _ in 0..count {
        let mut entry = Entry::new();
        entry.set_index(*entry_index);
        entry.set_term(1);
        entry.set_entry_type(EntryType::EntryNormal);
        let mut data_buf = vec![0u8; payload];
        rng.fill_bytes(&mut data_buf);
        entry.set_data(data_buf.into());
        let mut wb = WriteBatch::new();
        wb.append_raft_log(1, 1, 0, &entry);
        engine.write(wb).unwrap();
        *entry_index += 1;
    }
}
