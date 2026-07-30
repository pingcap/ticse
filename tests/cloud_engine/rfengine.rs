// Copyright 2025 PingCAP, Inc.

use std::{
    convert::TryFrom,
    fs,
    path::Path,
    sync::{Arc, mpsc},
    time::Duration,
};

use bytes::Bytes;
use kvengine::dfs::{Dfs, new_dfs_from_config};
use kvproto::{metapb::Region, raft_serverpb::RegionLocalState};
use native_br::common::{ReplayWalLogsContext, replay_wal_logs_from_backup};
use protobuf::Message;
use raft_proto::eraftpb::{Entry, EntryType};
use rand::RngCore;
use rfengine::{MAX_EPOCH_BACKWARD, WriteBatch, region_state_key};
use rfenginepb::ClusterBackupMeta;
use test_cloud_server::{must_wait, oss::prepare_dfs};
use test_pd_client::TestPdClient;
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
fn test_rfengine_backup_accepts_slowness_and_restores_disabled_state() {
    let (temp_dir, mut oss, dfs_conf) = prepare_dfs("rfengine_slow_backup");

    let mut rf_cfg = rfengine::RfEngineConfig::default();
    rf_cfg.wal_chunk_target_file_size = ReadableSize::kb(128);
    rf_cfg.target_file_size = ReadableSize::kb(512);
    rf_cfg.lightweight_backup = false;
    rf_cfg.rlog_cache_size_threshold = ReadableSize(0);
    rf_cfg.delay_compaction_epoches = 2;
    rf_cfg.epoch_rotate_len = 6;
    rf_cfg.wal_sync_dir = format!("{}/wal", temp_dir.path().to_str().unwrap());
    fs::create_dir_all(&rf_cfg.wal_sync_dir).unwrap();

    let dir = temp_dir.path().join("raftdb");
    let dfs = new_dfs_from_config(dfs_conf);
    let raft = open_engine(dir.as_path(), &rf_cfg, dfs.clone());
    init_raft_data(&raft);
    let mut entry_index = 1;
    let entry_size = 64 * 1024;
    write_wal_to_epoch(&raft, &mut entry_index, entry_size, 5);
    assert!(!raft.is_lightweight_backup_enabled());
    assert!(!raft.is_dfs_worker_healthy());
    assert!(list_rfengine_objects(dfs.as_ref()).is_empty());

    // With no remote snapshot, a slow backup must rebuild the delayed WAL,
    // establish a recovery anchor, and upload the requested WAL tail.
    oss.set_put_delay("wal_chunks", Duration::from_secs(1));
    let initial_backup = start_backup(&raft, true);
    wait_health(&raft, true, "wait for temporary DFS run");
    assert!(!raft.is_lightweight_backup_enabled());
    oss.set_put_delay("wal_chunks", Duration::ZERO);
    let initial_backup = recv_backup(initial_backup, "initial lightweight backup").unwrap();
    assert!(initial_backup.offset > 0);
    assert_remote_wal_covers(dfs.as_ref(), &initial_backup);
    assert!(!raft.is_lightweight_backup_enabled());
    assert!(!raft.is_dfs_worker_healthy());

    let objects_before_backup = list_rfengine_objects(dfs.as_ref());
    write_wal_to_epoch(&raft, &mut entry_index, entry_size, 7);
    futures::executor::block_on(raft.upload_wal_chunk());
    std::thread::sleep(Duration::from_millis(500));
    assert_eq!(objects_before_backup, list_rfengine_objects(dfs.as_ref()));

    let err = request_backup(&raft, false).unwrap_err();
    assert!(
        err.to_string().contains("accept_slowness"),
        "unexpected error: {:?}",
        err
    );

    let backup = request_backup(&raft, true).unwrap();
    assert_eq!(backup.store_id, raft.get_engine_id());
    assert_eq!(backup.epoch, raft.get_epoch_offset().0);
    assert!(!raft.is_lightweight_backup_enabled());
    assert!(!raft.is_dfs_worker_healthy());
    let objects_after_disable = list_rfengine_objects(dfs.as_ref());
    let epoch_before_disabled_writes = raft.get_epoch_offset().0;

    write_wal_to_epoch(&raft, &mut entry_index, entry_size, 10);
    futures::executor::block_on(raft.upload_wal_chunk());
    std::thread::sleep(Duration::from_millis(500));
    assert_eq!(objects_after_disable, list_rfengine_objects(dfs.as_ref()));
    assert!(raft.get_epoch_offset().0 > epoch_before_disabled_writes);

    raft.stop_worker(false);
    oss.shutdown();
}

#[test]
fn test_runtime_toggle_during_slow_backup() {
    let (temp_dir, mut oss, dfs_conf) = prepare_dfs("rfengine_runtime_toggle_slow_backup");

    let mut rf_cfg = rfengine::RfEngineConfig::default();
    rf_cfg.wal_chunk_target_file_size = ReadableSize::kb(128);
    rf_cfg.target_file_size = ReadableSize::kb(512);
    rf_cfg.lightweight_backup = false;
    rf_cfg.rlog_cache_size_threshold = ReadableSize(0);
    rf_cfg.wal_sync_dir = format!("{}/wal", temp_dir.path().to_str().unwrap());
    fs::create_dir_all(&rf_cfg.wal_sync_dir).unwrap();

    let dir = temp_dir.path().join("raftdb");
    let dfs = new_dfs_from_config(dfs_conf);
    let raft = open_engine(&dir, &rf_cfg, dfs);
    init_raft_data(&raft);
    assert_eq!(
        futures::executor::block_on(raft.get_dfs_worker_status()).unwrap(),
        rfengine::service_worker::DfsWorkerStatus {
            enabled: false,
            running: false,
            healthy: false,
        }
    );

    // Enabling during an on-demand run must keep the worker configured after
    // that slow backup completes.
    oss.set_put_delay("wal_chunks", Duration::from_secs(1));
    let backup_while_enabling = start_backup(&raft, true);
    assert!(matches!(
        backup_while_enabling.recv_timeout(Duration::from_millis(200)),
        Err(mpsc::RecvTimeoutError::Timeout)
    ));
    let on_demand_status = futures::executor::block_on(raft.get_dfs_worker_status()).unwrap();
    assert!(!on_demand_status.enabled);
    assert!(on_demand_status.running);
    futures::executor::block_on(raft.set_lightweight_backup_enabled(true)).unwrap();
    let enabled_status = futures::executor::block_on(raft.get_dfs_worker_status()).unwrap();
    assert!(enabled_status.enabled);
    assert!(enabled_status.running);
    oss.set_put_delay("wal_chunks", Duration::ZERO);
    recv_backup(backup_while_enabling, "slow backup while enabling").unwrap();
    wait_health(&raft, true, "worker remains enabled after slow backup");

    // Disabling must preserve an in-flight durability request, then stop after
    // the request completes.
    let mut entry_index = 1;
    oss.set_put_delay("wal_chunks", Duration::from_secs(1));
    let next_epoch = raft.get_epoch_offset().0 + 1;
    write_wal_to_epoch(&raft, &mut entry_index, 64 * 1024, next_epoch);
    let backup_while_disabling = start_backup(&raft, true);
    assert!(matches!(
        backup_while_disabling.recv_timeout(Duration::from_millis(200)),
        Err(mpsc::RecvTimeoutError::Timeout)
    ));
    futures::executor::block_on(raft.set_lightweight_backup_enabled(false)).unwrap();
    let disabling_status = futures::executor::block_on(raft.get_dfs_worker_status()).unwrap();
    assert!(!disabling_status.enabled);

    oss.set_put_delay("wal_chunks", Duration::ZERO);
    recv_backup(backup_while_disabling, "slow backup while disabling").unwrap();
    wait_health(&raft, false, "worker stops after disabled slow backup");
    assert_eq!(
        futures::executor::block_on(raft.get_dfs_worker_status()).unwrap(),
        rfengine::service_worker::DfsWorkerStatus {
            enabled: false,
            running: false,
            healthy: false,
        }
    );

    raft.stop_worker(false);
    oss.shutdown();
}

#[test]
fn test_slow_backup_restores_from_dfs_without_source_wal() {
    let (temp_dir, mut oss, dfs_conf) = prepare_dfs("rfengine_slow_backup_restore");

    let mut rf_cfg = rfengine::RfEngineConfig::default();
    rf_cfg.wal_chunk_target_file_size = ReadableSize::kb(128);
    rf_cfg.target_file_size = ReadableSize::kb(512);
    rf_cfg.lightweight_backup = false;
    rf_cfg.rlog_cache_size_threshold = ReadableSize(0);
    rf_cfg.wal_sync_dir = format!("{}/wal", temp_dir.path().to_str().unwrap());
    fs::create_dir_all(&rf_cfg.wal_sync_dir).unwrap();

    let source_dir = temp_dir.path().join("raftdb");
    let dfs = new_dfs_from_config(dfs_conf);
    let raft = open_engine(&source_dir, &rf_cfg, dfs.clone());
    init_raft_data(&raft);
    let mut entry_index = 1;
    append_logs(&raft, &mut entry_index, 64 * 1024, 1);

    let backup = request_backup(&raft, true).unwrap();
    let expected_region_state = raft.get_state(1, &region_state_key(1)).unwrap();
    let expected_entry = raft.get_raft_entry(1, entry_index - 1).unwrap();
    assert!(!raft.is_lightweight_backup_enabled());
    assert!(!raft.is_dfs_worker_healthy());
    raft.stop_worker(true);
    drop(raft);
    fs::remove_dir_all(&source_dir).unwrap();
    fs::remove_dir_all(&rf_cfg.wal_sync_dir).unwrap();

    let restored_dir = temp_dir.path().join("restored-raftdb");
    let snap_epoch = rfengine::lightweight_restore(
        backup.store_id,
        None,
        &restored_dir,
        0,
        Bytes::new(),
        Bytes::new(),
        rf_cfg.epoch_rotate_len,
    )
    .unwrap();
    let mut restore_cfg = rf_cfg.clone();
    restore_cfg.wal_sync_dir.clear();
    restore_cfg.disable_compaction = true;
    let restored = rfengine::RfEngine::open(&restored_dir, &restore_cfg, None, None).unwrap();
    restored.set_engine_id(backup.store_id);

    let mut cluster_backup = ClusterBackupMeta::default();
    cluster_backup.mut_stores().push(backup.clone());
    let replay_ctx = ReplayWalLogsContext {
        pd_client: Arc::new(TestPdClient::new(1, false)),
        dfs,
        store_id: backup.store_id,
        cluster_backup: &cluster_backup,
        rf_engine: &restored,
        complete_wal_chunks: true,
        full_restore: false,
        fetch_wal_timeout: Duration::from_secs(1),
        cache_dir: None,
        wal_chunks_cache: None,
        from_archive: false,
    };
    replay_wal_logs_from_backup("slow_backup_dfs_only", &replay_ctx, snap_epoch).unwrap();
    assert_eq!(
        restored.get_state(1, &region_state_key(1)).unwrap(),
        expected_region_state
    );
    assert_eq!(
        restored
            .get_raft_entry(1, expected_entry.get_index())
            .unwrap(),
        expected_entry
    );

    oss.shutdown();
}

#[test]
fn test_slow_backups_queue_while_recovery_snapshot_is_in_flight() {
    let (temp_dir, mut oss, dfs_conf) = prepare_dfs("rfengine_slow_backup_snapshot");

    let mut rf_cfg = rfengine::RfEngineConfig::default();
    rf_cfg.wal_chunk_target_file_size = ReadableSize::kb(128);
    rf_cfg.target_file_size = ReadableSize::kb(128);
    rf_cfg.lightweight_backup = false;
    rf_cfg.rlog_cache_size_threshold = ReadableSize(0);
    rf_cfg.wal_sync_dir = format!("{}/wal", temp_dir.path().to_str().unwrap());
    fs::create_dir_all(&rf_cfg.wal_sync_dir).unwrap();

    let dir = temp_dir.path().join("raftdb");
    let dfs = new_dfs_from_config(dfs_conf);
    let raft = open_engine(&dir, &rf_cfg, dfs.clone());
    init_raft_data(&raft);

    // With no remote snapshot and this epoch gap, the temporary DFS run must
    // recover through a snapshot before it can complete Backup A.
    let mut entry_index = 1;
    let entry_size = 64 * 1024;
    write_wal_to_epoch(&raft, &mut entry_index, entry_size, MAX_EPOCH_BACKWARD + 2);
    let required_a = raft.get_epoch_offset();
    oss.set_put_delay("snapshots", Duration::from_secs(1));

    let backup_a = start_backup(&raft, true);
    let backup_b = start_backup(&raft, true);
    assert!(matches!(
        backup_a.recv_timeout(Duration::from_millis(200)),
        Err(mpsc::RecvTimeoutError::Timeout)
    ));
    assert!(!raft.is_lightweight_backup_enabled());

    // B is already queued, but its boundary is captured only after A finishes.
    write_wal_to_epoch(&raft, &mut entry_index, entry_size, required_a.0 + 3);
    let required_b = raft.get_epoch_offset();
    assert!(required_b > required_a);
    assert!(matches!(
        backup_a.recv_timeout(Duration::from_millis(200)),
        Err(mpsc::RecvTimeoutError::Timeout)
    ));
    assert!(matches!(
        backup_b.recv_timeout(Duration::from_millis(200)),
        Err(mpsc::RecvTimeoutError::Timeout)
    ));

    let backup_a = recv_backup(backup_a, "Backup A").unwrap();
    let backup_b = recv_backup(backup_b, "Backup B").unwrap();
    assert_eq!((backup_a.epoch, backup_a.offset), required_a);
    assert_eq!((backup_b.epoch, backup_b.offset), required_b);
    assert!(!raft.is_lightweight_backup_enabled());
    assert!(!raft.is_dfs_worker_healthy());

    let snapshot_objects = list_rfengine_objects(dfs.as_ref())
        .into_iter()
        .filter(|key| key.contains("/snapshots/"))
        .collect::<Vec<_>>();
    assert_eq!(snapshot_objects.len(), 2, "{snapshot_objects:?}");
    let snapshot_rlog = snapshot_objects
        .iter()
        .find(|key| key.ends_with(".rlog"))
        .unwrap();
    let snapshot_epoch =
        rfengine::parse_delayed_to_epoch_from_snapshot_key(Some(snapshot_rlog)).unwrap();
    let snapshot_meta = rfengine::snapshot_store_meta_key(raft.get_engine_id(), snapshot_epoch);
    assert!(
        snapshot_objects
            .iter()
            .any(|key| key.ends_with(&snapshot_meta)),
        "{:?}",
        snapshot_objects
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

fn request_backup(
    raft: &rfengine::RfEngine,
    accept_slowness: bool,
) -> rfengine::Result<rfenginepb::StoreBackupMeta> {
    recv_backup(start_backup(raft, accept_slowness), "lightweight backup")
}

fn start_backup(
    raft: &rfengine::RfEngine,
    accept_slowness: bool,
) -> mpsc::Receiver<rfengine::Result<rfenginepb::StoreBackupMeta>> {
    let (tx, rx) = mpsc::channel();
    let task = rfengine::BackupTask::new(
        Box::new(move |res| {
            tx.send(res).unwrap();
        }),
        rfengine::BackupConfig {
            lightweight: true,
            accept_slowness,
            ..Default::default()
        },
    );
    raft.backup(task);
    rx
}

fn recv_backup(
    rx: mpsc::Receiver<rfengine::Result<rfenginepb::StoreBackupMeta>>,
    label: &str,
) -> rfengine::Result<rfenginepb::StoreBackupMeta> {
    rx.recv_timeout(Duration::from_secs(10))
        .unwrap_or_else(|err| panic!("wait {} result failed: {:?}", label, err))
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

fn assert_remote_wal_covers(dfs: &dyn Dfs, backup: &rfenginepb::StoreBackupMeta) {
    let mut chunks = list_rfengine_objects(dfs)
        .into_iter()
        .filter(|key| key.contains("/wal_chunks/"))
        .filter_map(|key| rfengine::WalChunkMeta::try_from(key).ok())
        .filter(|chunk| chunk.epoch == backup.epoch)
        .collect::<Vec<_>>();
    chunks.sort_by_key(|chunk| (chunk.start_off, chunk.end_off));
    let (_, durable_offset, _) = rfengine::get_integral_wal_chunks(&chunks, backup.epoch);
    assert!(
        durable_offset >= backup.offset,
        "backup boundary ({}, {}) exceeds durable WAL offset {}",
        backup.epoch,
        backup.offset,
        durable_offset,
    );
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
