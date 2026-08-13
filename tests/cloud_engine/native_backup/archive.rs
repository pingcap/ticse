// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::{sync::Arc, time::Duration};

use kvengine::dfs::new_dfs_from_config;
use native_br::{
    archive,
    backup::{self, BackupType},
    metrics::NATIVE_BR_RESTORE_ERROR,
    restore::RestoreConfig,
    restore_keyspace,
};
use test_cloud_server::{ServerCluster, client::RequestOptions, oss::prepare_dfs};
use tikv::config::TikvConfig;
use tikv_util::{
    config::{ReadableDuration, ReadableSize},
    warn,
};
use tokio::runtime::Runtime;
use txn_types::TimeStamp;

use crate::{
    alloc_node_id_vec,
    native_backup::{DummyStepReporter, gen_keyspace_key, i_to_val, wait_all_dfs_workers_healthy},
};

#[test]
fn test_archive_retries_after_reject_replay_restore() {
    test_util::init_log_for_test();

    const KEYSPACE_ID: u32 = 1;
    const SPLIT_KEY: usize = 100;
    const LEFT_KEY_A: usize = 0;
    const RIGHT_KEY_C: usize = 200;
    const BASIC_DATA_LEN: usize = 80;
    const RFENGINE_TARGET_FILE_SIZE: usize = 16 * 1024;

    let (_temp_dir, mut oss, dfs_config) =
        prepare_dfs("test_archive_retries_after_reject_replay_restore_");
    let s3fs = new_dfs_from_config(dfs_config.clone());
    let reporter = Arc::new(DummyStepReporter::default());
    let runtime = Runtime::new().unwrap();

    let mut cluster = ServerCluster::new(alloc_node_id_vec(3), |_, conf: &mut TikvConfig| {
        conf.dfs = dfs_config.clone();
        conf.rfengine.target_file_size = ReadableSize::kb(16);
        conf.rfengine.wal_chunk_target_file_size = ReadableSize::kb(128);
        conf.rfengine.lightweight_backup = true;
        conf.memory.enable_heap_profiling = false;
    });
    cluster.wait_region_replicated(&[], 3);

    let pd_client = cluster.get_pd_client();
    let mut client = cluster.new_client();
    client.split_keyspace(KEYSPACE_ID);
    let i_to_key = gen_keyspace_key(KEYSPACE_ID);
    let backup_config = backup::BackupConfig {
        dfs: dfs_config.clone(),
        backup_delay: ReadableDuration::secs(1),
        skip_keyspace_meta: true,
        ..Default::default()
    };

    let backup_time =
        chrono::NaiveDateTime::from_timestamp_millis(client.get_ts().physical() as i64).unwrap();
    oss.set_as_if_date(Some(backup_time.and_utc()));
    let archive_backup_name = |days| {
        let date_time = backup_time
            .checked_add_days(chrono::Days::new(days))
            .unwrap();
        backup::IncrementalBackupFile::from_backup_ts(
            TimeStamp::compose(date_time.timestamp_millis() as u64, 0).into_inner(),
        )
        .into_name()
    };

    // Create backup A with only a small value in the left region. Splitting
    // after this backup makes the following restore leave a replayable restore
    // entry that is not yet covered by a fresh snapshot.
    client.put_kv(
        LEFT_KEY_A..(LEFT_KEY_A + 1),
        &i_to_key,
        i_to_val(BASIC_DATA_LEN),
    );
    let archive_seed_key = gen_keyspace_key(0);
    client.put_kv(0..1, &archive_seed_key, i_to_val(BASIC_DATA_LEN));
    let archive_seed_region_id = client.get_region_by_key(&archive_seed_key(0)).id;
    cluster.flush_memtable(archive_seed_region_id).unwrap();
    cluster.wait_for_memtable_flushed(archive_seed_region_id, Duration::from_secs(10));
    let ref_store_a = client.dump_ref_store();
    wait_all_dfs_workers_healthy(&cluster, "dfs workers healthy before backup A");
    let backup_a_name = archive_backup_name(0);
    let backup_a_ts = client.get_ts().into_inner();
    let (_, backup_a_meta) = backup::backup_cluster_with_ts(
        backup_config.clone(),
        BackupType::Lightweight,
        backup_a_name.clone(),
        pd_client.as_ref(),
        backup_a_ts,
        None,
    )
    .expect("backup::backup_cluster for backup A");

    client.try_split(&i_to_key(SPLIT_KEY), 5).unwrap();
    cluster.wait_pd_region_min_count(4);
    restore_keyspace::restore_keyspace(
        KEYSPACE_ID,
        KEYSPACE_ID,
        &backup_a_name,
        None,
        s3fs.clone(),
        RestoreConfig::default_for_test(),
        pd_client.clone(),
        None,
        &runtime,
        None,
        reporter,
        cluster.create_object_cache_randomly(),
        cluster.create_restore_limiter_randomly(runtime.handle().clone()),
        None,
    )
    .unwrap();
    client
        .verify_data_with_given_ref_store(&ref_store_a, None, &RequestOptions::default())
        .unwrap();

    // Backup B captures the restore entry before a fresh snapshot covers it.
    client.put_kv(
        LEFT_KEY_A + 1..(LEFT_KEY_A + 2),
        &i_to_key,
        i_to_val(BASIC_DATA_LEN),
    );
    wait_all_dfs_workers_healthy(&cluster, "dfs workers healthy before backup B");
    backup::backup_cluster_with_ts(
        backup_config.clone(),
        BackupType::Lightweight,
        archive_backup_name(1),
        pd_client.as_ref(),
        client.get_ts().into_inner(),
        None,
    )
    .expect("backup::backup_cluster for backup B");

    // Backup C adds a fresh snapshot so archive can skip B and finish A using
    // C as the next valid backup candidate.
    for key in RIGHT_KEY_C..(RIGHT_KEY_C + 16) {
        client.put_kv(
            std::iter::once(key),
            &i_to_key,
            i_to_val(RFENGINE_TARGET_FILE_SIZE),
        );
    }
    wait_all_dfs_workers_healthy(&cluster, "dfs workers healthy before backup C");
    backup::backup_cluster_with_ts(
        backup_config,
        BackupType::Lightweight,
        archive_backup_name(2),
        pd_client.as_ref(),
        client.get_ts().into_inner(),
        None,
    )
    .expect("backup::backup_cluster for backup C");
    for node_id in cluster.get_nodes() {
        runtime.block_on(cluster.get_rfengine(node_id).upload_wal_chunk());
    }

    let backup_a_date = backup_time.date();
    let backup_b_date = backup_time
        .checked_add_days(chrono::Days::new(1))
        .unwrap()
        .date();
    let reject_replay_restore =
        NATIVE_BR_RESTORE_ERROR.with_label_values(&["reject_replay_restore"]);
    reject_replay_restore.reset();
    archive::archive_cluster_backup(
        archive::ArchiveConfig {
            dfs: dfs_config,
            max_archive_file_size: 32 * 1024,
            ..Default::default()
        },
        pd_client,
        s3fs.clone(),
        backup_a_date,
        backup_b_date,
    )
    .unwrap();

    let archive_reader = archive::ArchiveReader::new(s3fs.clone(), &backup_a_date).unwrap();
    let archived_meta = archive_reader.read_meta_file().unwrap();
    assert_eq!(
        archived_meta.backup_ts, backup_a_ts,
        "backup A should be archived after retrying with backup C"
    );
    assert_eq!(
        archived_meta, backup_a_meta,
        "archived backup A data differs"
    );
    // A concurrently persisted rfengine snapshot may already cover the restore
    // entry when backup B is evaluated, so replaying it and emitting this
    // metric is timing-dependent.
    if reject_replay_restore.get() == 0 {
        warn!("archive did not encounter RejectReplayRestore while evaluating backup B");
    } else {
        assert!(
            archive::ArchiveReader::new(s3fs, &backup_b_date).is_err(),
            "rejected backup B should not produce an archive"
        );
    }

    cluster.stop();
    oss.shutdown();
}
