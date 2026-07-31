// Copyright 2023 PingCAP, Inc.

use std::{
    collections::HashMap,
    sync::{
        Arc, Barrier,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use api_version::ApiV2;
use bytes::Bytes;
use cloud_encryption::KeyspaceEncryptionConfig;
use cloud_worker::broadcast_schema_update_to_all_stores;
use fail::FailScenario;
use kvengine::{
    ENCRYPTION_KEY, KvEnginePerKeyspaceConfig, WRITE_CF,
    dfs::{DFSConfig, Dfs, FileType, Options, S3Fs, new_dfs_from_config},
    table::{
        columnar::{new_int_handle_column_info, new_version_column_info},
        schema_file::{SchemaBuf, build_schema_file},
    },
};
use kvproto::{
    keyspacepb::{KeyspaceMeta as ProtoKeyspaceMeta, KeyspaceState},
    metapb,
};
use native_br::{
    archive,
    backup::{self, BackupType},
    common::now,
    metrics::{
        NATIVE_BR_RFENGINE_CACHE_HIT, NATIVE_BR_RFENGINE_CACHE_MISS,
        NATIVE_BR_RFENGINE_WAL_EPOCH_OVERWRITTEN_ERROR,
    },
    packing::{
        CopyPackedRun, MigratePackEnv, NoopReporter, PackConfig, PackContext, PackEnv,
        PackKeyspaceSelectorConfig, UnpackRun, offline_pd::OfflinePd, pack_backups_with_cfg,
    },
    pd_meta::{PdMetaProvider, PdMetaSnapshot},
    restore::RestoreConfig,
    restore_keyspace,
    rfengine_cache::RfEngineCache,
    step,
};
use pd_client::{PdClient, pd_control::KeyspaceMeta};
use protobuf::Message;
use rand::prelude::*;
use rstest::{fixture, rstest};
use schema::schema::StorageClassSpec;
use security::{SecurityConfig, SecurityManager};
use tempfile::TempDir;
use test_cloud_server::{
    ServerCluster, ServerClusterBuilder, TikvWorkerOptions,
    client::{
        ClusterClient, ClusterClientOptions, CommitAction, MutateOptions, PrewriteExt, RefStore,
        RequestOptions, TxnMutations, TxnWriteMethod,
    },
    keyspace::CreateKeyspaceOptions,
    move_region_to_voter_stores, must_wait,
    oss::{ObjectStorageService, prepare_dfs},
    try_wait,
    util::{Mutation, request_major_compaction},
};
use test_pd_client::PdWrapper;
use tikv::config::TikvConfig;
use tikv_util::{
    config::{ReadableDuration, ReadableSize},
    debug, info,
    store::new_learner_peer,
    time, warn,
};
use tokio::runtime::{Handle, Runtime};
use txn_types::{LockType, TimeStamp, WriteType};

use crate::{
    TestEncryptionMode, alloc_node_id_vec, create_keyspace_meta,
    native_backup::DummyStepReporter,
    new_security_config,
    transaction::helper::{
        get_mvcc_info, must_unlocked, must_written_with_properties, new_lock_mutation,
        new_shared_lock_mutation,
    },
    wait_for_keyspace_stats,
};

const BASIC_DATA_COUNT: usize = 10;
const RANDOM_VALUE_LEN: usize = 64;
const NODES_COUNT: usize = 5;
const KEYSPACE_COUNT: usize = 3;
const DEFAULT_LOOP_COUNT: usize = 3;
const DEFAULT_TARGET_REGIONS: usize = 4;
const BACKUP_DAYS: usize = 4;

// The numbers have no special meaning, just to make them different.
// Require to be larger than 72, see `i_to_val`.
const BASIC_DATA_LEN: usize = 80;
const LONG_DATA_LEN: usize = 8 * 1024;
const IMPORT_DATA_LEN: usize = 82;
const PRE_BACKUP_DATA_LEN: usize = 84;
const POST_BACKUP_DATA_LEN: usize = 86;
const PRE_PITR_DATA_LEN: usize = 88;
const FINAL_DATA_LEN: usize = 90;
const TEST_CMEK_ID: &str = "random";
const TEST_CMEK_VENDOR: &str = "test";

struct BatchPackPdMetaProvider {
    cluster_id: u64,
    keyspaces: Vec<(u32, KeyspaceState, HashMap<String, String>)>,
}

impl PdMetaProvider for BatchPackPdMetaProvider {
    fn snapshot(&self, _: Duration) -> native_br::Result<PdMetaSnapshot> {
        let mut kvs = HashMap::new();
        for (keyspace_id, state, config) in &self.keyspaces {
            kvs.insert(
                format!("/pd/{}/keyspaces/id/ks{}", self.cluster_id, keyspace_id).into_bytes(),
                keyspace_id.to_string().into_bytes(),
            );
            let mut meta = ProtoKeyspaceMeta::default();
            meta.set_id(*keyspace_id);
            meta.set_name(format!("ks{keyspace_id}"));
            meta.set_state(*state);
            meta.set_config(config.clone());
            kvs.insert(
                format!("/pd/{}/keyspaces/meta/{:08}", self.cluster_id, keyspace_id).into_bytes(),
                meta.write_to_bytes().unwrap(),
            );
        }
        Ok(PdMetaSnapshot { revision: 1, kvs })
    }
}

fn batch_pack_keyspace_config(
    tenant_id: &str,
    project_id: &str,
    cluster_id: Option<&str>,
) -> HashMap<String, String> {
    let mut config = HashMap::from([
        ("serverless_tenant_id".to_owned(), tenant_id.to_owned()),
        ("serverless_project_id".to_owned(), project_id.to_owned()),
    ]);
    if let Some(cluster_id) = cluster_id {
        config.insert("serverless_cluster_id".to_owned(), cluster_id.to_owned());
    }
    config
}

fn enable_test_cmek(pd_client: Arc<dyn PdClient>, keyspace_id: u32) {
    pd_client
        .set_keyspace_encryption(
            keyspace_id,
            KeyspaceEncryptionConfig {
                enabled: true,
                cmek_id: Some(TEST_CMEK_ID.to_owned()),
                vendor: Some(TEST_CMEK_VENDOR.to_owned()),
                ..Default::default()
            },
        )
        .unwrap();
}

fn assert_test_cmek(pd_client: &dyn PdClient, keyspace_id: u32) {
    let cfg = pd_client.get_keyspace_encryption(keyspace_id).unwrap();
    assert!(cfg.enabled);
    assert_eq!(cfg.cmek_id.as_deref(), Some(TEST_CMEK_ID));
    assert_eq!(cfg.vendor.as_deref(), Some(TEST_CMEK_VENDOR));
}

#[test]
fn test_restore_keyspace() {
    let loop_count = std::env::var("LOOP")
        .unwrap_or_default()
        .parse::<usize>()
        .unwrap_or(DEFAULT_LOOP_COUNT);
    let target_regions = std::env::var("TARGET_REGIONS")
        .unwrap_or_default()
        .parse::<usize>()
        .unwrap_or(DEFAULT_TARGET_REGIONS);

    test_restore_keyspace_opt(TestRestoreKeyspaceOptions {
        loop_count,
        target_regions,
        ..Default::default()
    });
}

#[rstest]
#[case(TestEncryptionMode::Disabled)]
#[case(TestEncryptionMode::Legacy)]
#[case(TestEncryptionMode::Metadata)]
fn test_restore_keyspace_with_archive(#[case] encryption_mode: TestEncryptionMode) {
    test_util::init_log_for_test();
    test_restore_archived_keyspace_opt(TestRestoreKeyspaceOptions {
        encryption_mode,
        with_missing_backup_meta_day: matches!(encryption_mode, TestEncryptionMode::Disabled),
        ..Default::default()
    });
}

#[test]
fn test_restore_archived_keyspace_with_expiration() {
    test_restore_archived_keyspace_opt(TestRestoreKeyspaceOptions {
        expire_store_backup: true,
        nodes_count: 3,
        with_failpoints: true,
        ..Default::default()
    });
}

#[test]
fn test_archive_collects_files_from_store_without_keyspace_zero() {
    test_util::init_log_for_test();

    const ARCHIVE_KEYSPACE_ID: u32 = 1;

    let (_temp_dir, mut oss, dfs_config) =
        prepare_dfs("test_archive_keyspace_without_keyspace_zero_");
    let security_config = SecurityConfig::default();
    let pd_wrapper = PdWrapper::new_test(1, &security_config, None);
    let mut cluster =
        ServerClusterBuilder::new(alloc_node_id_vec(6), |_, conf: &mut TikvConfig| {
            conf.dfs = dfs_config.clone();
            conf.rocksdb.writecf.write_buffer_size = ReadableSize::kb(1);
            conf.coprocessor.region_split_size = ReadableSize::kb(128);
            conf.coprocessor.region_bucket_size = ReadableSize::kb(64);
            conf.rfengine.target_file_size = ReadableSize::kb(512);
            conf.rfengine.lightweight_backup = true;
            conf.rfengine.wal_chunk_target_file_size = ReadableSize::kb(32);
        })
        .pd(pd_wrapper)
        .build();
    cluster.start_tikv_workers(alloc_node_id_vec(1), TikvWorkerOptions::default());
    cluster.wait_region_replicated(&[], 3);

    let runtime = Runtime::new().unwrap();
    let pd_client = cluster.get_pd_client();
    pd_client.disable_default_operator();
    create_keyspace_meta(&cluster, ARCHIVE_KEYSPACE_ID, &runtime);

    let mut client = cluster.new_client();
    client.split_keyspaces([0, ARCHIVE_KEYSPACE_ID]);
    cluster.wait_pd_region_min_count(4);
    client.clear_region_cache();

    let mut stores = cluster.get_stores();
    stores.sort_unstable();
    assert_eq!(stores.len(), 6, "unexpected stores: {:?}", stores);
    let keyspace_zero_stores = stores[..3].to_vec();
    let archive_keyspace_stores = stores[3..].to_vec();

    let move_keyspace_regions =
        |client: &mut ClusterClient, keyspace_id: u32, target_stores: &[u64]| {
            let (start, end) = ApiV2::get_keyspace_range_by_id(keyspace_id);
            let regions = client.scan_regions(&start, &end).unwrap();
            assert!(
                !regions.is_empty(),
                "keyspace {} should have at least one region",
                keyspace_id
            );
            for region in regions {
                move_region_to_voter_stores(
                    &cluster,
                    &pd_client,
                    region.id,
                    target_stores,
                    target_stores[0],
                );
                client.clear_region_cache();
            }
        };
    move_keyspace_regions(&mut client, 0, &keyspace_zero_stores);
    move_keyspace_regions(&mut client, ARCHIVE_KEYSPACE_ID, &archive_keyspace_stores);

    let archive_keyspace_key = gen_keyspace_key(ARCHIVE_KEYSPACE_ID)(0);
    let archive_keyspace_region_id = client.get_region_by_key(&archive_keyspace_key).id;

    // Put data after moving peers so the backup records a store that has data
    // for the archived keyspace but no keyspace 0 shard.
    client.put_kv(
        0..BASIC_DATA_COUNT,
        gen_keyspace_key(0),
        i_to_val(BASIC_DATA_LEN),
    );
    client.put_kv(
        0..BASIC_DATA_COUNT,
        gen_keyspace_key(ARCHIVE_KEYSPACE_ID),
        i_to_val(LONG_DATA_LEN),
    );
    cluster.flush_memtable(archive_keyspace_region_id).unwrap();
    cluster.wait_for_memtable_flushed(archive_keyspace_region_id, Duration::from_secs(10));

    let backup_config = backup::BackupConfig {
        dfs: dfs_config.clone(),
        backup_delay: ReadableDuration::secs(1),
        skip_keyspace_meta: true,
        ..Default::default()
    };
    let backup_ts = client.get_ts().into_inner();
    let (_, mut backup_meta) = backup::backup_cluster_with_ts(
        backup_config,
        BackupType::Lightweight,
        generate_backup_name(),
        cluster.get_pd_client().as_ref(),
        backup_ts,
        None,
    )
    .expect("backup::backup_cluster");

    for node_id in cluster.get_nodes() {
        runtime.block_on(cluster.get_rfengine(node_id).upload_wal_chunk());
    }

    // Model the production shape behind the archive bug: a store can have data
    // for a non-zero keyspace without a keyspace 0 entry in backup metadata.
    // The test cluster may keep zero-sized entries for empty keyspace 0
    // regions, so normalize the metadata before exercising archive discovery.
    for store_id in &archive_keyspace_stores {
        let store_meta = backup_meta
            .stores
            .iter_mut()
            .find(|store| store.store_id == *store_id)
            .unwrap_or_else(|| panic!("store {} missing from backup meta", store_id));
        assert!(
            store_meta.keyspace_size.contains_key(&ARCHIVE_KEYSPACE_ID),
            "test setup requires store {} to contain keyspace {}: {:?}",
            store_id,
            ARCHIVE_KEYSPACE_ID,
            store_meta.keyspace_size
        );
        store_meta.keyspace_size.remove(&0);
    }

    let s3fs = new_dfs_from_config(dfs_config.clone());
    let work_dir = TempDir::new().unwrap();
    let restore_config = RestoreConfig {
        security: security_config,
        lower_memory: true,
        ..Default::default()
    };
    let expected_cluster = restore_keyspace::BackupCluster::new(
        &backup_meta,
        work_dir.path().join("expected"),
        pd_client.clone(),
        s3fs.clone(),
        restore_config.clone(),
        ARCHIVE_KEYSPACE_ID,
        ARCHIVE_KEYSPACE_ID,
        backup_ts,
        false,
        None,
        false,
        None,
        None,
    )
    .unwrap();
    assert!(
        expected_cluster.shards_count() > 0,
        "test setup should load keyspace {} shards",
        ARCHIVE_KEYSPACE_ID
    );
    drop(expected_cluster);

    let archive_cluster = restore_keyspace::BackupCluster::new(
        &backup_meta,
        work_dir.path().join("archive"),
        pd_client,
        s3fs,
        restore_config,
        0,
        0,
        backup_ts,
        true,
        None,
        false,
        None,
        None,
    )
    .unwrap();
    let archive_has_keyspace_shard = archive_cluster
        .get_shard(archive_keyspace_region_id)
        .is_some();
    drop(archive_cluster);

    cluster.stop();
    oss.shutdown();

    assert!(
        archive_has_keyspace_shard,
        "archive missed keyspace {} region {} from store without keyspace 0",
        ARCHIVE_KEYSPACE_ID, archive_keyspace_region_id
    );
}

struct TestRestoreKeyspaceOptions {
    loop_count: usize,
    target_regions: usize,
    encryption_mode: TestEncryptionMode,
    expire_store_backup: bool,
    with_failpoints: bool,
    nodes_count: usize,
    with_missing_backup_meta_day: bool,
}

impl Default for TestRestoreKeyspaceOptions {
    fn default() -> Self {
        TestRestoreKeyspaceOptions {
            loop_count: DEFAULT_LOOP_COUNT,
            target_regions: DEFAULT_TARGET_REGIONS,
            encryption_mode: TestEncryptionMode::Disabled,
            expire_store_backup: false,
            with_failpoints: false,
            nodes_count: NODES_COUNT,
            with_missing_backup_meta_day: false,
        }
    }
}

fn test_restore_keyspace_opt(options: TestRestoreKeyspaceOptions) {
    // keyspace_id, data_count, shuffle_regions, has_learner, loop_count
    let cases = [
        (0, 100, None, false, 1),
        (1, 1, None, false, 1),
        (
            1,
            100,
            Some(options.target_regions),
            false,
            options.loop_count,
        ),
        (1, 100, None, true, 1), // Don't shuffle regions for stability.
        (2, 1, None, false, 1),
    ];

    let (_temp_dir, mut oss, dfs_config) = prepare_dfs("test_restore_keyspace_");
    let mut cluster = ServerCluster::new(
        alloc_node_id_vec(NODES_COUNT),
        |_, conf: &mut TikvConfig| {
            conf.dfs = dfs_config.clone();
            // Set small mem-table size to make data reach L1 and generate over bound
            // shards.
            conf.rocksdb.writecf.write_buffer_size = ReadableSize::kb(1);
            conf.coprocessor.region_split_size = ReadableSize::kb(128); // kv_opts.base_size = 8kb
            conf.coprocessor.region_bucket_size = ReadableSize::kb(64);
            conf.rfengine.target_file_size = ReadableSize::mb(1);
            conf.rfengine.lightweight_backup = true;
            conf.rfengine.wal_chunk_target_file_size = ReadableSize::kb(128);
            conf.memory.enable_heap_profiling = false;
        },
    );
    cluster.wait_region_replicated(&[], 3);
    let pd_client = cluster.get_pd_client();
    let mut client = cluster.new_client();

    // Split keyspaces.
    client.split_keyspaces(0..KEYSPACE_COUNT as u32);
    cluster.wait_pd_region_count(KEYSPACE_COUNT + 2);

    // Import basic data.
    for keyspace_id in 0..KEYSPACE_COUNT as u32 {
        client.put_kv(
            0..BASIC_DATA_COUNT,
            gen_keyspace_key(keyspace_id),
            i_to_val(BASIC_DATA_LEN),
        );
    }

    let runtime = Runtime::new().unwrap();

    // Run cases.
    for (case_idx, &(keyspace_id, data_count, shuffle_regions, has_learner, loop_count)) in
        cases.iter().enumerate()
    {
        step!("case group: {case_idx}");

        if has_learner {
            pd_client.disable_default_operator(); // To prevent PD removing learners due to exceed `max-replicas`.
            let (start, end) = ApiV2::get_keyspace_range_by_id(keyspace_id);
            add_learners(&mut cluster, &start, &end);
            check_learners(&cluster, &start, &end, NODES_COUNT - 3, 10);
            step!("add learner done");
        } else {
            pd_client.enable_default_operator(); // Remove learners by peer count check.
        }

        for loop_idx in 0..loop_count {
            test_restore_keyspace_impl(
                case_idx,
                loop_idx,
                &mut cluster,
                &dfs_config,
                keyspace_id,
                data_count,
                shuffle_regions,
                has_learner,
                &runtime,
            );
        }
    }

    cluster.stop();
    oss.shutdown();
}

fn test_restore_keyspace_impl(
    case_idx: usize,
    loop_idx: usize,
    cluster: &mut ServerCluster,
    dfs_config: &DFSConfig,
    keyspace_id: u32,
    data_count: usize,
    shuffle_regions: Option<usize>,
    has_learner: bool,
    runtime: &Runtime,
) {
    step!("case: {}:{}", case_idx, loop_idx);
    let mut rng = rand::thread_rng();
    let mut client = cluster.new_client();
    let i_to_key = gen_keyspace_key(keyspace_id);
    let (keyspace_start, keyspace_end) = ApiV2::get_keyspace_range_by_id(keyspace_id);

    let backup_config = backup::BackupConfig {
        dfs: dfs_config.clone(),
        backup_delay: ReadableDuration::secs(1),
        skip_keyspace_meta: true,
        ..Default::default()
    };
    let restore_config = RestoreConfig::default_for_test();
    let s3fs = new_dfs_from_config(dfs_config.clone());
    let reporter = Arc::new(DummyStepReporter::default());

    // Import data.
    let commit_action = if rng.gen_ratio(2, 3) {
        CommitAction::AsyncCommitSecondaryKeys(Duration::ZERO)
    } else {
        CommitAction::AsyncCommitSecondaryKeys(Duration::MAX)
    };
    client
        .try_put_kv(
            0..data_count,
            &i_to_key,
            i_to_val(IMPORT_DATA_LEN),
            MutateOptions {
                commit_action,
                ..Default::default()
            },
        )
        .unwrap();
    let origin_ref_store = client.dump_ref_store();

    // Prepare for PiTR.
    let truncate_ts = if rng.gen_ratio(1, 2) {
        let ts = client.get_ts();
        client.put_kv(
            0..(data_count / 2).max(1),
            &i_to_key,
            i_to_val(PRE_PITR_DATA_LEN),
        );
        step!("another writes for pitr done");
        client.verify_data_with_ref_store();
        Some(ts.into_inner())
    } else {
        None
    };

    // Perform snapshot backup.
    let snapshot_backup_name = generate_backup_name();
    let backup_meta = {
        let backup_ts = client.get_ts().into_inner();
        // Put more data before backup to verify truncate ts take affect.
        client.put_kv(
            0..(data_count / 2).max(1),
            &i_to_key,
            i_to_val(PRE_BACKUP_DATA_LEN),
        );
        step!("another writes done");
        client.verify_data_with_ref_store();
        assert!(
            client
                .verify_data_with_given_ref_store(
                    &origin_ref_store,
                    None,
                    &RequestOptions::default()
                )
                .is_err(),
            "case: {}:{}",
            case_idx,
            loop_idx
        );
        step!("verify before backup ok");
        let (_, backup_meta) = backup::backup_cluster_with_ts(
            backup_config.clone(),
            BackupType::Lightweight,
            snapshot_backup_name.clone(),
            cluster.get_pd_client().as_ref(),
            backup_ts,
            None,
        )
        .expect("backup::backup_cluster");
        info!("backup_cluster result: {:?}", backup_meta);
        client.verify_data_with_ref_store();
        step!("backup done");

        backup_meta
    };

    // Shuffle regions.
    if let (Some(shuffle_regions), 0) = (shuffle_regions, loop_idx) {
        let keyspace_prefix = ApiV2::get_keyspace_prefix_by_id(keyspace_id);
        let region_count = client.pd_client().get_regions_number();
        let mut i = 0;
        while i < shuffle_regions {
            let split_key = rng.r#gen::<usize>() % data_count;
            if let Err(e) = client.try_split(&i_to_key(split_key), 1) {
                warn!("try split error: {:?}", e);
                continue;
            }
            i += 1;
        }

        cluster.wait_pd_region_min_count(region_count + shuffle_regions);
        let split_region_count = client.pd_client().get_regions_number();

        for _ in 0..(shuffle_regions / 2) {
            let source_key = rng.r#gen::<usize>() % data_count;
            if let Err(e) = client.try_merge_adjacent_region(
                &i_to_key(source_key),
                Some(&keyspace_prefix),
                Duration::from_secs(3),
            ) {
                warn!("try_merge_adjacent_region fail: {:?}", e);
            }
        }

        let merge_region_count = client.pd_client().get_regions_number();
        step!(
            "shuffle regions done, regions {} -> {} -> {}",
            region_count,
            split_region_count,
            merge_region_count
        );
    }

    // Put another data.
    client.put_kv(0..data_count, &i_to_key, i_to_val(POST_BACKUP_DATA_LEN));
    step!("another writes done");
    client.verify_data_with_ref_store();
    assert!(
        client
            .verify_data_with_given_ref_store(&origin_ref_store, None, &RequestOptions::default())
            .is_err(),
        "case: {}:{}",
        case_idx,
        loop_idx,
    );
    step!("verify ok");

    // Test for "PiTR on restored data". For the following scenario:
    // T0: put data0.
    // T1: perform backup.
    // T2: put data1.
    // T3: restore to backup. Now data0 should be in store.
    // T4: PiTR to T2. Now data1 should be in store.
    let truncate_ts_pitr = client.get_ts().into_inner();
    let ref_store_pitr = client.dump_ref_store();

    // Instant backup before restore
    let instant_backup_name = {
        let backup_ts = client.get_ts().into_inner();
        let instant_backup_name = generate_backup_name();
        let (_, backup_meta) = backup::backup_cluster_with_ts(
            backup_config,
            BackupType::Lightweight,
            instant_backup_name.clone(),
            cluster.get_pd_client().as_ref(),
            backup_ts,
            Some(backup_meta),
        )
        .expect("backup::backup_cluster");
        info!("backup_cluster result (instant): {:?}", backup_meta);
        step!("backup for pitr done");
        instant_backup_name
    };

    let object_cache = cluster.create_object_cache_randomly();
    let limiter = cluster.create_restore_limiter_randomly(runtime.handle().clone());
    // Restore keyspace.
    restore_keyspace::restore_keyspace(
        keyspace_id,
        keyspace_id,
        &snapshot_backup_name,
        None,
        s3fs.clone(),
        restore_config.clone(),
        cluster.get_pd_client(),
        None,
        runtime,
        truncate_ts,
        None,
        reporter.clone(),
        object_cache.clone(),
        limiter.clone(),
        None,
    )
    .unwrap();
    step!("restore done");

    // Verify restored data.
    {
        let mut verify_options: Vec<(Option<(&[u8], &[u8])>, RequestOptions)> =
            vec![(None, RequestOptions::default())];
        if has_learner {
            verify_options.push((
                Some((&keyspace_start, &keyspace_end)),
                RequestOptions::learner(),
            ));
        }
        let mut verify_res = vec![];
        for (range, opt) in verify_options {
            verify_res.push(
                client
                    .verify_data_with_given_ref_store(&origin_ref_store, range, &opt)
                    .unwrap(),
            );
        }
        step!(
            "verify restore data done{}, kv count: {:?}",
            if has_learner { " (with learner)" } else { "" },
            verify_res,
        );
    }

    // PiTR on restored data.
    {
        restore_keyspace::restore_keyspace(
            keyspace_id,
            keyspace_id,
            &instant_backup_name,
            None,
            s3fs,
            restore_config,
            cluster.get_pd_client(),
            None,
            runtime,
            Some(truncate_ts_pitr),
            None,
            reporter,
            object_cache,
            limiter,
            None,
        )
        .unwrap();
        step!("restore (pitr on restored data) done");

        let verify_res = client
            .verify_data_with_given_ref_store(
                &ref_store_pitr,
                Some((&keyspace_start, &keyspace_end)),
                &RequestOptions::default(),
            )
            .unwrap();
        step!(
            "verify (pitr on restored data) done, kv count: {}",
            verify_res.0
        );
    }

    // Write more data to verify the sequences.
    for id in 0..KEYSPACE_COUNT as u32 {
        let count = if id == keyspace_id {
            data_count
        } else {
            BASIC_DATA_COUNT
        };
        client.put_kv(0..count, gen_keyspace_key(id), i_to_val(FINAL_DATA_LEN));
    }
    client.verify_data_with_ref_store();
    step!("verify more writes done");
}

fn test_restore_archived_keyspace_opt(options: TestRestoreKeyspaceOptions) {
    let cases = [
        // keyspace_id, data_count, loop_count
        (1, 1, 1),
        (1, 100, options.loop_count),
        (2, 1, 1),
    ];
    let max_data_count = cases.iter().map(|x| x.1).max().unwrap();
    let _scenario = options.with_failpoints.then(FailScenario::setup);

    let (_temp_dir, mut oss, dfs_config) = prepare_dfs("test_restore_keyspace_");
    let security_config = new_security_config();
    let pd_wrapper = PdWrapper::new_test(1, &security_config, None);
    let mut cluster = ServerClusterBuilder::new(
        alloc_node_id_vec(options.nodes_count),
        |_, conf: &mut TikvConfig| {
            conf.dfs = dfs_config.clone();
            // Set small mem-table size to make data reach L1 and generate over bound
            // shards.
            conf.rocksdb.writecf.write_buffer_size = ReadableSize::kb(1);
            conf.coprocessor.region_split_size = ReadableSize::kb(128); // kv_opts.base_size = 8kb
            conf.coprocessor.region_bucket_size = ReadableSize::kb(64);
            conf.rfengine.target_file_size = ReadableSize::kb(512);
            conf.rfengine.lightweight_backup = true;
            conf.rfengine.wal_chunk_target_file_size = ReadableSize::kb(32);
            conf.rfengine.force_rotate_interval = Some(ReadableDuration::hours(10));
            conf.security = security_config.clone();
        },
    )
    .pd(pd_wrapper)
    .build();
    cluster.start_tikv_workers(alloc_node_id_vec(1), TikvWorkerOptions::default());
    cluster.wait_region_replicated(&[], 3);
    let pd_client = cluster.get_pd_client();
    let mut client = cluster.new_client();
    let runtime = Runtime::new().unwrap();

    pd_client.set_tso(TimeStamp::compose(
        chrono::Utc::now().timestamp_millis() as u64,
        0,
    ));

    // Split keyspaces.
    for keyspace_id in 0..KEYSPACE_COUNT as u32 {
        if keyspace_id != 0 {
            create_keyspace_meta(&cluster, keyspace_id, &runtime);
        }
        if options.encryption_mode.is_enabled() {
            pd_client
                .set_keyspace_encryption(
                    keyspace_id,
                    options.encryption_mode.keyspace_encryption_config(),
                )
                .unwrap();
        }
    }
    client.split_keyspaces(0..KEYSPACE_COUNT as u32);

    cluster.wait_pd_region_count(KEYSPACE_COUNT + 2);

    for keyspace_id in 0..KEYSPACE_COUNT as u32 {
        let i_to_key = gen_keyspace_key(keyspace_id);

        // To make secondary keys in another region.
        if max_data_count >= 10 {
            client.try_split(&i_to_key(max_data_count / 3), 5).unwrap();
            client.try_split(&i_to_key(max_data_count / 2), 5).unwrap();
        }

        // Import basic data.
        client.put_kv(0..BASIC_DATA_COUNT, &i_to_key, i_to_val(BASIC_DATA_LEN));
    }

    let _enter = runtime.enter();

    // Run cases.
    for (case_idx, &(keyspace_id, data_count, loop_count)) in cases.iter().enumerate() {
        step!("case group: {case_idx}");

        pd_client.enable_default_operator(); // Remove learners by peer count check.

        for loop_idx in 0..loop_count {
            test_restore_archived_keyspace_impl(
                case_idx,
                loop_idx,
                &mut cluster,
                &dfs_config,
                security_config.clone(),
                &mut oss,
                keyspace_id,
                data_count,
                options.expire_store_backup,
                options.with_failpoints,
                options.with_missing_backup_meta_day && case_idx == 0 && loop_idx == 0,
                &runtime,
            );
        }
    }

    cluster.stop();
    oss.shutdown();
}

fn test_restore_archived_keyspace_impl(
    case_idx: usize,
    loop_idx: usize,
    cluster: &mut ServerCluster,
    dfs_config: &DFSConfig,
    security_config: SecurityConfig,
    oss: &mut ObjectStorageService,
    keyspace_id: u32,
    data_count: usize,
    expire_store_backup: bool,
    with_failpoints: bool,
    with_missing_backup_meta_day: bool,
    runtime: &Runtime,
) {
    step!("case: {}:{}", case_idx, loop_idx);
    let mut rng = thread_rng();
    let mut client = cluster.new_client_opt(ClusterClientOptions {
        txn_file_max_chunk_size: Some(1024),
        ..Default::default()
    });
    let i_to_key = gen_keyspace_key(keyspace_id);

    let backup_config = backup::BackupConfig {
        dfs: dfs_config.clone(),
        backup_delay: ReadableDuration::secs(1),
        security: security_config.clone(),
        skip_keyspace_meta: true,
        ..Default::default()
    };
    let s3fs = new_dfs_from_config(dfs_config.clone());
    let reporter = Arc::new(DummyStepReporter::default());

    let pd_client = cluster.get_pd_client();
    let mut archive_config = archive::ArchiveConfig {
        dfs: dfs_config.clone(),
        max_archive_file_size: 1024 * 32,
        // This legacy knob is ignored. Keep it explicit so the archive gap
        // below verifies automatic lookahead behavior with the deprecated value.
        skip_no_meta_days: 0,
        dry_run: false,
        security: security_config.clone(),
        ..Default::default()
    };
    let _archive_temp_dir = archive_config.check_data_dir();

    // Import, backup and archive every day.
    let begin_archive_date =
        chrono::NaiveDateTime::from_timestamp_millis(client.get_ts().physical() as i64).unwrap();
    let mut date_time = begin_archive_date;
    let mut backup_ts_list = Vec::with_capacity(BACKUP_DAYS);
    let mut ref_store_list = Vec::with_capacity(BACKUP_DAYS);
    let mut last_ref_store = client.dump_ref_store();
    for idx in 0..BACKUP_DAYS {
        // Import data.
        let commit_action = CommitAction::AsyncCommitSecondaryKeys(Duration::MAX);
        let write_method = [TxnWriteMethod::Normal, TxnWriteMethod::FileBased]
            .choose(&mut rng)
            .unwrap();
        client
            .try_put_kv(
                0..data_count,
                &i_to_key,
                i_to_val(IMPORT_DATA_LEN + idx),
                MutateOptions {
                    commit_action,
                    write_method: *write_method,
                    ..Default::default()
                },
            )
            .unwrap();
        step!("write done on {}", date_time.date());

        client.verify_data_with_ref_store();
        assert!(
            client
                .verify_data_with_given_ref_store(&last_ref_store, None, &RequestOptions::default())
                .is_err(),
            "case: {}:{}:{}",
            case_idx,
            loop_idx,
            date_time.date(),
        );
        last_ref_store = client.dump_ref_store();
        step!("verify ok on {}", date_time.date());

        // Perform snapshot backup.
        let backup_ts = client.get_ts().into_inner();
        backup_ts_list.push(backup_ts);
        ref_store_list.push(client.dump_ref_store());
        let (_, backup_meta) = backup::backup_cluster_with_ts(
            backup_config.clone(),
            BackupType::Lightweight,
            String::default(),
            cluster.get_pd_client().as_ref(),
            backup_ts,
            None,
        )
        .expect("backup::backup_cluster");
        info!("backup_cluster result: {:?}", backup_meta);

        for node_id in cluster.get_nodes() {
            // This wait can be done when archiving.
            futures::executor::block_on(cluster.get_rfengine(node_id).upload_wal_chunk());
        }

        // Archive backup.
        archive::archive_cluster_backup(
            archive_config.clone(),
            cluster.get_pd_client(),
            s3fs.clone(),
            begin_archive_date.date(),
            date_time.date(),
        )
        .unwrap();
        step!("archive done on {}", date_time.date());

        // The second backup is two calendar days after the first one. The
        // archive must skip the missing meta day and still archive the first
        // backup against this next real backup.
        if with_missing_backup_meta_day && idx == 1 {
            let first_backup_date = chrono::NaiveDateTime::from_timestamp_millis(
                TimeStamp::from(backup_ts_list[0]).physical() as i64,
            )
            .unwrap()
            .date();
            let archive_reader =
                archive::ArchiveReader::new(s3fs.clone(), &first_backup_date).unwrap();
            let archived_meta = archive_reader.read_meta_file().unwrap();
            assert_eq!(archived_meta.backup_ts, backup_ts_list[0]);
        }

        if idx > 0 && expire_store_backup {
            // Expire snapshots after archiving. Keep WAL chunks so replay can
            // still build continuous chunk ranges during restore.
            for node_id in cluster.get_nodes() {
                let store_id = cluster.get_store_id(node_id);
                let snapshot_prefix = format!(
                    "{}/{}/store_backup/{:016x}/snapshots",
                    dfs_config.s3_bucket, dfs_config.prefix, store_id
                );
                let expired = oss
                    .expire_path(&snapshot_prefix, Duration::from_secs(2 * 24 * 60 * 60))
                    .unwrap();
                info!("expired snapshot objects after archiving"; "case_idx" => case_idx, "loop_idx" => loop_idx, "backup_idx" => idx, "expired" => expired, "day" => %date_time.date());
            }
        }

        date_time = date_time.checked_add_days(chrono::Days::new(1)).unwrap();
        pd_client.set_tso(TimeStamp::compose(date_time.timestamp_millis() as u64, 0));
        oss.set_as_if_date(Some(date_time.and_utc()));
        if with_failpoints {
            fail::cfg(
                "rfengine::now_unix_millis",
                &format!("return({})", date_time.timestamp_millis()),
            )
            .unwrap();
        }
        if with_missing_backup_meta_day && idx == 0 {
            // Leave one calendar day without backup meta.
            let skipped_date = date_time.date();
            date_time = date_time.checked_add_days(chrono::Days::new(1)).unwrap();
            pd_client.set_tso(TimeStamp::compose(date_time.timestamp_millis() as u64, 0));
            step!("skip backup meta on {}", skipped_date);
        }
    }

    // Delete old backup.
    {
        let snapshot_backup_ts = backup_ts_list[0];
        let snapshot_backup_date = chrono::NaiveDateTime::from_timestamp_millis(
            TimeStamp::from(snapshot_backup_ts).physical() as i64,
        )
        .unwrap()
        .date();
        let archive_reader =
            archive::ArchiveReader::new(s3fs.clone(), &snapshot_backup_date).unwrap();

        let last_archived_snapshot_backup_date = chrono::NaiveDateTime::from_timestamp_millis(
            TimeStamp::from(backup_ts_list[BACKUP_DAYS - 2]).physical() as i64,
        )
        .unwrap()
        .date();
        let last_archive_reader =
            archive::ArchiveReader::new(s3fs.clone(), &last_archived_snapshot_backup_date).unwrap();

        let mut old_wal_rlog_keys = Vec::new();
        let mut old_wal_chunks_len = 0;
        for node_id in cluster.get_nodes() {
            let store_id = cluster.get_store_id(node_id);
            let store_meta = archive_reader.get_store_wal_rlog_meta(store_id).unwrap();
            let last_archived_store_meta = last_archive_reader
                .get_store_wal_rlog_meta(store_id)
                .unwrap();
            for epoch_id in
                store_meta.snapshot_epoch_id..=last_archived_store_meta.snapshot_epoch_id
            {
                if epoch_id < last_archived_store_meta.snapshot_epoch_id {
                    let old_meta_key = rfengine::snapshot_store_meta_key(store_id, epoch_id);
                    old_wal_rlog_keys.push(format!("{}/{}", s3fs.get_prefix(), old_meta_key));
                    let old_rlog_key = rfengine::snapshot_rlog_key(store_id, epoch_id);
                    old_wal_rlog_keys.push(format!("{}/{}", s3fs.get_prefix(), old_rlog_key));
                }
                let old_wal_chunk_prefix = rfengine::wal_chunk_file_prefix(store_id, epoch_id);
                let old_wal_chunk_keys =
                    Dfs::list_objects(s3fs.as_ref(), "", Some(&old_wal_chunk_prefix), None)
                        .map(|(objects, _)| {
                            objects
                                .iter()
                                .map(|object| object.key.clone())
                                .collect::<Vec<_>>()
                        })
                        .unwrap();
                old_wal_chunks_len += old_wal_chunk_keys.len();
                old_wal_rlog_keys.extend(old_wal_chunk_keys)
            }
        }
        let old_file_ids = archive_reader.get_file_ids();
        let mut deleted_old_wal_rlog_cnt = 0;
        s3fs.get_runtime().block_on(async {
            for idx in 0..BACKUP_DAYS - 1 {
                let backup_ts = backup_ts_list[idx];
                let backup_key = backup::backup_file_full_path(
                    s3fs.get_prefix(),
                    String::default(),
                    Some(backup_ts),
                );
                s3fs.delete_object(backup_key.clone(), backup_ts.to_string())
                    .await
                    .unwrap();
            }

            for wal_rlog_key in old_wal_rlog_keys {
                if s3fs
                    .exist(wal_rlog_key.clone(), wal_rlog_key.clone())
                    .await
                    .unwrap()
                {
                    s3fs.delete_object(wal_rlog_key.clone(), wal_rlog_key)
                        .await
                        .unwrap();
                    deleted_old_wal_rlog_cnt += 1;
                }
            }

            for &file_id in &old_file_ids {
                let mut errs = vec![];
                // There is no file type in archive, so we try all types.
                for ftype in [FileType::Sst, FileType::TxnChunk] {
                    match s3fs
                        .delete_object(
                            s3fs.file_key(file_id, ftype),
                            format!("{}.{}", file_id, ftype.suffix()),
                        )
                        .await
                    {
                        Ok(_) => {
                            errs.clear();
                            break;
                        }
                        Err(e) => errs.push(e),
                    }
                }
                assert!(errs.is_empty(), "errs: {:?}", errs);
            }
        });
        let old_rlog_len = (deleted_old_wal_rlog_cnt - old_wal_chunks_len) / 2;
        step!(
            "delete old backup meta, snap rlog {}, wal chunks {} and table files {:?} done. case: {}:{}",
            old_rlog_len,
            old_wal_chunks_len,
            old_file_ids,
            case_idx,
            loop_idx,
        );
    }

    let object_cache = cluster.create_object_cache_randomly();
    let limiter = cluster.create_restore_limiter_randomly(runtime.handle().clone());
    for idx in 0..BACKUP_DAYS - 1 {
        // Restore keyspace.
        {
            let snapshot_backup_ts = backup_ts_list[idx];
            let snapshot_backup_name =
                backup::IncrementalBackupFile::from_backup_ts(snapshot_backup_ts).into_name();
            let restore_config = RestoreConfig {
                security: security_config.clone(),
                ..Default::default()
            };
            restore_keyspace::restore_keyspace(
                keyspace_id,
                keyspace_id,
                &snapshot_backup_name,
                None,
                s3fs.clone(),
                restore_config,
                cluster.get_pd_client(),
                None,
                runtime,
                None,
                None,
                reporter.clone(),
                object_cache.clone(),
                limiter.clone(),
                None,
            )
            .unwrap();
            step!("restore done. case: {}:{}:{}", case_idx, loop_idx, idx);
        }

        // Verify restored data.
        {
            let verify_options: Vec<(Option<(&[u8], &[u8])>, RequestOptions)> =
                vec![(None, RequestOptions::default())];
            let mut verify_res = vec![];
            for (range, opt) in verify_options {
                verify_res.push(
                    client
                        .verify_data_with_given_ref_store(&ref_store_list[idx], range, &opt)
                        .unwrap(),
                );
            }
            step!(
                "verify restore data done, kv count: {:?}, case: {}:{}:{}",
                verify_res,
                case_idx,
                loop_idx,
                idx
            );
        }
    }

    // Write more data to verify the sequences.
    for id in 0..KEYSPACE_COUNT as u32 {
        let count = if id == keyspace_id {
            data_count
        } else {
            BASIC_DATA_COUNT
        };
        client.put_kv(0..count, gen_keyspace_key(id), i_to_val(FINAL_DATA_LEN));
    }
    let verify_res = client.verify_data_with_ref_store();
    step!("verify more writes done, verify result: {:?}", verify_res);
}

/// This test is to verify that `restore_keyspace` can resolve locks.
///
/// Resolving locks is necessary when a backup is performed after the primary
/// key is committed but the secondary keys are not in a transaction.
///
/// See https://github.com/tidbcloud/cloud-storage-engine/issues/1134.
#[rstest]
#[case::sync(false)]
#[case::async_commit(true)]
fn test_restore_keyspace_with_resolve_locks(#[case] async_commit: bool) {
    let (_temp_dir, mut oss, dfs_config) = prepare_dfs("test_restore_keyspace_");
    let s3fs = new_dfs_from_config(dfs_config.clone());
    let reporter = Arc::new(DummyStepReporter::default());
    let runtime = Runtime::new().unwrap();
    let _enter = runtime.enter();

    let pd_wrapper = PdWrapper::new_test(1, &SecurityConfig::default(), None);
    let mut cluster = ServerClusterBuilder::new(
        alloc_node_id_vec(NODES_COUNT),
        |_, conf: &mut TikvConfig| {
            conf.dfs = dfs_config.clone();
            // Set small mem-table size to make data reach L0+.
            conf.rocksdb.writecf.write_buffer_size = ReadableSize(128);
            conf.coprocessor.region_split_size = ReadableSize::kb(128); // kv_opts.base_size = 8kb
            conf.coprocessor.region_bucket_size = ReadableSize::kb(64);
            conf.rfengine.target_file_size = ReadableSize::mb(1);
            conf.rfengine.lightweight_backup = true;
            conf.rfengine.wal_chunk_target_file_size = ReadableSize::kb(128);
        },
    )
    .pd(pd_wrapper)
    .build();
    let keyspace_id = runtime.block_on(
        cluster.create_keyspace(&CreateKeyspaceOptions::default(), Duration::from_secs(10)),
    );
    cluster.start_tikv_workers(alloc_node_id_vec(1), TikvWorkerOptions::default());
    cluster.wait_region_replicated(&[], 3);
    let pd_client = cluster.get_pd_client();
    let mut client = cluster.new_client_opt(ClusterClientOptions {
        txn_file_max_chunk_size: Some(1024),
        ..Default::default()
    });
    client.split_keyspace(keyspace_id);

    // Import data
    let i_to_key = gen_keyspace_key(keyspace_id);
    client.put_kv(0..200, &i_to_key, i_to_val(BASIC_DATA_LEN));
    // Leave one shared-lock transaction in prewrite state. Native BR restore
    // should drop the shared-lock wrapper instead of failing on it.
    let shared_prewrite_key = i_to_key(351);
    {
        let shared_primary = i_to_key(350);
        let shared_key = shared_prewrite_key.clone();
        let start_ts = client.get_ts();
        let for_update_ts = client.get_ts();
        client
            .kv_pessimistic_lock(
                shared_primary.clone().into(),
                vec![shared_primary.clone().into()],
                start_ts,
                3000,
                for_update_ts,
                None,
            )
            .unwrap();
        client
            .kv_shared_pessimistic_lock(
                shared_primary.clone().into(),
                vec![shared_key.clone().into()],
                start_ts,
                3000,
                for_update_ts,
                None,
            )
            .unwrap();
        let mut txn = client.begin_transaction(Some(start_ts));
        client
            .kv_prewrite_ext(
                shared_primary.clone().into(),
                None,
                TxnMutations::from_normal(vec![
                    new_lock_mutation(shared_primary),
                    new_shared_lock_mutation(shared_key),
                ]),
                &mut txn,
                PrewriteExt {
                    for_update_ts,
                    ..Default::default()
                },
            )
            .unwrap();
    }
    if async_commit {
        client.set_async_commit();
    }
    // Delete data without committing secondary keys, to simulate the case that if
    // we don't resolve locks during restoration, the secondary keys will be rolled
    // back unexpectedly after deletion of primary key is compacted.
    for range in [0..25, 25..50, 50..100] {
        let commit_action = if async_commit {
            CommitAction::AsyncCommit(Duration::MAX)
        } else {
            CommitAction::AsyncCommitSecondaryKeys(Duration::MAX)
        };
        client
            .try_del_kv(
                range,
                &i_to_key,
                MutateOptions {
                    commit_action,
                    ..Default::default()
                },
            )
            .unwrap();
    }

    // Wait for data of WRITE_CF being compacted to L1+, and trigger
    // `kvengine::Engine::load_unloaded_tables`.
    wait_for_keyspace_stats(
        &runtime,
        &cluster,
        &pd_client,
        keyspace_id,
        |stats| stats.cfs[WRITE_CF].levels.iter().any(|l| l.num_tables > 0),
        false,
        Duration::from_secs(10),
    )
    .unwrap();

    let truncate_ts_a = client.get_ts().into_inner();
    let ref_store_a = client.dump_ref_store();

    // Import data by async commit / txn file
    {
        for i in [125, 150, 220] {
            // Split region to make secondary batches of txn chunks.
            client.split(&i_to_key(i));
        }
        let options = if async_commit {
            MutateOptions {
                commit_action: CommitAction::AsyncCommit(Duration::MAX),
                write_method: TxnWriteMethod::Normal,
                ..Default::default()
            }
        } else {
            MutateOptions {
                commit_action: CommitAction::AsyncCommitSecondaryKeys(Duration::MAX),
                write_method: TxnWriteMethod::FileBased,
                ..Default::default()
            }
        };
        client.try_del_kv(100..200, &i_to_key, options).unwrap();

        // Test rollback of txn file locks.
        if !async_commit {
            client
                .try_put_kv(
                    200..300,
                    &i_to_key,
                    i_to_val(IMPORT_DATA_LEN),
                    MutateOptions {
                        commit_action: CommitAction::NoCommit,
                        write_method: TxnWriteMethod::FileBased,
                        ..Default::default()
                    },
                )
                .unwrap();
        }
    }

    let origin_ref_store = client.dump_ref_store();

    // Perform backup.
    let backup_ts = client.get_ts().into_inner();
    let snapshot_backup_name = generate_backup_name();
    {
        let backup_config = backup::BackupConfig {
            dfs: dfs_config,
            backup_delay: ReadableDuration::secs(1),
            skip_keyspace_meta: true,
            ..Default::default()
        };
        let (_, backup_meta) = backup::backup_cluster_with_ts(
            backup_config,
            BackupType::Lightweight,
            snapshot_backup_name.clone(),
            cluster.get_pd_client().as_ref(),
            backup_ts,
            None,
        )
        .expect("backup::backup_cluster");
        info!("backup_cluster result: {:?}", backup_meta);
    }

    let restore_config = RestoreConfig::default_for_test();
    let object_cache = cluster.create_object_cache_randomly();
    let limiter = cluster.create_restore_limiter_randomly(runtime.handle().clone());
    // Restore keyspace.
    {
        restore_keyspace::restore_keyspace(
            keyspace_id,
            keyspace_id,
            &snapshot_backup_name,
            None,
            s3fs.clone(),
            restore_config.clone(),
            cluster.get_pd_client(),
            None,
            &runtime,
            None,
            None,
            reporter.clone(),
            object_cache.clone(),
            limiter.clone(),
            None,
        )
        .unwrap();

        // Invoke major compaction to reproduce issue by compacting the deletion of
        // primary key.
        // If restore keyspace do not resolve locks, the secondary keys of "put_kv" will
        // not be compacted, and the following `wait_for_keyspace_stats` will fail.
        let ts = client.get_ts();
        runtime
            .block_on(pd_client.advance_txn_safe_point(keyspace_id, ts))
            .unwrap();
        runtime
            .block_on(pd_client.advance_gc_safe_point(keyspace_id, ts))
            .unwrap();
        runtime
            .block_on(cluster.update_gc_states_immediately())
            .unwrap();
        request_major_compaction(&runtime, &pd_client, keyspace_id);
        wait_for_keyspace_stats(
            &runtime,
            &cluster,
            &pd_client,
            keyspace_id,
            |stats| stats.cfs[WRITE_CF].levels.iter().all(|l| l.num_tables == 0),
            false,
            Duration::from_secs(10),
        )
        .unwrap();
        std::thread::sleep(Duration::from_secs(10));

        // Verify restored data.
        let verified_cnt = client
            .verify_data_with_given_ref_store(&origin_ref_store, None, &RequestOptions::default())
            .unwrap();
        assert_eq!(verified_cnt, (0, 200));
        must_unlocked(&mut client, &shared_prewrite_key);
        if let Some(info) = get_mvcc_info(&mut client, &shared_prewrite_key) {
            assert!(
                info.get_writes().is_empty(),
                "restored in-flight shared lock should not leave write CF records: {:?}",
                info.get_writes()
            );
        }
    }

    // Restore keyspace with truncate ts (truncate_ts_a).
    // To test for resolving locks after truncate ts.
    {
        restore_keyspace::restore_keyspace(
            keyspace_id,
            keyspace_id,
            &snapshot_backup_name,
            None,
            s3fs,
            restore_config,
            cluster.get_pd_client(),
            None,
            &runtime,
            Some(truncate_ts_a),
            None,
            reporter,
            object_cache,
            limiter,
            None,
        )
        .unwrap();
        // Verify restored data.
        let verified_cnt = client
            .verify_data_with_given_ref_store(&ref_store_a, None, &RequestOptions::default())
            .unwrap();
        assert_eq!(verified_cnt, (100, 100));
    }

    cluster.stop();
    oss.shutdown();
}

#[test]
fn test_restore_keyspace_discards_committed_shared_secondary_lock_metadata() {
    let (_temp_dir, mut oss, dfs_config) =
        prepare_dfs("test_restore_keyspace_committed_shared_lock_");
    let s3fs = new_dfs_from_config(dfs_config.clone());
    let reporter = Arc::new(DummyStepReporter::default());
    let runtime = Runtime::new().unwrap();
    let _enter = runtime.enter();

    let pd_wrapper = PdWrapper::new_test(1, &SecurityConfig::default(), None);
    let mut cluster =
        ServerClusterBuilder::new(alloc_node_id_vec(3), |_, conf: &mut TikvConfig| {
            conf.dfs = dfs_config.clone();
            conf.rocksdb.writecf.write_buffer_size = ReadableSize::kb(128);
            conf.coprocessor.region_split_size = ReadableSize::kb(128);
            conf.coprocessor.region_bucket_size = ReadableSize::kb(64);
            conf.rfengine.target_file_size = ReadableSize::mb(1);
            conf.rfengine.lightweight_backup = true;
            conf.rfengine.wal_chunk_target_file_size = ReadableSize::kb(128);
        })
        .pd(pd_wrapper)
        .build();
    cluster.start_tikv_workers(alloc_node_id_vec(1), TikvWorkerOptions::default());
    cluster.wait_region_replicated(&[], 3);

    let keyspace_id = runtime.block_on(
        cluster.create_keyspace(&CreateKeyspaceOptions::default(), Duration::from_secs(10)),
    );
    let mut client = cluster.new_client();
    client.split_keyspace(keyspace_id);

    let i_to_key = gen_keyspace_key(keyspace_id);
    let primary_key = i_to_key(10);
    let shared_secondary_key = i_to_key(20);
    let primary_value = b"restore-shared-primary".to_vec();

    // Build the exact leftover state this compatibility test cares about:
    // the transaction has a normal primary key and a shared-lock-only
    // secondary key. The shared secondary first goes through shared
    // pessimistic locking so prewrite updates an existing SharedLocks wrapper
    // instead of writing a plain lock value.
    let start_ts = client.get_ts();
    let for_update_ts = client.get_ts();
    client
        .kv_pessimistic_lock(
            primary_key.clone().into(),
            vec![primary_key.clone().into()],
            start_ts,
            20_000,
            for_update_ts,
            None,
        )
        .expect("pessimistic lock primary");
    client
        .kv_shared_pessimistic_lock(
            primary_key.clone().into(),
            vec![shared_secondary_key.clone().into()],
            start_ts,
            20_000,
            for_update_ts,
            None,
        )
        .expect("shared pessimistic lock secondary");

    // Prewrite both keys, then commit only the primary. This simulates the
    // online window where the primary is already committed but the shared
    // secondary wrapper is still left in LOCK_CF when native BR takes backup.
    let txn_muts = TxnMutations::from_normal(vec![
        Mutation {
            op: kvproto::kvrpcpb::Op::Put,
            key: primary_key.clone().into(),
            value: primary_value.clone().into(),
            ..Default::default()
        },
        new_shared_lock_mutation(shared_secondary_key.clone()),
    ]);
    let mut txn = client.begin_transaction(Some(start_ts));
    client
        .kv_prewrite_ext(
            primary_key.clone().into(),
            None,
            txn_muts.clone(),
            &mut txn,
            PrewriteExt::with_for_update_ts(for_update_ts),
        )
        .expect("prewrite put primary and shared secondary");
    let commit_ts = client.get_ts();
    client
        .kv_commit_ext(
            txn_muts,
            start_ts,
            commit_ts,
            CommitAction::AsyncCommitSecondaryKeys(Duration::MAX),
        )
        .expect("commit primary only");

    // Sanity-check the backup source state: user-visible primary data is
    // committed, while the shared secondary still exists only as lock metadata.
    must_unlocked(&mut client, &primary_key);
    must_written_with_properties(
        &mut client,
        &primary_key,
        start_ts,
        commit_ts,
        WriteType::Put,
    );
    // After shared prewrite, the SharedLocks wrapper still owns this key in
    // LOCK_CF, but its holder has advanced from shared pessimistic lock to a
    // lock-only prewrite. The MVCC lock info therefore exposes `Op::Lock`,
    // so the helper should assert `LockType::Lock`, not `LockType::Shared`.
    client.must_locked_with_properties(
        &shared_secondary_key,
        &primary_key,
        start_ts,
        LockType::Lock,
    );

    // Take a lightweight backup with the committed primary and leftover shared
    // secondary wrapper both present. Restore should preserve the visible
    // primary write and clean the shared-lock wrapper.
    let backup_name = generate_backup_name();
    let restore_config = RestoreConfig::default_for_test();
    let object_cache = cluster.create_object_cache_randomly();
    let limiter = cluster.create_restore_limiter_randomly(runtime.handle().clone());
    let backup_config = backup::BackupConfig {
        dfs: dfs_config,
        backup_delay: ReadableDuration::secs(1),
        skip_keyspace_meta: true,
        ..Default::default()
    };
    backup::backup_cluster_with_ts(
        backup_config,
        BackupType::Lightweight,
        backup_name.clone(),
        cluster.get_pd_client().as_ref(),
        client.get_ts().into_inner(),
        None,
    )
    .expect("backup::backup_cluster");

    restore_keyspace::restore_keyspace(
        keyspace_id,
        keyspace_id,
        &backup_name,
        None,
        s3fs,
        restore_config,
        cluster.get_pd_client(),
        None,
        &runtime,
        None,
        None,
        reporter,
        object_cache,
        limiter,
        None,
    )
    .unwrap();

    // Native BR intentionally uses visible-data-only semantics for shared-lock
    // wrappers: the primary user value and Put write must be restored, but the
    // shared-lock-only secondary should be unlocked without materializing a
    // committed WriteType::Lock record.
    let (restored_value, _) = client.must_get_key(&primary_key, time::Instant::now());
    assert_eq!(restored_value, primary_value);
    must_unlocked(&mut client, &primary_key);
    must_written_with_properties(
        &mut client,
        &primary_key,
        start_ts,
        commit_ts,
        WriteType::Put,
    );
    must_unlocked(&mut client, &shared_secondary_key);
    if let Some(info) = get_mvcc_info(&mut client, &shared_secondary_key) {
        assert!(
            info.get_writes().is_empty(),
            "restored committed shared secondary should not leave write CF records: {:?}",
            info.get_writes()
        );
    }

    cluster.stop();
    oss.shutdown();
}

#[rstest]
#[case::two_pc(false)]
#[case::async_commit(true)]
fn test_restore_keyspace_with_leftover_pessimistic_lock(#[case] async_commit: bool) {
    let (_temp_dir, mut oss, dfs_config) = prepare_dfs("test_restore_keyspace_pessimistic_");
    let s3fs = new_dfs_from_config(dfs_config.clone());
    let reporter = Arc::new(DummyStepReporter::default());
    let runtime = Runtime::new().unwrap();
    let _enter = runtime.enter();

    let pd_wrapper = PdWrapper::new_test(1, &SecurityConfig::default(), None);
    let mut cluster =
        ServerClusterBuilder::new(alloc_node_id_vec(3), |_, conf: &mut TikvConfig| {
            conf.dfs = dfs_config.clone();
            conf.rocksdb.writecf.write_buffer_size = ReadableSize::kb(128);
            conf.coprocessor.region_split_size = ReadableSize::kb(128);
            conf.coprocessor.region_bucket_size = ReadableSize::kb(64);
            conf.rfengine.target_file_size = ReadableSize::mb(1);
            conf.rfengine.lightweight_backup = true;
            conf.rfengine.wal_chunk_target_file_size = ReadableSize::kb(128);
            // This test verifies restoring leftover pessimistic locks that were
            // persisted in LOCK_CF. In-memory locks are intentionally cleared
            // on restore and do not produce the expected WriteType::Lock record.
            conf.pessimistic_txn.in_memory = false;
        })
        .pd(pd_wrapper)
        .build();
    cluster.start_tikv_workers(alloc_node_id_vec(1), TikvWorkerOptions::default());
    cluster.wait_region_replicated(&[], 3);

    let keyspace_id = runtime.block_on(
        cluster.create_keyspace(&CreateKeyspaceOptions::default(), Duration::from_secs(10)),
    );
    let mut client = cluster.new_client();
    if async_commit {
        client.set_async_commit();
    }
    client.split_keyspace(keyspace_id);

    let i_to_key = gen_keyspace_key(keyspace_id);
    let primary_key = i_to_key(10);
    let leftover_key = i_to_key(200);
    client.try_split(&leftover_key, 5).unwrap();
    cluster.wait_pd_region_min_count(4);

    let start_ts = client.get_ts();
    let for_update_ts = client.get_ts();
    let (_lock_results, key_errors) = client
        .kv_pessimistic_lock(
            primary_key.clone().into(),
            vec![primary_key.clone().into(), leftover_key.clone().into()],
            start_ts,
            20_000,
            for_update_ts,
            None,
        )
        .expect("pessimistic lock");
    assert!(
        key_errors.is_empty(),
        "unexpected key_errors: {:?}",
        key_errors
    );

    let mut txn = client.begin_transaction(Some(start_ts));
    let mut options = MutateOptions::pessimistic(start_ts, for_update_ts);
    options.commit_action = if async_commit {
        CommitAction::AsyncCommit(Duration::ZERO)
    } else {
        CommitAction::SyncCommit
    };
    let commit_ts = client
        .prewrite_pessimistic_and_commit(
            vec![Mutation {
                op: kvproto::kvrpcpb::Op::Put,
                key: primary_key.clone().into(),
                value: b"restore-lock".to_vec().into(),
                ..Default::default()
            }],
            vec![],
            options,
            PrewriteExt::with_for_update_ts(for_update_ts),
            &mut txn,
        )
        .unwrap();

    must_wait(
        || {
            client
                .kv_get_mvcc_by_key(&primary_key)
                .ok()
                .flatten()
                .is_some_and(|info| {
                    !info.has_lock()
                        && info.get_writes().iter().any(|write| {
                            write.commit_ts == commit_ts.into_inner()
                                && write.get_start_ts() == start_ts.into_inner()
                                && write.get_type() == kvproto::kvrpcpb::Op::Put
                        })
                })
        },
        10,
        || {
            format!(
                "primary key {} was not committed before backup",
                log_wrappers::Value::key(&primary_key)
            )
        },
    );

    client.must_locked_with_properties(
        &leftover_key,
        &primary_key,
        start_ts,
        LockType::Pessimistic,
    );
    must_written_with_properties(
        &mut client,
        &primary_key,
        start_ts,
        commit_ts,
        WriteType::Put,
    );

    let backup_name = generate_backup_name();
    let restore_config = RestoreConfig::default_for_test();
    let object_cache = cluster.create_object_cache_randomly();
    let limiter = cluster.create_restore_limiter_randomly(runtime.handle().clone());
    let backup_config = backup::BackupConfig {
        dfs: dfs_config,
        backup_delay: ReadableDuration::secs(1),
        skip_keyspace_meta: true,
        ..Default::default()
    };
    backup::backup_cluster_with_ts(
        backup_config,
        BackupType::Lightweight,
        backup_name.clone(),
        cluster.get_pd_client().as_ref(),
        client.get_ts().into_inner(),
        None,
    )
    .expect("backup::backup_cluster");

    restore_keyspace::restore_keyspace(
        keyspace_id,
        keyspace_id,
        &backup_name,
        None,
        s3fs,
        restore_config,
        cluster.get_pd_client(),
        None,
        &runtime,
        None,
        None,
        reporter,
        object_cache,
        limiter,
        None,
    )
    .unwrap();

    must_unlocked(&mut client, &primary_key);
    must_unlocked(&mut client, &leftover_key);
    must_written_with_properties(
        &mut client,
        &primary_key,
        start_ts,
        commit_ts,
        WriteType::Put,
    );
    must_written_with_properties(
        &mut client,
        &leftover_key,
        start_ts,
        commit_ts,
        WriteType::Lock,
    );
    client.verify_data_with_ref_store();

    cluster.stop();
    oss.shutdown();
}

#[test]
fn test_restore_multiple_keyspaces_uses_rfengine_cache() {
    const KEYSPACE_1: u32 = 1;
    const KEYSPACE_2: u32 = 2;

    let (_temp_dir, mut oss, dfs_config) = prepare_dfs("test_restore_rfengine_cache_");
    let s3fs = new_dfs_from_config(dfs_config.clone());
    let reporter = Arc::new(DummyStepReporter::default());

    let mut cluster = ServerCluster::new(alloc_node_id_vec(3), |_, conf: &mut TikvConfig| {
        conf.dfs = dfs_config.clone();
        conf.rfengine.lightweight_backup = true;
    });
    cluster.wait_region_replicated(&[], 3);
    let mut client = cluster.new_client();
    client.split_keyspaces(0..3);

    // Import data for two keyspaces in multiple batches to generate SSTs instead of
    // keeping everything in a single mem-table.
    for keyspace_id in [KEYSPACE_1, KEYSPACE_2] {
        for round in 0..10 {
            let start = round * BASIC_DATA_COUNT;
            let end = start + BASIC_DATA_COUNT;
            client.put_kv(
                start..end,
                gen_keyspace_key(keyspace_id),
                i_to_val(BASIC_DATA_LEN),
            );
        }
    }
    let origin_ref_store = client.dump_ref_store();

    // Perform backup.
    let backup_name = generate_backup_name();
    let backup_ts = client.get_ts().into_inner();
    let backup_config = backup::BackupConfig {
        dfs: dfs_config.clone(),
        backup_delay: ReadableDuration::secs(1),
        skip_keyspace_meta: true,
        ..Default::default()
    };
    let (_, backup_meta) = backup::backup_cluster_with_ts(
        backup_config,
        BackupType::Lightweight,
        backup_name.clone(),
        cluster.get_pd_client().as_ref(),
        backup_ts,
        None,
    )
    .expect("backup_cluster_with_ts");

    // Mutate data after backup so restore has real work.
    for keyspace_id in [KEYSPACE_1, KEYSPACE_2] {
        client.put_kv(
            BASIC_DATA_COUNT..(BASIC_DATA_COUNT * 2),
            gen_keyspace_key(keyspace_id),
            i_to_val(FINAL_DATA_LEN),
        );
    }

    let restore_config = RestoreConfig::default_for_test();
    let object_cache = cluster.create_object_cache_randomly();
    let limiter_runtime = Runtime::new().unwrap();
    let limiter = cluster.create_restore_limiter_randomly(limiter_runtime.handle().clone());

    // Prepare rfengine cache before running concurrent restores.
    let cache_dir = tempfile::tempdir().unwrap();
    let rfengine_cache = RfEngineCache::new(
        cache_dir.path().to_path_buf(),
        restore_config.clone(),
        s3fs.clone(),
        cluster.get_pd_client(),
    );
    rfengine_cache.register_keyspace(KEYSPACE_1, backup_meta.get_backup_ts());
    rfengine_cache.register_keyspace(KEYSPACE_2, backup_meta.get_backup_ts());
    rfengine_cache
        .fill_cache(
            &backup_name,
            backup_meta.get_backup_ts(),
            object_cache.clone(),
        )
        .unwrap();

    // Run restores concurrently and expect cache hits.
    NATIVE_BR_RFENGINE_CACHE_HIT.reset();
    NATIVE_BR_RFENGINE_CACHE_MISS.reset();
    let store_count = backup_meta.get_stores().len() as u64;
    let barrier = Arc::new(Barrier::new(2));

    let backup_name_cloned = backup_name.clone();
    let cache_for_ks1 = rfengine_cache.clone();
    let reporter_ks1 = reporter.clone();
    let s3fs_ks1 = s3fs.clone();
    let object_cache_ks1 = object_cache.clone();
    let limiter_ks1 = limiter.clone();
    let pd_client_ks1 = cluster.get_pd_client();
    let restore_config_ks1 = restore_config.clone();
    let barrier_ks1 = barrier.clone();
    let handle_ks1 = std::thread::spawn(move || {
        let runtime = Runtime::new().unwrap();
        barrier_ks1.wait();
        restore_keyspace::restore_keyspace(
            KEYSPACE_1,
            KEYSPACE_1,
            &backup_name_cloned,
            None,
            s3fs_ks1,
            restore_config_ks1,
            pd_client_ks1,
            None,
            &runtime,
            None,
            None,
            reporter_ks1,
            object_cache_ks1,
            limiter_ks1,
            Some(cache_for_ks1),
        )
        .unwrap();
    });

    let cache_for_ks2 = rfengine_cache.clone();
    let reporter_ks2 = reporter.clone();
    let s3fs_ks2 = s3fs.clone();
    let object_cache_ks2 = object_cache.clone();
    let limiter_ks2 = limiter.clone();
    let pd_client_ks2 = cluster.get_pd_client();
    let restore_config_ks2 = restore_config.clone();
    let barrier_ks2 = barrier.clone();
    let handle_ks2 = std::thread::spawn(move || {
        let runtime = Runtime::new().unwrap();
        barrier_ks2.wait();
        restore_keyspace::restore_keyspace(
            KEYSPACE_2,
            KEYSPACE_2,
            &backup_name,
            None,
            s3fs_ks2,
            restore_config_ks2,
            pd_client_ks2,
            None,
            &runtime,
            None,
            None,
            reporter_ks2,
            object_cache_ks2,
            limiter_ks2,
            Some(cache_for_ks2),
        )
        .unwrap();
    });

    handle_ks1.join().unwrap();
    handle_ks2.join().unwrap();

    // Verify restored data and cache effectiveness.
    let verified_cnt = client
        .verify_data_with_given_ref_store(&origin_ref_store, None, &RequestOptions::default())
        .unwrap();
    assert_eq!(verified_cnt, (BASIC_DATA_COUNT * 20, 0));
    assert_eq!(NATIVE_BR_RFENGINE_CACHE_MISS.get(), 0);
    let cache_hits = NATIVE_BR_RFENGINE_CACHE_HIT.get();
    assert!(
        cache_hits >= store_count * 2,
        "expected at least {} cache hits, got {}",
        store_count * 2,
        cache_hits
    );

    cluster.stop();
    oss.shutdown();
}

#[test]
fn test_restore_keyspace_restore_on_restore() {
    test_util::init_log_for_test();
    const KEYSPACE_ID: u32 = 1;
    const SPLIT_KEY: usize = 100;
    const LEFT_KEY_A: usize = 0;
    const RIGHT_KEY_C: usize = 200;
    const RFENGINE_TARGET_FILE_SIZE: usize = 16 * 1024;

    let (_temp_dir, mut oss, dfs_config) = prepare_dfs("test_restore_keyspace_");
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

    let mut client = cluster.new_client();
    client.split_keyspace(KEYSPACE_ID);
    let i_to_key = gen_keyspace_key(KEYSPACE_ID);

    let backup_config = backup::BackupConfig {
        dfs: dfs_config,
        backup_delay: ReadableDuration::secs(1),
        skip_keyspace_meta: true,
        ..Default::default()
    };

    // Write data a to the left region and create backup A.
    client.put_kv(
        LEFT_KEY_A..(LEFT_KEY_A + 1),
        &i_to_key,
        i_to_val(BASIC_DATA_LEN),
    );
    client.verify_data_with_ref_store();
    let ref_store_a = client.dump_ref_store();

    wait_all_dfs_workers_healthy(&cluster, "dfs workers healthy before backup A");
    let backup_a = generate_backup_name();
    backup::backup_cluster_with_ts(
        backup_config.clone(),
        BackupType::Lightweight,
        backup_a.clone(),
        cluster.get_pd_client().as_ref(),
        client.get_ts().into_inner(),
        None,
    )
    .expect("backup::backup_cluster for backup A");

    let restore_config = RestoreConfig::default_for_test();
    let object_cache = cluster.create_object_cache_randomly();
    let limiter = cluster.create_restore_limiter_randomly(runtime.handle().clone());

    client.try_split(&i_to_key(SPLIT_KEY), 5).unwrap();
    cluster.wait_pd_region_min_count(4);

    // Restore to backup A.
    restore_keyspace::restore_keyspace(
        KEYSPACE_ID,
        KEYSPACE_ID,
        &backup_a,
        None,
        s3fs.clone(),
        restore_config.clone(),
        cluster.get_pd_client(),
        None,
        &runtime,
        None,
        None,
        reporter.clone(),
        object_cache.clone(),
        limiter.clone(),
        None,
    )
    .unwrap();

    let verified_cnt = client
        .verify_data_with_given_ref_store(&ref_store_a, None, &RequestOptions::default())
        .unwrap();
    assert_eq!(verified_cnt, (1, 0));

    // Write large data c to the right region to trigger backup snapshot.
    // Without the backup snapshot, the restore will be rejected because we can not
    // preprocess restore_shard.
    for k in RIGHT_KEY_C..(RIGHT_KEY_C + 16) {
        client.put_kv(
            std::iter::once(k),
            &i_to_key,
            i_to_val(RFENGINE_TARGET_FILE_SIZE),
        );
    }
    let ref_store_c = client.dump_ref_store();

    wait_all_dfs_workers_healthy(&cluster, "dfs workers healthy before backup B");
    let backup_b = generate_backup_name();
    backup::backup_cluster_with_ts(
        backup_config,
        BackupType::Lightweight,
        backup_b.clone(),
        cluster.get_pd_client().as_ref(),
        client.get_ts().into_inner(),
        None,
    )
    .expect("backup::backup_cluster for backup B");

    // Write more data to verify the restore below.
    client.put_kv(
        LEFT_KEY_A + 1..(LEFT_KEY_A + 2),
        &i_to_key,
        i_to_val(BASIC_DATA_LEN),
    );
    let verified_cnt = client.verify_data_with_ref_store();
    assert_eq!(verified_cnt, (18, 0));

    // Restore to backup B and verify state c.
    // The left region just restore to previous restore.
    restore_keyspace::restore_keyspace(
        KEYSPACE_ID,
        KEYSPACE_ID,
        &backup_b,
        None,
        s3fs,
        restore_config,
        cluster.get_pd_client(),
        None,
        &runtime,
        None,
        None,
        reporter,
        object_cache,
        limiter,
        None,
    )
    .unwrap();
    let verified_cnt = client
        .verify_data_with_given_ref_store(&ref_store_c, None, &RequestOptions::default())
        .unwrap();
    assert_eq!(verified_cnt, (17, 0));

    cluster.stop();
    oss.shutdown();
}

/// This test is to verify that `restore_keyspace` can handle the case that in
/// lightweight backup, the last epoch has no chunk in DFS.
///
/// See https://github.com/tidbcloud/cloud-storage-engine/issues/1319.
#[test]
fn test_restore_keyspace_with_no_chunk() {
    const KEYSPACE_ID: u32 = 1;

    let (_temp_dir, mut oss, dfs_config) = prepare_dfs("test_restore_keyspace_");
    let s3fs = new_dfs_from_config(dfs_config.clone());
    let reporter = Arc::new(DummyStepReporter::default());
    let runtime = Runtime::new().unwrap();

    let mut cluster = ServerCluster::new(
        alloc_node_id_vec(NODES_COUNT),
        |_, conf: &mut TikvConfig| {
            conf.dfs = dfs_config.clone();
            conf.rfengine.target_file_size = ReadableSize::mb(512); // To prevent WAL to compact.
            conf.rfengine.wal_chunk_target_file_size = ReadableSize::mb(64);
            conf.rfengine.lightweight_backup = true;
        },
    );
    cluster.wait_region_replicated(&[], 3);
    let mut client = cluster.new_client();
    client.split_keyspace(KEYSPACE_ID);

    // Import small data
    let i_to_key = gen_keyspace_key(KEYSPACE_ID);
    client.put_kv(0..1, &i_to_key, i_to_val(BASIC_DATA_LEN));
    client.verify_data_with_ref_store();

    // Perform backup.
    let snapshot_backup_name = generate_backup_name();
    {
        let backup_ts = client.get_ts().into_inner();
        let backup_config = backup::BackupConfig {
            dfs: dfs_config,
            backup_delay: ReadableDuration::secs(1),
            skip_keyspace_meta: true,
            ..Default::default()
        };
        let (_, backup_meta) = backup::backup_cluster_with_ts(
            backup_config,
            BackupType::Lightweight,
            snapshot_backup_name.clone(),
            cluster.get_pd_client().as_ref(),
            backup_ts,
            None,
        )
        .expect("backup::backup_cluster");
        info!("backup_cluster result: {:?}", backup_meta);
    }

    // Restore keyspace.
    let restore_config = RestoreConfig::default_for_test();
    let object_cache = cluster.create_object_cache_randomly();
    let limiter = cluster.create_restore_limiter_randomly(runtime.handle().clone());
    restore_keyspace::restore_keyspace(
        KEYSPACE_ID,
        KEYSPACE_ID,
        &snapshot_backup_name,
        None,
        s3fs,
        restore_config,
        cluster.get_pd_client(),
        None,
        &runtime,
        None,
        None,
        reporter,
        object_cache,
        limiter,
        None,
    )
    .unwrap();

    // Verify restored data.
    client.verify_data_with_ref_store();
    cluster.stop();
    oss.shutdown();
}

/// This test is to verify that `restore_keyspace` can properly handle when DFS
/// is slow.
///
/// See https://github.com/tidbcloud/cloud-storage-engine/issues/1977.
#[test]
#[ignore]
fn test_restore_keyspace_with_slow_dfs() {
    const KEYSPACE_ID: u32 = 1;

    let (_temp_dir, mut oss, dfs_config) = prepare_dfs("test_restore_keyspace_");
    let s3fs = new_dfs_from_config(dfs_config.clone());
    let reporter = Arc::new(DummyStepReporter::default());
    let runtime = Runtime::new().unwrap();

    let mut cluster = ServerCluster::new(
        alloc_node_id_vec(NODES_COUNT),
        |_, conf: &mut TikvConfig| {
            conf.dfs = dfs_config.clone();
            conf.rfengine.target_file_size = ReadableSize::kb(512);
            conf.rfengine.wal_chunk_target_file_size = ReadableSize::kb(32);
            conf.rfengine.lightweight_backup = true;
        },
    );
    cluster.wait_region_replicated(&[], 3);
    let mut client = cluster.new_client();
    client.split_keyspace(KEYSPACE_ID);

    // Import data.
    let i_to_key = gen_keyspace_key(KEYSPACE_ID);
    for i in 0..100 {
        client.put_kv(i * 10..(i + 1) * 10, &i_to_key, i_to_val(BASIC_DATA_LEN));
    }
    client.verify_data_with_ref_store();

    // Workload to continuously generate WAL.
    let (tx, rx) = std::sync::mpsc::sync_channel(0);
    {
        let mut client = cluster.new_client();
        std::thread::spawn(move || {
            while let Err(std::sync::mpsc::TryRecvError::Empty) = rx.try_recv() {
                let _ = client.try_put_kv(
                    10000..10050,
                    &i_to_key,
                    i_to_val(POST_BACKUP_DATA_LEN),
                    MutateOptions::default(),
                );
                let _ = client.try_del_kv(10000..10050, &i_to_key, MutateOptions::default());
            }
        });
    }

    // Delay "wal_chunks" but not snapshots.
    oss.set_put_delay("wal_chunks", Duration::from_secs(3));

    // Perform backup.
    let snapshot_backup_name = generate_backup_name();
    {
        let backup_ts = client.get_ts().into_inner();
        let backup_config = backup::BackupConfig {
            dfs: dfs_config.clone(),
            backup_delay: ReadableDuration::secs(1),
            skip_keyspace_meta: true,
            ..Default::default()
        };
        let (_, backup_meta) = backup::backup_cluster_with_ts(
            backup_config,
            BackupType::Lightweight,
            snapshot_backup_name.clone(),
            cluster.get_pd_client().as_ref(),
            backup_ts,
            None,
        )
        .expect("backup::backup_cluster");
        info!("backup_cluster result: {:?}", backup_meta);
    }

    let restore_config = RestoreConfig::default_for_test();
    let object_cache = cluster.create_object_cache_randomly();
    let limiter = cluster.create_restore_limiter_randomly(runtime.handle().clone());
    NATIVE_BR_RFENGINE_WAL_EPOCH_OVERWRITTEN_ERROR.reset();
    let mut ok = false;
    for _ in 0..30 {
        // Restore keyspace.
        restore_keyspace::restore_keyspace(
            KEYSPACE_ID,
            KEYSPACE_ID,
            &snapshot_backup_name,
            None,
            s3fs.clone(),
            restore_config.clone(),
            cluster.get_pd_client(),
            None,
            &runtime,
            None,
            None,
            reporter.clone(),
            object_cache.clone(),
            limiter.clone(),
            None,
        )
        .unwrap();

        // Note: the counter is not reliable enough that the error must happen, as there
        // are other concurrent test cases. But it's enough to verify the
        // process.
        if NATIVE_BR_RFENGINE_WAL_EPOCH_OVERWRITTEN_ERROR.get() > 0 {
            ok = true;
            break;
        }
        std::thread::sleep(Duration::from_secs(1));
    }
    assert!(ok);
    tx.send(()).unwrap();

    // Verify restored data.
    client.verify_data_with_ref_store();
    cluster.stop();
    oss.shutdown();
}

#[test]
fn test_restore_keyspace_with_schema() {
    const KEYSPACE_ID: u32 = 1;

    let (_temp_dir, mut oss, dfs_config) = prepare_dfs("test_restore_keyspace_");
    let s3fs = new_dfs_from_config(dfs_config.clone());
    let reporter = Arc::new(DummyStepReporter::default());
    let runtime = Runtime::new().unwrap();

    let mut cluster = ServerCluster::new(
        alloc_node_id_vec(NODES_COUNT),
        |_, conf: &mut TikvConfig| {
            conf.dfs = dfs_config.clone();
            conf.rfengine.lightweight_backup = true;
        },
    );
    cluster.wait_region_replicated(&[], 3);
    let mut client = cluster.new_client();
    client.split_keyspace(KEYSPACE_ID);

    // Import small data
    let i_to_key = gen_keyspace_key(KEYSPACE_ID);
    client.put_kv(0..1, &i_to_key, i_to_val(BASIC_DATA_LEN));
    client.verify_data_with_ref_store();

    // Set schema file
    let mut schemas = vec![];
    for i in 0..=10 {
        let schema = SchemaBuf::new(
            i,
            new_int_handle_column_info(),
            new_version_column_info(),
            vec![new_int_handle_column_info()],
            vec![],
            0,
            vec![],
            vec![],
            StorageClassSpec::default(),
            None,
        )
        .into();
        schemas.push(schema);
    }
    let schema_version = 100;
    let schema_file_data = build_schema_file(KEYSPACE_ID, schema_version, schemas.clone(), 0);
    let broadcast_schema_update = |schema_file_data: Vec<u8>| {
        let file_id = client.pd_client().alloc_id().unwrap();
        runtime
            .block_on(s3fs.create(
                file_id,
                Bytes::from(schema_file_data),
                Options::default().with_type(FileType::Schema),
            ))
            .unwrap();
        let stores = client.pd_client().get_all_stores(true).unwrap();
        let security_mgr = Arc::new(SecurityManager::new(&Default::default()).unwrap());
        runtime.block_on(broadcast_schema_update_to_all_stores(
            &stores,
            security_mgr.clone(),
            time::Duration::from_secs(5),
            KEYSPACE_ID,
            file_id,
        ));
    };
    broadcast_schema_update(schema_file_data);

    // Check the schema file already installed.
    must_wait(
        || {
            let data_stats = cluster.get_data_stats();
            let mut schema_file_exists = false;
            data_stats.iter_shard_stats(|_, shard_stats| {
                if shard_stats.schema_version > 0 {
                    schema_file_exists = true;
                    return true;
                }
                false
            });
            schema_file_exists
        },
        10,
        || "failed to install schema file".to_string(),
    );

    // Perform backup.
    let snapshot_backup_name = generate_backup_name();
    {
        let backup_ts = client.get_ts().into_inner();
        let backup_config = backup::BackupConfig {
            dfs: dfs_config,
            backup_delay: ReadableDuration::secs(1),
            skip_keyspace_meta: true,
            ..Default::default()
        };
        let (_, backup_meta) = backup::backup_cluster_with_ts(
            backup_config,
            BackupType::Lightweight,
            snapshot_backup_name.clone(),
            cluster.get_pd_client().as_ref(),
            backup_ts,
            None,
        )
        .expect("backup::backup_cluster");
        info!("backup_cluster result: {:?}", backup_meta);
    }

    // Restore keyspace.
    let restore_config = RestoreConfig::default_for_test();
    let object_cache = cluster.create_object_cache_randomly();
    let limiter = cluster.create_restore_limiter_randomly(runtime.handle().clone());
    restore_keyspace::restore_keyspace(
        KEYSPACE_ID,
        KEYSPACE_ID,
        &snapshot_backup_name,
        None,
        s3fs.clone(),
        restore_config,
        cluster.get_pd_client(),
        None,
        &runtime,
        None,
        None,
        reporter,
        object_cache,
        limiter,
        None,
    )
    .unwrap();

    let mut restore_version = 0;
    // Check if the schema file is update the restore_version after restoration.
    must_wait(
        || {
            let data_stats = cluster.get_data_stats();
            let mut has_restore_version = false;
            data_stats.iter_shard_stats(|_, shard_stats| {
                if shard_stats.schema_restore_version > 0 {
                    has_restore_version = true;
                    restore_version = shard_stats.schema_restore_version;
                    return true;
                }
                false
            });
            has_restore_version
        },
        10,
        || "failed to check schema file restore_version".to_string(),
    );

    // Try to update schema with different restore_version.
    let schema_file_data =
        build_schema_file(KEYSPACE_ID, schema_version, schemas, restore_version + 1);
    broadcast_schema_update(schema_file_data);

    // Check if the schema file is update the restore_version after restoration.
    let restore_version_changed = try_wait(
        || {
            let data_stats = cluster.get_data_stats();
            let mut version_changed = false;
            data_stats.iter_shard_stats(|_, shard_stats| {
                if shard_stats.schema_restore_version > 0 {
                    version_changed = restore_version != shard_stats.schema_restore_version;
                    return true;
                }
                false
            });
            version_changed
        },
        5,
    );
    assert!(!restore_version_changed);

    // Verify restored data.
    client.verify_data_with_ref_store();
    cluster.stop();
    oss.shutdown();
}

#[derive(PartialEq, Debug)]
enum RestoreResult {
    AlwaysSucceed,
    AlwaysFail,
    DependsOnTolerateErr,
}

// Arguments: (fail_on_backup, fail_on_restore, fail_on_same_node, expected)
// fail_on_same_node: Whether backup and restore fail on the same node.
#[rstest]
#[case::fail_on_backup(true, false, false, RestoreResult::AlwaysSucceed)]
#[case::fail_on_restore(false, true, false, RestoreResult::DependsOnTolerateErr)]
#[case::both(true, true, false, RestoreResult::AlwaysFail)]
#[case::fail_on_same_node(true, true, true, RestoreResult::AlwaysSucceed)]
fn test_restore_keyspace_with_failed_store(
    #[case] fail_on_backup: bool,
    #[case] fail_on_restore: bool,
    #[case] fail_on_same_node: bool,
    #[case] expected: RestoreResult,
) {
    info!("test_restore_keyspace_with_failed_store";
        "fail_on_backup" => fail_on_backup,
        "fail_on_restore" => fail_on_restore,
        "fail_on_same_node" => fail_on_same_node,
        "expected" => ?expected,
    );
    const KEYSPACE_ID: u32 = 1;

    let (_temp_dir, mut oss, dfs_config) = prepare_dfs("test_restore_keyspace_");
    let s3fs = new_dfs_from_config(dfs_config.clone());
    let reporter = Arc::new(DummyStepReporter::default());
    let runtime = Runtime::new().unwrap();

    // Use number of nodes of 3 to make sure that every node has WAL chunks not
    // flushed yet.
    let mut cluster = ServerCluster::new(alloc_node_id_vec(3), |_, conf: &mut TikvConfig| {
        conf.dfs = dfs_config.clone();
        conf.rfengine.target_file_size = ReadableSize::mb(512); // To prevent WAL to compact.
        conf.rfengine.wal_chunk_target_file_size = ReadableSize::mb(64);
        conf.rfengine.lightweight_backup = true;
    });
    cluster.wait_region_replicated(&[], 3);
    let mut client = cluster.new_client();
    client.split_keyspace(KEYSPACE_ID);

    // Import small data
    let i_to_key = gen_keyspace_key(KEYSPACE_ID);
    client.put_kv(0..1, &i_to_key, i_to_val(BASIC_DATA_LEN));
    client.verify_data_with_ref_store();
    let origin_ref_store = client.dump_ref_store();

    // Perform backup.
    let snapshot_backup_name = generate_backup_name();
    let backup_failed_node = {
        let backup_ts = client.get_ts().into_inner();
        let backup_config = backup::BackupConfig {
            dfs: dfs_config,
            backup_delay: ReadableDuration::secs(1),
            tolerate_err: 1,
            skip_keyspace_meta: true,
            timeout: ReadableDuration::secs(3),
            ..Default::default()
        };

        let failed_node_id = if fail_on_backup {
            Some(stop_node(&mut cluster, true, false, None))
        } else {
            None
        };

        let (_, backup_meta) = backup::backup_cluster_with_ts(
            backup_config,
            BackupType::Lightweight,
            snapshot_backup_name.clone(),
            cluster.get_pd_client().as_ref(),
            backup_ts,
            None,
        )
        .expect("backup::backup_cluster");
        info!("backup_cluster result: {:?}", backup_meta);

        if let Some(node_id) = failed_node_id {
            cluster.start_node(node_id, |_, _| {});
        }
        failed_node_id
    };

    // Put another data.
    client.put_kv(1..2, &i_to_key, i_to_val(POST_BACKUP_DATA_LEN));
    client.verify_data_with_ref_store();

    if fail_on_restore {
        // Force stop one node without flush the last WAL chunk to DFS.
        let restore_failed_node = match backup_failed_node {
            Some(node_id) => {
                let node_id = if fail_on_same_node {
                    node_id
                } else {
                    let mut node_ids = cluster.get_nodes();
                    node_ids.retain(|&id| id != node_id);
                    *node_ids.choose(&mut rand::thread_rng()).unwrap()
                };
                Some(node_id)
            }
            _ => None,
        };
        let store_tombstone = thread_rng().gen_bool(0.5);
        stop_node(&mut cluster, true, store_tombstone, restore_failed_node);
    }

    // Set small timeouts to make the test faster.
    let mut restore_config = RestoreConfig {
        tolerate_err: 0,
        timeout_fetch_wal: ReadableDuration::secs(1),
        timeout_restore_snapshot: ReadableDuration::secs(3),
        strict_tolerate: true,
        lower_memory: RestoreConfig::use_lower_memory(),
        ..Default::default()
    };
    let object_cache = cluster.create_object_cache_randomly();
    let limiter = cluster.create_restore_limiter_randomly(runtime.handle().clone());

    let res = restore_keyspace::restore_keyspace(
        KEYSPACE_ID,
        KEYSPACE_ID,
        &snapshot_backup_name,
        None,
        s3fs.clone(),
        restore_config.clone(),
        cluster.get_pd_client(),
        None,
        &runtime,
        None,
        None,
        reporter.clone(),
        object_cache.clone(),
        limiter.clone(),
        None,
    );
    assert_eq!(
        res.is_ok(),
        expected == RestoreResult::AlwaysSucceed,
        "res: {:?}, expected: {:?}",
        res,
        expected
    );

    // Update tolerate error config and restore keyspace again.
    restore_config.tolerate_err = 1;

    // Restore keyspace.
    let res_tolerated = restore_keyspace::restore_keyspace(
        KEYSPACE_ID,
        KEYSPACE_ID,
        &snapshot_backup_name,
        None,
        s3fs,
        restore_config,
        cluster.get_pd_client(),
        None,
        &runtime,
        None,
        None,
        reporter,
        object_cache,
        limiter,
        None,
    );
    assert_eq!(
        res_tolerated.is_err(),
        expected == RestoreResult::AlwaysFail,
        "res: {:?}, expected: {:?}",
        res,
        expected
    );

    // Verify restored data.
    if res.is_err() && res_tolerated.is_err() {
        client.verify_data_with_ref_store();
    } else {
        client
            .verify_data_with_given_ref_store(&origin_ref_store, None, &RequestOptions::default())
            .unwrap();
    }
    cluster.stop();
    oss.shutdown();
}

fn write_simple_data(cluster: &ServerCluster, keyspace: u32) {
    let mut client = cluster.new_client_opt(ClusterClientOptions {
        with_lock_resolver: false,
        txn_file_max_chunk_size: Some(102400),
        ..Default::default()
    });
    let i_to_key = gen_keyspace_key(keyspace);
    for i in 0..16 {
        client.put_kv(i..i + 1, &i_to_key, i_to_val(LONG_DATA_LEN));
    }
    let region = cluster.get_pd_client().get_region(&i_to_key(0)).unwrap();
    cluster.flush_memtable(region.id).unwrap();
    cluster.wait_for_memtable_flushed(region.id, Duration::from_secs(10));
    client.split(&i_to_key(1024));
    client.put_kv(16..2048, &i_to_key, i_to_val(BASIC_DATA_LEN));
    client.split(&i_to_key(2048));
    client.put_kv(2048..4196, &i_to_key, i_to_val(BASIC_DATA_LEN));
    let region = cluster.get_pd_client().get_region(&i_to_key(2049)).unwrap();
    cluster.flush_memtable(region.id).unwrap();
    cluster.wait_for_memtable_flushed(region.id, Duration::from_secs(10));
    let handle = Handle::current();
    let mut muts = vec![];
    for i in 4196..8120 {
        let mut m = Mutation::default();
        m.set_key(i_to_key(i).to_vec());
        m.set_value(i_to_val(BASIC_DATA_LEN)(0));
        m.set_op(kvproto::kvrpcpb::Op::Put);
        muts.push(m);
    }
    let chunks = handle
        .block_on(TxnMutations::build(
            muts,
            vec![],
            TxnWriteMethod::FileBased,
            client.txn_file_helper(),
        ))
        .unwrap();
    let start_ts = client.get_ts();
    client
        .kv_prewrite(chunks.primary(), None, chunks.clone(), start_ts)
        .unwrap();
    client
        .kv_commit(chunks, start_ts, client.get_ts(), false)
        .unwrap();
    request_major_compaction(&runtime(), &cluster.get_pd_client(), keyspace);
    // Wait the compaction finish to generate blob files...
    std::thread::sleep(Duration::from_secs(10));

    // Put something to memtable.
    client.put_kv(8120..8192, &i_to_key, i_to_val(BASIC_DATA_LEN));
}

fn write_batch_keyspace_data(cluster: &ServerCluster, keyspace: u32, value_len: usize) {
    let mut client = cluster.new_client();
    let i_to_key = gen_keyspace_key(keyspace);
    client.put_kv(0..16, &i_to_key, i_to_val(value_len));
    let region = cluster.get_pd_client().get_region(&i_to_key(0)).unwrap();
    cluster.flush_memtable(region.id).unwrap();
    cluster.wait_for_memtable_flushed(region.id, Duration::from_secs(10));
    client.put_kv(16..32, &i_to_key, i_to_val(value_len));
}

#[fixture]
fn runtime() -> Runtime {
    tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .unwrap()
}

struct TestDfs {
    _temp_dir: TempDir,
    oss: ObjectStorageService,
    cfg: DFSConfig,
}

impl TestDfs {
    fn s3fs(&self) -> S3Fs {
        self.prefixed_s3fs("")
    }

    fn prefixed_s3fs(&self, prefix: &str) -> S3Fs {
        S3Fs::new(
            format!("{}{}", self.cfg.prefix.clone(), prefix),
            self.cfg.s3_endpoint.clone(),
            self.cfg.s3_key_id.clone(),
            self.cfg.s3_secret_key.clone(),
            self.cfg.s3_region.clone(),
            self.cfg.s3_bucket.clone(),
            self.cfg.conn_options.clone(),
            self.cfg.read_only,
        )
    }
}

#[fixture]
fn dfs() -> TestDfs {
    let (temp_dir, oss, cfg) = prepare_dfs(&format!("test_{}", rand::random::<u64>()));
    TestDfs {
        _temp_dir: temp_dir,
        oss,
        cfg,
    }
}

#[rstest]
fn test_restore_packed_backup(
    #[values(BackupType::Lightweight, BackupType::Full)] backup_type: BackupType,
    #[values(1, 2)] target_keyspace: u32,
    #[values(true)] offline_pack: bool,
    #[values(true, false)] copy_to_elsewhere: bool,
    runtime: Runtime,
    dfs: TestDfs,
) {
    run_test_restore_packed_backup(
        backup_type,
        target_keyspace,
        offline_pack,
        copy_to_elsewhere,
        false,
        runtime,
        dfs,
    );
}

#[rstest]
fn test_batch_pack_backup_with_legacy_encryption_e2e(runtime: Runtime, mut dfs: TestDfs) {
    const SELECTED_KEYSPACES: [u32; 2] = [1, 4];
    const EMPTY_KEYSPACE: u32 = 2;
    const TOMBSTONE_KEYSPACE: u32 = 6;
    const UNSELECTED_KEYSPACE: u32 = 5;
    const PACK_ID: &str = "20260718T123045.123456789Z-000000000000002a";

    let runtime_guard = runtime.enter();
    let security_config = new_security_config();
    let pd = PdWrapper::new_test(1, &security_config, None);
    let mut source_cluster =
        ServerClusterBuilder::new(alloc_node_id_vec(NODES_COUNT), |_, conf| {
            conf.dfs = dfs.cfg.clone();
            conf.rfengine.target_file_size = ReadableSize::mb(512);
            conf.rfengine.wal_chunk_target_file_size = ReadableSize::mb(64);
            conf.rfengine.lightweight_backup = true;
            conf.raft_store.enable_inner_key_offset = true;
            conf.security = security_config.clone();
        })
        .pd(pd)
        .build();
    let mut worker_options = TikvWorkerOptions::default();
    worker_options.kv_target_file_size = ReadableSize::mb(1);
    source_cluster.start_tikv_workers(alloc_node_id_vec(1), worker_options);
    source_cluster.wait_region_replicated(&[], 3);

    for keyspace_id in SELECTED_KEYSPACES
        .iter()
        .copied()
        .chain(std::iter::once(EMPTY_KEYSPACE))
        .chain(std::iter::once(TOMBSTONE_KEYSPACE))
        .chain(std::iter::once(UNSELECTED_KEYSPACE))
    {
        create_keyspace_meta(&source_cluster, keyspace_id, &runtime);
        source_cluster
            .get_pd_client()
            .set_keyspace_encryption(
                keyspace_id,
                TestEncryptionMode::Legacy.keyspace_encryption_config(),
            )
            .unwrap();
    }
    let mut source_client = source_cluster.new_client();
    for keyspace_id in SELECTED_KEYSPACES
        .iter()
        .copied()
        .chain(std::iter::once(TOMBSTONE_KEYSPACE))
        .chain(std::iter::once(UNSELECTED_KEYSPACE))
    {
        source_client.split_keyspace(keyspace_id);
    }
    write_batch_keyspace_data(&source_cluster, SELECTED_KEYSPACES[0], BASIC_DATA_LEN);
    write_batch_keyspace_data(&source_cluster, SELECTED_KEYSPACES[1], IMPORT_DATA_LEN);
    write_batch_keyspace_data(&source_cluster, TOMBSTONE_KEYSPACE, LONG_DATA_LEN);
    write_batch_keyspace_data(&source_cluster, UNSELECTED_KEYSPACE, PRE_BACKUP_DATA_LEN);
    let expected_data = source_client.dump_ref_store();

    // Produce the input through the real backup path, including PD keyspace
    // metadata used by offline regexp selection.
    let backup_name = generate_backup_name();
    let pd_meta_provider = BatchPackPdMetaProvider {
        cluster_id: source_cluster.get_pd_client().get_cluster_id().unwrap(),
        keyspaces: vec![
            (
                1,
                KeyspaceState::Enabled,
                batch_pack_keyspace_config("tenant-a", "project-a", Some("4660")),
            ),
            (
                EMPTY_KEYSPACE,
                KeyspaceState::Enabled,
                batch_pack_keyspace_config("tenant-a", "project-a", Some("4661")),
            ),
            (
                TOMBSTONE_KEYSPACE,
                KeyspaceState::Tombstone,
                batch_pack_keyspace_config("tenant-a", "project-a", Some("4662")),
            ),
            (
                4,
                KeyspaceState::Enabled,
                batch_pack_keyspace_config("tenant-a", "project-a", None),
            ),
            (
                UNSELECTED_KEYSPACE,
                KeyspaceState::Enabled,
                batch_pack_keyspace_config("tenant-b", "project-a", Some("4663")),
            ),
        ],
    };
    let backup_config = backup::BackupConfig {
        dfs: dfs.cfg.clone(),
        ..Default::default()
    };
    backup::backup_cluster_with_ts_and_pd_meta_provider(
        backup_config,
        BackupType::Lightweight,
        backup_name.clone(),
        source_cluster.get_pd_client().as_ref(),
        source_client.get_ts().into_inner(),
        None,
        Some(&pd_meta_provider),
    )
    .expect("backup batch-pack source cluster");
    source_cluster.stop();
    drop(runtime_guard);

    // Exercise the same config-driven regexp entrypoint used by cse-ctl.
    let pack_work_dir = TempDir::new().unwrap();
    let pack_config = PackConfig {
        dfs: dfs.cfg.clone(),
        data_dir: Some(pack_work_dir.path().to_owned()),
        backup_name: backup_name.clone(),
        keyspace_select: PackKeyspaceSelectorConfig {
            tenant_id_like: Some("^tenant-a$".to_owned()),
            project_id_like: Some("^project-a$".to_owned()),
            name_like: Some(r"^ks[12456]$".to_owned()),
            ..Default::default()
        },
        offline: true,
        security: security_config.clone(),
        use_id: Some(PACK_ID.to_owned()),
        ..Default::default()
    };
    let packed = pack_backups_with_cfg(Arc::new(NoopReporter), pack_config.clone())
        .expect("batch pack selected keyspaces");
    assert!(packed.skipped_keyspaces.is_empty());
    assert_eq!(packed.empty_keyspaces, vec!["ks2"]);
    let batch_prefix = packed.batch_prefix;
    let mut packed = packed.keyspaces;
    assert_eq!(
        packed
            .iter()
            .map(|meta| (
                meta.packed_content.get_keyspace_id(),
                meta.packed_content.get_keyspace_name()
            ))
            .collect::<Vec<_>>(),
        vec![(1, "ks1"), (4, "ks4")]
    );
    assert!(batch_prefix.ends_with('/'));
    let batch_meta_prefix = format!("{batch_prefix}meta/");
    assert_eq!(
        packed
            .iter()
            .map(|meta| meta.copyable_path.as_str())
            .collect::<Vec<_>>(),
        vec![
            format!("{batch_meta_prefix}4660_ks1.meta"),
            format!("{batch_meta_prefix}_ks4.meta"),
        ]
    );
    let storage_prefix = format!("{}/", dfs.cfg.s3_bucket);
    let batch_object_prefix = batch_prefix.strip_prefix(&storage_prefix).unwrap();
    let dfs_prefix = format!("{}/", dfs.cfg.prefix.trim_matches('/'));
    let batch_relative_prefix = batch_object_prefix.strip_prefix(&dfs_prefix).unwrap();

    // Remove one real manifest and add a similarly named object outside
    // `meta/`. Resume must skip ks1, ignore the decoy, and repack only ks4.
    let s3fs = dfs.s3fs();
    let missing_meta_key = packed[1]
        .copyable_path
        .strip_prefix(&storage_prefix)
        .unwrap()
        .to_owned();
    s3fs.get_runtime()
        .block_on(s3fs.delete_object(missing_meta_key.clone(), missing_meta_key))
        .unwrap();
    let decoy_key = format!("{batch_object_prefix}new_tables/_ks4.meta");
    s3fs.get_runtime()
        .block_on(s3fs.put_object(decoy_key.clone(), Bytes::new(), decoy_key))
        .unwrap();

    let resume_work_dir = TempDir::new().unwrap();
    let mut resume_config = pack_config.clone();
    resume_config.data_dir = Some(resume_work_dir.path().to_owned());
    let resumed = pack_backups_with_cfg(Arc::new(NoopReporter), resume_config.clone())
        .expect("resume partially completed batch pack");
    assert_eq!(resumed.batch_prefix, batch_prefix);
    assert_eq!(resumed.skipped_keyspaces, vec!["ks1"]);
    assert_eq!(resumed.empty_keyspaces, vec!["ks2"]);
    assert_eq!(resumed.keyspaces.len(), 1);
    assert_eq!(resumed.keyspaces[0].packed_content.get_keyspace_id(), 4);
    assert_eq!(resumed.keyspaces[0].copyable_path, packed[1].copyable_path);
    packed[1] = resumed.keyspaces.into_iter().next().unwrap();

    let completed = pack_backups_with_cfg(Arc::new(NoopReporter), resume_config)
        .expect("resume fully completed batch pack");
    assert_eq!(completed.batch_prefix, batch_prefix);
    assert!(completed.keyspaces.is_empty());
    assert_eq!(completed.skipped_keyspaces, vec!["ks1", "ks4"]);
    assert_eq!(completed.empty_keyspaces, vec!["ks2"]);

    let batch_objects = Dfs::list_objects(&dfs.s3fs(), "", Some(batch_relative_prefix), None)
        .unwrap()
        .0;
    let batch_meta_object_prefix = format!("{batch_object_prefix}meta/");
    assert_eq!(
        batch_objects
            .iter()
            .filter(|object| object.key.starts_with(&batch_meta_object_prefix))
            .count(),
        SELECTED_KEYSPACES.len()
    );
    let batch_new_tables_object_prefix = format!("{batch_object_prefix}new_tables/");
    assert!(
        batch_objects
            .iter()
            .any(|object| object.key.starts_with(&batch_new_tables_object_prefix))
    );
    for meta in &packed {
        assert!(meta.packed_content.get_shards().iter().any(|shard| {
            shard.has_snapshot()
                && shard
                    .get_snapshot()
                    .get_properties()
                    .get_keys()
                    .iter()
                    .any(|key| key == ENCRYPTION_KEY)
        }));
    }

    // Restore each manifest in an independent cluster and DFS prefix so neither
    // manifest can rely on files or state left by the other one.
    let runtime_guard = runtime.enter();
    for packed_meta in &packed {
        let keyspace_id = packed_meta.packed_content.get_keyspace_id();
        let restore_prefix = format!("/batch-pack-restore-{keyspace_id}");
        let restore_dfs = Arc::new(dfs.prefixed_s3fs(&restore_prefix));
        let restore_pd = PdWrapper::new_test(1, &security_config, None);
        let mut restore_cluster =
            ServerClusterBuilder::new(alloc_node_id_vec(NODES_COUNT), |_, conf| {
                conf.dfs = dfs.cfg.clone();
                conf.dfs.prefix = format!("{}{}", conf.dfs.prefix, restore_prefix);
                conf.rfengine.target_file_size = ReadableSize::mb(512);
                conf.rfengine.wal_chunk_target_file_size = ReadableSize::mb(64);
                conf.rfengine.lightweight_backup = true;
                conf.raft_store.enable_inner_key_offset = true;
                conf.security = security_config.clone();
            })
            .pd(restore_pd)
            .build();
        restore_cluster.wait_region_replicated(&[], 3);
        for candidate_id in SELECTED_KEYSPACES
            .iter()
            .copied()
            .chain(std::iter::once(TOMBSTONE_KEYSPACE))
            .chain(std::iter::once(UNSELECTED_KEYSPACE))
        {
            create_keyspace_meta(&restore_cluster, candidate_id, &runtime);
        }
        let mut restore_client = restore_cluster.new_client();
        for candidate_id in SELECTED_KEYSPACES
            .iter()
            .copied()
            .chain(std::iter::once(TOMBSTONE_KEYSPACE))
            .chain(std::iter::once(UNSELECTED_KEYSPACE))
        {
            restore_client.split_keyspace(candidate_id);
        }

        let env = runtime
            .block_on(MigratePackEnv::load_exotic(
                restore_dfs.clone(),
                &packed_meta.copyable_path,
            ))
            .unwrap();
        assert_eq!(env.get_packed_backup().get_keyspace_id(), keyspace_id);
        let unpacked_path = runtime
            .block_on(
                UnpackRun::new(
                    env,
                    restore_cluster.get_pure_pd_client(),
                    Arc::new(NoopReporter),
                )
                .execute(),
            )
            .unwrap();
        restore_keyspace::restore_keyspace(
            keyspace_id,
            keyspace_id,
            &unpacked_path,
            None,
            restore_dfs.clone(),
            RestoreConfig {
                tolerate_err: 0,
                timeout_restore_snapshot: ReadableDuration::secs(20),
                restore_packed_backup: true,
                security: security_config.clone(),
                ..Default::default()
            },
            restore_cluster.get_pd_client(),
            None,
            &runtime,
            None,
            None,
            Arc::new(DummyStepReporter::default()),
            None,
            None,
            None,
        )
        .unwrap();

        let mut txn_client = runtime.block_on(restore_cluster.new_txn_client());
        let empty_data = RefStore::default();
        for candidate_id in SELECTED_KEYSPACES
            .iter()
            .copied()
            .chain(std::iter::once(TOMBSTONE_KEYSPACE))
            .chain(std::iter::once(UNSELECTED_KEYSPACE))
        {
            let (start, end) = ApiV2::get_keyspace_range_by_id(candidate_id);
            let expected = if candidate_id == keyspace_id {
                &expected_data
            } else {
                &empty_data
            };
            let count = runtime
                .block_on(
                    txn_client
                        .verify_data_by_scan(expected, Some((start.as_slice(), end.as_slice()))),
                )
                .unwrap();
            assert_eq!(count, usize::from(candidate_id == keyspace_id) * 32);
        }
        restore_cluster.stop();
    }
    drop(runtime_guard);
    dfs.oss.shutdown();
}

#[rstest]
fn test_restore_packed_backup_with_cmek(runtime: Runtime, dfs: TestDfs) {
    run_test_restore_packed_backup(BackupType::Lightweight, 2, true, false, true, runtime, dfs);
}

fn run_test_restore_packed_backup(
    backup_type: BackupType,
    target_keyspace: u32,
    offline_pack: bool,
    copy_to_elsewhere: bool,
    enable_cmek: bool,
    runtime: Runtime,
    mut dfs: TestDfs,
) {
    use uuid::Uuid;

    info!("Running case test_restore_packed_backup";
        "backup_type" => ?backup_type,
        "target_keyspace" => target_keyspace,
        "offline_pack" => offline_pack,
        "copied_to_elsewhere" => copy_to_elsewhere,
        "enable_cmek" => enable_cmek,
    );
    const KEYSPACE_ID: u32 = 1;

    let _g = runtime.enter();

    //
    let mut s3fs = Arc::new(dfs.s3fs());
    let tmpfs =
        Arc::new(dfs.prefixed_s3fs(&format!("/packed-backup/flush_temp/{}", Uuid::new_v4())));
    let security_conf = if enable_cmek {
        new_security_config()
    } else {
        SecurityConfig::default()
    };

    let pd = PdWrapper::new_test(1, &security_conf, None);
    let mut cluster = ServerClusterBuilder::new(alloc_node_id_vec(NODES_COUNT), |_, conf| {
        conf.dfs = dfs.cfg.clone();
        conf.rfengine.target_file_size = ReadableSize::mb(512); // To prevent WAL to compact.
        conf.rfengine.wal_chunk_target_file_size = ReadableSize::mb(64);
        conf.rfengine.lightweight_backup = true;
        conf.raft_store.enable_inner_key_offset = true;
        conf.security = security_conf.clone();
        conf.kvengine
            .per_keyspace_configs
            .push(KvEnginePerKeyspaceConfig {
                keyspace: KEYSPACE_ID,
                enable_blob: !enable_cmek,
                ..Default::default()
            })
    })
    .pd(pd)
    .build();
    let mut opt = TikvWorkerOptions::default();
    opt.kv_target_file_size = ReadableSize::mb(1);
    cluster.start_tikv_workers(alloc_node_id_vec(1), opt);
    cluster.wait_region_replicated(&[], 3);
    let mut client = cluster.new_client();
    create_keyspace_meta(&cluster, KEYSPACE_ID, &runtime);
    if target_keyspace != KEYSPACE_ID {
        create_keyspace_meta(&cluster, target_keyspace, &runtime);
    }
    if enable_cmek {
        enable_test_cmek(cluster.get_pd_client(), KEYSPACE_ID);
    }
    client.split_keyspace(KEYSPACE_ID);
    client.split_keyspace(target_keyspace);

    write_simple_data(&cluster, KEYSPACE_ID);
    let mut ref_store = client.dump_ref_store();
    if target_keyspace != KEYSPACE_ID {
        write_batch_keyspace_data(&cluster, target_keyspace, BASIC_DATA_LEN);
    }

    let backup_ts = client.get_ts().into_inner();
    let backup_config = backup::BackupConfig {
        dfs: dfs.cfg.clone(),
        skip_keyspace_meta: true,
        ..Default::default()
    };
    let (path, backup_meta) = backup::backup_cluster_with_ts(
        backup_config,
        backup_type,
        "".to_owned(),
        cluster.get_pd_client().as_ref(),
        backup_ts,
        None,
    )
    .expect("backup::backup_cluster");
    client.del_kv(0..8192, i_to_key);

    let work_dir = TempDir::new().unwrap();

    let pd_client = if offline_pack {
        cluster.stop();
        Arc::new(
            runtime
                .block_on(OfflinePd::new(
                    backup_meta.cluster_id,
                    backup_meta.keyspace_meta.clone(),
                ))
                .unwrap(),
        ) as Arc<_>
    } else {
        cluster.get_pure_pd_client()
    };
    let mut keyspace_meta = KeyspaceMeta::default();
    keyspace_meta.id = KEYSPACE_ID;
    keyspace_meta.name = format!("ks{}", KEYSPACE_ID);
    let mut keyspace_metas = vec![keyspace_meta];
    if target_keyspace != KEYSPACE_ID {
        let mut target_meta = KeyspaceMeta::default();
        target_meta.id = target_keyspace;
        target_meta.name = format!("ks{target_keyspace}");
        keyspace_metas.push(target_meta);
    }
    let expected_packed_keyspaces = keyspace_metas.len();
    let mut ctx = PackContext::create_from_env_for_keyspaces(
        PackEnv {
            pd_client,
            offline: offline_pack,
            dfs: s3fs.clone(),
            tmpfs: tmpfs.clone(),
            work_path: work_dir.path().to_owned(),
            restore_conf: Default::default(),
            _temp_dir: None,
            reporter: Arc::new(DummyStepReporter {}),
        },
        backup_meta,
        None,
        keyspace_metas,
    )
    .unwrap();
    let mut packed = runtime.block_on(ctx.execute_batch(&path)).unwrap();
    assert_eq!(packed.len(), expected_packed_keyspaces);
    let source_index = packed
        .iter()
        .position(|(_, meta)| meta.keyspace_id == KEYSPACE_ID)
        .unwrap();
    let (mut packed_path, _) = packed.swap_remove(source_index);
    if target_keyspace != KEYSPACE_ID {
        // Verify that the second manifest was built from the reset keyspace
        // state instead of relabeling the first keyspace's shards.
        let target_meta = &packed[0].1;
        assert_eq!(target_meta.keyspace_id, target_keyspace);
        assert!(!target_meta.get_shards().is_empty());
        assert!(target_meta.get_shards().iter().any(|shard| {
            let snapshot = shard.get_snapshot();
            !snapshot.get_l0_creates().is_empty()
                || !snapshot.get_table_creates().is_empty()
                || !snapshot.get_blob_creates().is_empty()
        }));
        let (target_start, target_end) = ApiV2::get_keyspace_range_by_id(target_keyspace);
        for shard in target_meta.get_shards() {
            assert!(shard.has_snapshot());
            let snapshot = shard.get_snapshot();
            assert!(target_start.as_slice() <= snapshot.get_outer_start());
            assert!(snapshot.get_outer_end() <= target_end.as_slice());
        }
    }
    // flush all shards
    for node in cluster.get_nodes() {
        futures::executor::block_on(cluster.get_rfengine(node).upload_wal_chunk());
    }
    cluster.stop();

    let new_files = ctx.overlay_fs().modified_files();
    if new_files.is_empty() {
        warn!("no new file was flushed by this `pack` call. Maybe background flush triggered?");
    }
    for (ty, id) in new_files {
        // Make sure the new flushed file not directly put to the upstream cluster's.
        let exists = runtime
            .block_on(s3fs.exists(id, Options::default().with_type(ty)))
            .unwrap();
        assert!(!exists, "conflicting file found {}:{}", ty, id);
    }

    if copy_to_elsewhere {
        let s3fs_mid = Arc::new(dfs.prefixed_s3fs("/mid"));
        let copy_env = runtime
            .block_on(MigratePackEnv::load_exotic(s3fs_mid.clone(), &packed_path))
            .unwrap();
        let mut run = CopyPackedRun::new(copy_env, "/the-land-between", Arc::new(NoopReporter));
        let copied = runtime.block_on(run.execute()).unwrap();
        packed_path = copied.new_exotic_path;
    }

    // move to another cluster.
    let s3fs_mkii = dfs.prefixed_s3fs("/mkii");
    cluster = ServerCluster::new(
        alloc_node_id_vec(NODES_COUNT),
        |_, conf: &mut TikvConfig| {
            conf.dfs = dfs.cfg.clone();
            conf.dfs.prefix = format!("{}/mkii", conf.dfs.prefix);
            conf.rfengine.target_file_size = ReadableSize::mb(512); // To prevent WAL to compact.
            conf.rfengine.wal_chunk_target_file_size = ReadableSize::mb(64);
            conf.rfengine.lightweight_backup = true;
            conf.raft_store.enable_inner_key_offset = true;
            conf.security = security_conf.clone();
        },
    );
    cluster.wait_region_replicated(&[], 3);
    client = cluster.new_client();
    create_keyspace_meta(&cluster, KEYSPACE_ID, &runtime);
    if target_keyspace != KEYSPACE_ID {
        create_keyspace_meta(&cluster, target_keyspace, &runtime);
    }
    client.split_keyspace(KEYSPACE_ID);
    client.split_keyspace(target_keyspace);
    s3fs = Arc::new(s3fs_mkii);

    let env = runtime
        .block_on(MigratePackEnv::load_exotic(s3fs.clone(), &packed_path))
        .unwrap();
    let packed_path = runtime
        .block_on(
            UnpackRun::new(env, cluster.get_pure_pd_client(), Arc::new(NoopReporter)).execute(),
        )
        .unwrap();

    restore_keyspace::restore_keyspace(
        KEYSPACE_ID,
        target_keyspace,
        &packed_path,
        None,
        s3fs.clone(),
        RestoreConfig {
            tolerate_err: 0,
            timeout_restore_snapshot: ReadableDuration::secs(20),
            restore_packed_backup: true,
            ..Default::default()
        },
        cluster.get_pd_client(),
        None,
        &runtime,
        None,
        None,
        Arc::new(DummyStepReporter::default()),
        None,
        None,
        None,
    )
    .unwrap();

    if target_keyspace != KEYSPACE_ID {
        ref_store.rewrite_keyspace_prefix(target_keyspace);
    }
    client
        .verify_data_with_given_ref_store(&ref_store, None, &Default::default())
        .unwrap();
    if enable_cmek {
        assert_test_cmek(cluster.get_pd_client().as_ref(), target_keyspace);
    }
    cluster.stop();
    dfs.oss.shutdown()
}

// Stop random node when `node_id` is `None`.
fn stop_node(
    cluster: &mut ServerCluster,
    force: bool,
    store_tombstone: bool,
    node_id: Option<u16>,
) -> u16 {
    let failed_node_id = node_id.unwrap_or_else(|| {
        let node_ids = cluster.get_nodes();
        let mut rng = rand::thread_rng();
        *node_ids.choose(&mut rng).unwrap()
    });
    let store_id = cluster.get_store_id(failed_node_id);

    cluster.stop_node_force(failed_node_id, force);
    if store_tombstone {
        let mut store = cluster.get_pd_client().get_store(store_id).unwrap();
        store.state = metapb::StoreState::Tombstone;
        cluster.get_pd_client().put_store(store).unwrap();
    }
    info!("node stopped"; "node_id" => failed_node_id, "store_id" => store_id, "tombstone" => store_tombstone);

    failed_node_id
}

fn i_to_key(i: usize) -> Vec<u8> {
    format!("tkey_{:08}", i).into_bytes()
}

fn random_val() -> Vec<u8> {
    let mut bytes = [0u8; RANDOM_VALUE_LEN];
    rand::thread_rng().fill(&mut bytes);
    bytes.to_vec()
}

// Generate `i_to_val` by specifying expected length of value, to make it easier
// to know where the data is written.
// `expected_len` must be > 72
// `expected_len` = 64(random_val) + i(8) + padding
fn i_to_val(expected_len: usize) -> impl Fn(usize) -> Vec<u8> {
    assert!(
        expected_len > 8 + RANDOM_VALUE_LEN,
        "expected_len: {} is not larger than 72",
        expected_len
    );
    move |i: usize| -> Vec<u8> {
        let mut val = format!("{:08}", i).into_bytes();
        let mut padding = vec![b'0'; expected_len - 8 - RANDOM_VALUE_LEN];
        val.append(&mut padding);
        val.append(&mut random_val());
        val
    }
}

fn gen_keyspace_key(keyspace_id: u32) -> impl Fn(usize) -> Vec<u8> {
    move |i: usize| -> Vec<u8> {
        let mut key = ApiV2::get_keyspace_prefix_by_id(keyspace_id);
        key.extend(i_to_key(i));
        key
    }
}

// Add learners to all stores with no peer of keyspace regions.
// TODO: add to `test_cloud_server` for reuse.
fn add_learners(cluster: &mut ServerCluster, start: &[u8], end: &[u8]) {
    let pd_client = cluster.get_pd_client();
    let mut client = cluster.new_client();
    let stores = cluster.get_stores();

    client.clear_region_cache();

    let mut next_key = start.to_owned();
    while next_key.as_slice() < end {
        let region = client.get_region_by_key(&next_key);
        next_key = region.raw_end().to_owned();

        let learner_stores = stores
            .iter()
            .filter(|&&store_id| region.peers.iter().all(|peer| peer.store_id != store_id))
            .collect::<Vec<_>>();
        for &store_id in learner_stores {
            let learner_peer = new_learner_peer(store_id, pd_client.alloc_id().unwrap());
            pd_client.must_add_peer(region.id, learner_peer);
        }
    }
}

fn check_learners_impl(
    cluster: &ServerCluster,
    start: &[u8],
    end: &[u8],
    min_count: usize,
) -> Vec<test_cloud_server::util::RawRegion> {
    let mut client = cluster.new_client();

    let mut res = vec![];
    let mut next_key = start.to_owned();
    while next_key.as_slice() < end {
        let region = client.get_region_by_key(&next_key);
        next_key = region.raw_end().to_owned();

        let learner_cnt = region
            .peers
            .iter()
            .filter(|peer| peer.get_role() == metapb::PeerRole::Learner)
            .count();
        debug!(
            "check region for learner: {:?}, count: {}",
            region, learner_cnt
        );
        if learner_cnt < min_count {
            res.push(region);
        }
    }
    res
}

fn check_learners(
    cluster: &ServerCluster,
    start: &[u8],
    end: &[u8],
    min_count: usize,
    timeout_seconds: usize,
) {
    let ok = try_wait(
        || check_learners_impl(cluster, start, end, min_count).is_empty(),
        timeout_seconds,
    );
    assert!(
        ok,
        "{:?}",
        check_learners_impl(cluster, start, end, min_count)
    );
}

fn generate_backup_name() -> String {
    static BACKUP_ID: AtomicUsize = AtomicUsize::new(0);
    format!("{:04}", BACKUP_ID.fetch_add(1, Ordering::Relaxed))
}

fn wait_all_dfs_workers_healthy(cluster: &ServerCluster, msg: &str) {
    must_wait(
        || {
            cluster
                .get_nodes()
                .into_iter()
                .all(|node_id| cluster.get_rfengine(node_id).is_dfs_worker_healthy())
        },
        30,
        || msg.to_string(),
    );
}
