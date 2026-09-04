// Copyright 2025 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    path::{Path, PathBuf},
    process::Command,
    time::Duration,
};

use kvengine::{
    Engine, WRITE_CF, WRITE_CF_BOTTOM_LEVEL, metrics::PREPARE_COUNTER_VEC,
    table::tiny_meta::MetaPackReader,
};
use pd_client::PdClient;
use test_cloud_server::{ServerCluster, ServerClusterBuilder, alloc_node_id, must_wait};
use tikv::config::TikvConfig;
use tikv_util::codec::bytes::encode_bytes;

use super::ingest::{KEYSPACE_ID, ingest_sst, prepare_sst_data, verify_data, write_sst};
use crate::{i_to_key, i_to_val};

fn meta_pack_path(cluster: &ServerCluster, node_id: u16) -> PathBuf {
    Path::new(&cluster.get_node_config(node_id).storage.data_dir).join("metas.pack")
}

fn enable_meta_pack(_: u16, config: &mut TikvConfig) {
    config.kvengine.meta_pack.enabled = true;
}

fn write_and_flush(cluster: &ServerCluster, keys: std::ops::Range<usize>) {
    let mut client = cluster.new_client();
    client.put_kv(keys.clone(), i_to_key, i_to_val);
    client.verify_data_with_ref_store();

    let region = cluster
        .get_pd_client()
        .get_region(&encode_bytes(&i_to_key(keys.start)))
        .unwrap();
    cluster.flush_memtable(region.id).unwrap();
    assert!(cluster.wait_for_memtable_flushed(region.id, Duration::from_secs(10)));
}

fn shard_file_state(engine: &Engine) -> Vec<(u64, u64, Vec<u64>, Vec<u64>)> {
    let mut state = engine
        .get_all_shard_id_vers()
        .into_iter()
        .map(|id_ver| {
            let shard = engine.get_shard_with_ver(id_ver.id, id_ver.ver).unwrap();
            let (mut local, mut ia) = shard.get_local_sst_files();
            local.sort_unstable();
            ia.sort_unstable();
            (id_ver.id, id_ver.ver, local, ia)
        })
        .collect::<Vec<_>>();
    state.sort_unstable_by_key(|entry| (entry.0, entry.1));
    state
}

fn run_current_test_in_child(test_name: &str, child_env: &str) -> Option<String> {
    if std::env::var_os(child_env).is_some() {
        return None;
    }
    let output = Command::new(std::env::current_exe().unwrap())
        .arg(test_name)
        .arg("--nocapture")
        .env(child_env, "1")
        .output()
        .unwrap();
    let logs = format!(
        "{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(output.status.success(), "unexpected child output: {}", logs);
    Some(logs)
}

#[test]
fn test_meta_pack_disabled_does_not_create_pack() {
    const CHILD_ENV: &str = "TIKV_META_PACK_DISABLED_LOG_CHILD";
    if let Some(logs) =
        run_current_test_in_child("test_meta_pack_disabled_does_not_create_pack", CHILD_ENV)
    {
        assert_eq!(logs.matches("MetaPacker startup outcome").count(), 1);
        assert!(
            logs.contains("outcome: disabled"),
            "unexpected child output: {}",
            logs
        );
        return;
    }
    test_util::init_log_for_test();
    let node_id = alloc_node_id();
    let mut cluster = ServerCluster::new(vec![node_id], |_, _| {});

    write_and_flush(&cluster, 0..32);
    assert!(!meta_pack_path(&cluster, node_id).exists());

    cluster.stop();
}

#[test]
fn test_meta_pack_enabled_creates_readable_pack_after_activity() {
    test_util::init_log_for_test();
    let node_id = alloc_node_id();
    let mut cluster = ServerCluster::new(vec![node_id], enable_meta_pack);
    let pack_path = meta_pack_path(&cluster, node_id);

    write_and_flush(&cluster, 0..32);
    cluster.stop();

    assert!(pack_path.is_file());
    MetaPackReader::open(&pack_path, false).unwrap();
}

#[test]
fn test_meta_pack_warm_restart_preserves_shard_file_state() {
    test_util::init_log_for_test();
    let node_id = alloc_node_id();
    let mut cluster = ServerClusterBuilder::new(vec![node_id], enable_meta_pack)
        .pd_server_cnt(1)
        .tikv_worker_cnt(1)
        .build_ext();
    let pack_path = meta_pack_path(&cluster, node_id);

    let data = prepare_sst_data(0, 100, 0);
    {
        let mut client = cluster.new_client();
        client.split_keyspace(KEYSPACE_ID);
    }
    cluster.wait_region_replicated(&data[0].0, 1);
    let sst = write_sst(&cluster, &data, 200);
    ingest_sst(&cluster, &[node_id], &sst, &data[0].0);
    verify_data(&mut cluster.new_client(), &data);

    let region = cluster.get_pd_client().get_region(&data[0].0).unwrap();
    must_wait(
        || {
            let engine = cluster.get_kvengine(node_id);
            let levels = engine.get_cf_levels_files(region.id, WRITE_CF);
            !levels[WRITE_CF_BOTTOM_LEVEL as usize].is_empty()
                && levels[..WRITE_CF_BOTTOM_LEVEL as usize]
                    .iter()
                    .all(Vec::is_empty)
                && engine.is_shard_compacting(region.id) == Some(false)
        },
        10,
        || "non-overlapping ingest did not produce a quiescent bottom-level SST".to_owned(),
    );
    let before = shard_file_state(&cluster.get_kvengine(node_id));
    cluster.stop_node(node_id);

    let pack_reader = MetaPackReader::open(&pack_path, false).unwrap();
    let packed_file_count = before
        .iter()
        .flat_map(|(_, _, local, ia)| local.iter().chain(ia))
        .filter(|file_id| pack_reader.get(**file_id).is_some())
        .count();
    // The fixture creates one live bottom-level SST, so restart must prepare it
    // exactly once and consume exactly one packed metadata record.
    assert_eq!(packed_file_count, 1);
    let total_files_before = PREPARE_COUNTER_VEC.total_files.get();
    let tiny_meta_hits_before = PREPARE_COUNTER_VEC.tiny_meta_hit.get();
    let tiny_meta_used_before = PREPARE_COUNTER_VEC.tiny_meta_used.get();

    cluster.start_node(node_id, enable_meta_pack);
    let after = shard_file_state(&cluster.get_kvengine(node_id));
    let prepared_files = PREPARE_COUNTER_VEC.total_files.get() - total_files_before;
    let tiny_meta_hits = PREPARE_COUNTER_VEC.tiny_meta_hit.get() - tiny_meta_hits_before;
    let tiny_meta_used = PREPARE_COUNTER_VEC.tiny_meta_used.get() - tiny_meta_used_before;

    assert_eq!(after, before);
    assert_eq!(prepared_files, 1);
    assert_eq!(tiny_meta_hits, 1);
    assert_eq!(tiny_meta_used, 1);
    println!(
        "MetaPack warm restart metadata reads: prepared_files={prepared_files}, tiny_meta_hits={tiny_meta_hits}, tiny_meta_used={tiny_meta_used}, packed_live_files={packed_file_count}"
    );
    verify_data(&mut cluster.new_client(), &data);
    cluster.stop();
    MetaPackReader::open(&pack_path, false).unwrap();
}

#[test]
fn test_meta_pack_same_data_dir_fails_during_setup_lock() {
    const CHILD_ENV: &str = "TIKV_META_PACK_ROOT_LOCK_CHILD";
    const DATA_DIR_ENV: &str = "TIKV_META_PACK_ROOT_LOCK_DATA_DIR";
    const NODE_ID_ENV: &str = "TIKV_META_PACK_ROOT_LOCK_NODE_ID";
    const SECOND_NODE_ID_ENV: &str = "TIKV_META_PACK_ROOT_LOCK_SECOND_NODE_ID";
    const SNAPSHOT_ENV: &str = "TIKV_META_PACK_ROOT_LOCK_CONFIG_SNAPSHOT";

    if std::env::var_os(CHILD_ENV).is_none() {
        let temp_dir = tempfile::TempDir::new().unwrap();
        let data_dir = temp_dir.path().join("data");
        let snapshot_path = temp_dir.path().join("last_tikv.snapshot");
        let node_id = alloc_node_id();
        let second_node_id = alloc_node_id();
        let output = Command::new(std::env::current_exe().unwrap())
            .arg("test_meta_pack_same_data_dir_fails_during_setup_lock")
            .arg("--nocapture")
            .env(CHILD_ENV, "1")
            .env(DATA_DIR_ENV, &data_dir)
            .env(NODE_ID_ENV, node_id.to_string())
            .env(SECOND_NODE_ID_ENV, second_node_id.to_string())
            .env(SNAPSHOT_ENV, &snapshot_path)
            .output()
            .unwrap();
        assert!(!output.status.success());
        let logs = format!(
            "{}{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        assert!(
            logs.contains("failed, maybe another instance is using this directory"),
            "unexpected child output: {}",
            logs
        );
        assert_eq!(
            std::fs::read(data_dir.join(tikv::config::LAST_CONFIG_FILE)).unwrap(),
            std::fs::read(snapshot_path).unwrap()
        );
        return;
    }

    test_util::init_log_for_test();
    let data_dir = std::env::var(DATA_DIR_ENV).unwrap();
    let node_id = std::env::var(NODE_ID_ENV).unwrap().parse().unwrap();
    let second_node_id = std::env::var(SECOND_NODE_ID_ENV).unwrap().parse().unwrap();
    let mut cluster = ServerCluster::new(vec![node_id], |_, config| {
        enable_meta_pack(0, config);
        config.storage.data_dir.clone_from(&data_dir);
        config.raft_store.raftdb_path = Path::new(&data_dir).join("raft").display().to_string();
        config.rfengine.wal_sync_dir = Path::new(&data_dir).join("wal").display().to_string();
        config.kvengine.extra_dirs = vec![format!("{data_dir}_extra")];
    });
    std::fs::copy(
        Path::new(&data_dir).join(tikv::config::LAST_CONFIG_FILE),
        std::env::var(SNAPSHOT_ENV).unwrap(),
    )
    .unwrap();

    cluster.start_node(second_node_id, |_, config| {
        enable_meta_pack(0, config);
        config.storage.data_dir.clone_from(&data_dir);
        config.raft_store.raftdb_path = Path::new(&data_dir).join("raft").display().to_string();
        config.rfengine.wal_sync_dir = Path::new(&data_dir).join("wal").display().to_string();
        config.kvengine.extra_dirs = vec![format!("{data_dir}_extra")];
        config.kvengine.meta_pack.try_compact_threshold = tikv_util::config::ReadableSize::mb(2);
    });
    cluster.stop();
}

#[test]
fn test_meta_pack_malformed_pack_fails_open_on_restart() {
    const CHILD_ENV: &str = "TIKV_META_PACK_MALFORMED_LOG_CHILD";
    if let Some(logs) = run_current_test_in_child(
        "test_meta_pack_malformed_pack_fails_open_on_restart",
        CHILD_ENV,
    ) {
        assert_eq!(logs.matches("MetaPacker startup outcome").count(), 2);
        assert!(
            logs.contains("outcome: active"),
            "unexpected child output: {}",
            logs
        );
        assert!(
            logs.contains("outcome: skipped_limit"),
            "unexpected child output: {}",
            logs
        );
        return;
    }
    test_util::init_log_for_test();
    let node_id = alloc_node_id();
    let mut cluster = ServerCluster::new(vec![node_id], enable_meta_pack);
    let pack_path = meta_pack_path(&cluster, node_id);

    write_and_flush(&cluster, 0..32);
    let expected = shard_file_state(&cluster.get_kvengine(node_id));
    cluster.stop_node(node_id);
    std::fs::write(&pack_path, vec![0; 1024]).unwrap();
    cluster.start_node(node_id, |_, config| {
        enable_meta_pack(0, config);
        config.kvengine.meta_pack.max_pack_size = tikv_util::config::ReadableSize(64);
        config.kvengine.meta_pack.max_pending_bytes = tikv_util::config::ReadableSize(64);
    });

    assert_eq!(shard_file_state(&cluster.get_kvengine(node_id)), expected);
    cluster.new_client().verify_data_with_ref_store();
    cluster.stop();
}

#[cfg(unix)]
#[test]
fn test_meta_pack_hard_link_fails_open_on_restart() {
    const CHILD_ENV: &str = "TIKV_META_PACK_HARD_LINK_LOG_CHILD";
    if let Some(logs) =
        run_current_test_in_child("test_meta_pack_hard_link_fails_open_on_restart", CHILD_ENV)
    {
        assert_eq!(logs.matches("MetaPacker startup outcome").count(), 2);
        assert!(
            logs.contains("outcome: skipped_unsafe_file"),
            "unexpected child output: {}",
            logs
        );
        return;
    }
    test_util::init_log_for_test();
    let node_id = alloc_node_id();
    let mut cluster = ServerCluster::new(vec![node_id], enable_meta_pack);
    let pack_path = meta_pack_path(&cluster, node_id);
    let hard_link_path = pack_path.with_extension("hard-link");

    write_and_flush(&cluster, 0..32);
    let expected = shard_file_state(&cluster.get_kvengine(node_id));
    cluster.stop_node(node_id);
    std::fs::hard_link(&pack_path, &hard_link_path).unwrap();
    cluster.start_node(node_id, enable_meta_pack);

    assert_eq!(shard_file_state(&cluster.get_kvengine(node_id)), expected);
    cluster.new_client().verify_data_with_ref_store();
    cluster.stop();
    std::fs::remove_file(hard_link_path).unwrap();
}
