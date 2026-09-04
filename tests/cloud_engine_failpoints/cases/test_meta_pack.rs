// Copyright 2025 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    process::{Command, Stdio},
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    thread,
    time::Duration,
};

use kvengine::Engine;
use test_cloud_server::{MajorCompactionTarget, ServerCluster, alloc_node_id};
use tikv::config::TikvConfig;
use tikv_util::config::ReadableSize;

use super::{FailpointGuard, i_to_key, i_to_val};

fn enable_meta_pack(_: u16, config: &mut TikvConfig) {
    config.kvengine.meta_pack.enabled = true;
    config.kvengine.meta_pack.try_compact_threshold = ReadableSize(1);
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

fn run_meta_pack_failure(failpoint: &'static str, exercise_compaction: bool) {
    test_util::init_log_for_test();
    let _failure = FailpointGuard::new().cfg(failpoint, "return");
    let node_id = alloc_node_id();
    let mut cluster = ServerCluster::new(vec![node_id], enable_meta_pack);
    let mut client = cluster.new_client();

    client.put_kv(0..32, i_to_key, i_to_val);
    client.verify_data_with_ref_store();
    if exercise_compaction {
        let region_id = cluster
            .get_kvengine(node_id)
            .get_all_shard_id_vers()
            .into_iter()
            .next()
            .unwrap()
            .id;
        cluster.flush_memtable(region_id).unwrap();
        assert!(cluster.wait_for_memtable_flushed(region_id, Duration::from_secs(10)));
        cluster.request_major_compaction(
            MajorCompactionTarget::Region(region_id),
            false,
            Duration::from_secs(10),
        );
    }

    let expected = shard_file_state(&cluster.get_kvengine(node_id));
    cluster.restart_node(node_id, Duration::ZERO, false, enable_meta_pack);

    assert_eq!(shard_file_state(&cluster.get_kvengine(node_id)), expected);
    cluster.new_client().verify_data_with_ref_store();
    cluster.stop();
}

fn run_meta_pack_failure_in_child(
    test_name: &str,
    child_env: &str,
    expected_outcome: &str,
) -> bool {
    if std::env::var_os(child_env).is_some() {
        return false;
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
    assert_eq!(logs.matches("MetaPacker startup outcome").count(), 2);
    assert!(
        logs.contains(&format!("outcome: {expected_outcome}")),
        "unexpected child output: {}",
        logs
    );
    true
}

#[test]
fn test_meta_pack_open_failure_is_fail_open() {
    const CHILD_ENV: &str = "TIKV_META_PACK_OPEN_FAILURE_LOG_CHILD";
    if run_meta_pack_failure_in_child(
        "test_meta_pack_open_failure_is_fail_open",
        CHILD_ENV,
        "skipped_open_error",
    ) {
        return;
    }
    run_meta_pack_failure("meta_packer::open", false);
}

#[test]
fn test_meta_pack_append_open_failure_is_fail_open() {
    run_meta_pack_failure("meta_packer::append_open", false);
}

#[test]
fn test_meta_pack_worker_spawn_failure_is_fail_open() {
    const CHILD_ENV: &str = "TIKV_META_PACK_WORKER_FAILURE_LOG_CHILD";
    if run_meta_pack_failure_in_child(
        "test_meta_pack_worker_spawn_failure_is_fail_open",
        CHILD_ENV,
        "writer_start_error",
    ) {
        return;
    }
    run_meta_pack_failure("meta_packer::worker_spawn", false);
}

#[test]
fn test_meta_pack_compaction_failure_is_fail_open() {
    run_meta_pack_failure("meta_packer::compact", true);
}

#[test]
fn test_meta_pack_producer_fence_failure_is_fail_open() {
    test_util::init_log_for_test();
    let _failure = FailpointGuard::new().cfg("cloud_server::meta_pack_producer_fence", "return");
    let fallback_fences = Arc::new(AtomicUsize::new(0));
    let observed_fallback_fences = Arc::clone(&fallback_fences);
    let _fallback_observer =
        FailpointGuard::new().cfg_callback("meta_packer::stop_after_producer_fence", move || {
            observed_fallback_fences.fetch_add(1, Ordering::SeqCst);
        });
    let node_id = alloc_node_id();
    let mut cluster = ServerCluster::new(vec![node_id], enable_meta_pack);
    let mut client = cluster.new_client();
    client.put_kv(0..32, i_to_key, i_to_val);
    client.verify_data_with_ref_store();
    let expected = shard_file_state(&cluster.get_kvengine(node_id));

    cluster.restart_node(node_id, Duration::ZERO, false, enable_meta_pack);

    assert_eq!(fallback_fences.load(Ordering::SeqCst), 1);
    assert_eq!(shard_file_state(&cluster.get_kvengine(node_id)), expected);
    cluster.new_client().verify_data_with_ref_store();
    cluster.stop();
    assert_eq!(fallback_fences.load(Ordering::SeqCst), 2);
}

#[test]
fn test_address_lock_serializes_wildcard_and_specific_startup() {
    const CHILD_ROLE_ENV: &str = "TIKV_ADDRESS_LOCK_CHILD_ROLE";
    const PORT_ENV: &str = "TIKV_ADDRESS_LOCK_PORT";
    const NODE_ID_ENV: &str = "TIKV_ADDRESS_LOCK_NODE_ID";

    if let Ok(role) = std::env::var(CHILD_ROLE_ENV) {
        test_util::init_log_for_test();
        let port = std::env::var(PORT_ENV).unwrap().parse::<u16>().unwrap();
        let node_id = std::env::var(NODE_ID_ENV).unwrap().parse::<u16>().unwrap();
        let is_specific = role == "specific";
        let _pause = is_specific.then(|| {
            FailpointGuard::new().cfg("cloud_server::address_lock_before_exact", "sleep(1000)")
        });
        let mut cluster = ServerCluster::new(vec![node_id], move |_, config| {
            let bind_ip = if is_specific { "127.0.0.1" } else { "0.0.0.0" };
            config.server.addr = format!("{bind_ip}:{port}");
            config.server.advertise_addr = format!("127.0.0.1:{port}");
        });
        if is_specific {
            thread::sleep(Duration::from_secs(2));
        }
        cluster.stop();
        return;
    }

    let port = test_util::alloc_port();
    let specific_node_id = alloc_node_id();
    let wildcard_node_id = alloc_node_id();
    let test_name = "test_address_lock_serializes_wildcard_and_specific_startup";
    let specific = Command::new(std::env::current_exe().unwrap())
        .arg(test_name)
        .arg("--nocapture")
        .env(CHILD_ROLE_ENV, "specific")
        .env(PORT_ENV, port.to_string())
        .env(NODE_ID_ENV, specific_node_id.to_string())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    thread::sleep(Duration::from_millis(200));
    let wildcard = Command::new(std::env::current_exe().unwrap())
        .arg(test_name)
        .arg("--nocapture")
        .env(CHILD_ROLE_ENV, "wildcard")
        .env(PORT_ENV, port.to_string())
        .env(NODE_ID_ENV, wildcard_node_id.to_string())
        .output()
        .unwrap();
    let specific = specific.wait_with_output().unwrap();

    assert!(specific.status.success());
    assert!(!wildcard.status.success());
    let wildcard_logs = format!(
        "{}{}",
        String::from_utf8_lossy(&wildcard.stdout),
        String::from_utf8_lossy(&wildcard.stderr)
    );
    assert!(
        wildcard_logs
            .contains("already in use, maybe another instance is binding with this address"),
        "unexpected wildcard contender output: {}",
        wildcard_logs
    );
}
