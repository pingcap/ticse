// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::{collections::HashMap, fs, path::Path, sync::Arc};

use bytes::Bytes;
use hyper::Method;
use security::{HttpResult, RestfulClient, SecurityConfig, SecurityManager};
use test_cloud_server::ServerCluster;
use tikv::config::LAST_CONFIG_FILE;
use tikv_util::config::AbsoluteOrPercentSize;

use crate::alloc_node_id_vec;

fn try_update_config(status_addr: String, key: &str, value: &str) -> HttpResult<Bytes> {
    let security_mgr = Arc::new(SecurityManager::new(&SecurityConfig::default()).unwrap());
    let rt = tokio::runtime::Runtime::new().unwrap();
    let change = HashMap::from([(key.to_owned(), value.to_owned())]);
    rt.block_on(async move {
        let mut client = RestfulClient::new("kvengine-config", vec![status_addr], security_mgr)?;
        client.set_retry_on_server_error(false);
        client
            .request(
                "config",
                Method::POST,
                Some(Bytes::from(serde_json::to_vec(&change).unwrap())),
            )
            .await
    })
}

fn try_reload_config(status_addr: String) -> HttpResult<Bytes> {
    let security_mgr = Arc::new(SecurityManager::new(&SecurityConfig::default()).unwrap());
    let rt = tokio::runtime::Runtime::new().unwrap();
    rt.block_on(async move {
        let mut client = RestfulClient::new("kvengine-config", vec![status_addr], security_mgr)?;
        client.set_retry_on_server_error(false);
        client.request("config/reload", Method::PUT, None).await
    })
}

fn update_config(status_addr: String, key: &str, value: &str) {
    try_update_config(status_addr, key, value).unwrap();
}

fn get_config(status_addr: String) -> serde_json::Value {
    let security_mgr = Arc::new(SecurityManager::new(&SecurityConfig::default()).unwrap());
    let rt = tokio::runtime::Runtime::new().unwrap();
    rt.block_on(async move {
        let resp = RestfulClient::new("kvengine-config", vec![status_addr], security_mgr)
            .unwrap()
            .request("config", Method::GET, None)
            .await
            .unwrap();
        serde_json::from_slice(&resp).unwrap()
    })
}

#[test]
fn test_kvengine_online_config_via_http() {
    test_util::init_log_for_test();
    let node_ids = alloc_node_id_vec(1);
    let node_id = node_ids[0];
    let cluster = ServerCluster::new(node_ids, |_, _| {});
    let status_addr = cluster.status_addr(node_id);

    // Verify initial defaults.
    let cfg = get_config(status_addr.clone());
    assert_eq!(cfg["kvengine"]["remote-worker-addr"], "");
    assert_eq!(cfg["kvengine"]["remote-coprocessor-addr"], "");
    assert_eq!(cfg["kvengine"]["compaction-old-data-ratio"], 0.3);
    assert_eq!(cfg["kvengine"]["compaction-old-data-size"], "64MiB");

    // Apply a percentage through the real storage config manager and verify
    // that the running KVEngine cache shrinks, not only the persisted config.
    let kvengine = cluster.get_kvengine(node_id);
    let initial_block_cache_capacity = kvengine.block_cache_capacity().unwrap();
    update_config(status_addr.clone(), "storage.block-cache.capacity", "10%");
    let minimum_capacity = 512 * kvengine.opts.table_builder_options.block_size as u64;
    let expected_capacity = AbsoluteOrPercentSize::Percent(10.0)
        .as_memory_size()
        .max(minimum_capacity);
    let effective_capacity = kvengine.block_cache_capacity().unwrap();
    // Quick cache rounds the requested capacity up across its internal shards.
    assert!(effective_capacity >= expected_capacity);
    assert!(effective_capacity < initial_block_cache_capacity);
    let cfg = get_config(status_addr.clone());
    assert_eq!(cfg["storage"]["block-cache"]["capacity"], "10%");

    // A percentage cannot reserve more cache than the process memory budget.
    let err = try_update_config(status_addr.clone(), "storage.block-cache.capacity", "90%")
        .unwrap_err()
        .to_string();
    assert!(err.contains("exceeds memory-usage-limit"), "{}", err);
    assert_eq!(kvengine.block_cache_capacity(), Some(effective_capacity));

    // Update remote-worker-addr twice to verify repeated changes.
    update_config(
        status_addr.clone(),
        "kvengine.remote-worker-addr",
        "http://worker:1",
    );
    let cfg = get_config(status_addr.clone());
    assert_eq!(cfg["kvengine"]["remote-worker-addr"], "http://worker:1");

    update_config(
        status_addr.clone(),
        "kvengine.remote-worker-addr",
        "http://worker:2",
    );
    let cfg = get_config(status_addr.clone());
    assert_eq!(cfg["kvengine"]["remote-worker-addr"], "http://worker:2");

    // Clear to empty (operator local-fallback signal).
    update_config(status_addr.clone(), "kvengine.remote-worker-addr", "");
    let cfg = get_config(status_addr.clone());
    assert_eq!(cfg["kvengine"]["remote-worker-addr"], "");

    // Update the remaining online fields.
    update_config(
        status_addr.clone(),
        "kvengine.remote-coprocessor-addr",
        "http://cop:3",
    );
    update_config(
        status_addr.clone(),
        "kvengine.remote-coprocessor-min-blocks-size",
        "4096",
    );
    update_config(
        status_addr.clone(),
        "kvengine.remote-coprocessor-num-ranges",
        "16",
    );
    update_config(
        status_addr.clone(),
        "kvengine.remote-coprocessor-min-process-duration",
        "500ms",
    );
    update_config(
        status_addr.clone(),
        "kvengine.remote-coprocessor-topn-max-pushdown-rows",
        "12345",
    );
    update_config(
        status_addr.clone(),
        "kvengine.compaction-old-data-ratio",
        "0.5",
    );
    update_config(
        status_addr.clone(),
        "kvengine.compaction-old-data-size",
        "128MB",
    );
    let cfg = get_config(status_addr);
    assert_eq!(cfg["kvengine"]["remote-coprocessor-addr"], "http://cop:3");
    assert_eq!(cfg["kvengine"]["remote-coprocessor-min-blocks-size"], 4096);
    assert_eq!(cfg["kvengine"]["remote-coprocessor-num-ranges"], 16);
    assert_eq!(
        cfg["kvengine"]["remote-coprocessor-min-process-duration"],
        "500ms"
    );
    assert_eq!(
        cfg["kvengine"]["remote-coprocessor-topn-max-pushdown-rows"],
        12345
    );
    assert_eq!(cfg["kvengine"]["compaction-old-data-ratio"], 0.5);
    assert_eq!(cfg["kvengine"]["compaction-old-data-size"], "128MiB");
    let opts = &cluster.get_kvengine(node_id).opts;
    assert_eq!(opts.compaction_old_data_ratio(), 0.5);
    assert_eq!(opts.compaction_old_data_size(), 128 << 20);
}

#[test]
fn test_kvengine_remote_addrs_reload_from_config_file() {
    test_util::init_log_for_test();
    let node_ids = alloc_node_id_vec(1);
    let node_id = node_ids[0];
    let cluster = ServerCluster::new(node_ids, |_, _| {});
    let status_addr = cluster.status_addr(node_id);

    // The platform owns the config file: rewrite the startup config with new
    // worker addresses, the way a mounted config file would be updated.
    let mut file_cfg = cluster.get_node_config(node_id).clone();
    let cfg_path = Path::new(&file_cfg.storage.data_dir).join(LAST_CONFIG_FILE);
    file_cfg.kvengine.remote_worker_addr = "http://worker:9".to_owned();
    file_cfg.kvengine.remote_coprocessor_addr = "http://cop:9".to_owned();
    file_cfg.write_to_file(&cfg_path).unwrap();
    let written = fs::read(&cfg_path).unwrap();

    // Reload applies the file to the running server without rewriting it.
    try_reload_config(status_addr.clone()).unwrap();
    let cfg = get_config(status_addr.clone());
    assert_eq!(cfg["kvengine"]["remote-worker-addr"], "http://worker:9");
    assert_eq!(cfg["kvengine"]["remote-coprocessor-addr"], "http://cop:9");
    assert_eq!(fs::read(&cfg_path).unwrap(), written);

    // Clearing the addresses in the file switches back to local execution.
    file_cfg.kvengine.remote_worker_addr = String::new();
    file_cfg.kvengine.remote_coprocessor_addr = String::new();
    file_cfg.write_to_file(&cfg_path).unwrap();
    try_reload_config(status_addr.clone()).unwrap();
    let cfg = get_config(status_addr.clone());
    assert_eq!(cfg["kvengine"]["remote-worker-addr"], "");
    assert_eq!(cfg["kvengine"]["remote-coprocessor-addr"], "");

    // A malformed file is rejected and leaves the running config unchanged.
    fs::write(&cfg_path, "[kvengine\nremote-worker-addr = 1").unwrap();
    try_reload_config(status_addr.clone()).unwrap_err();
    let cfg = get_config(status_addr);
    assert_eq!(cfg["kvengine"]["remote-worker-addr"], "");
}
