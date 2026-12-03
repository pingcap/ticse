// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::{collections::HashMap, sync::Arc, time::Duration};

use bytes::Bytes;
use hyper::Method;
use security::{HttpResult, RestfulClient, SecurityConfig, SecurityManager};
use test_cloud_server::ServerCluster;
use tikv::config::TikvConfig;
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

pub(crate) fn update_config(status_addr: String, key: &str, value: &str) {
    try_update_config(status_addr, key, value).unwrap();
}

fn get_status(status_addr: String, path: &str) -> Bytes {
    let security_mgr = Arc::new(SecurityManager::new(&SecurityConfig::default()).unwrap());
    let rt = tokio::runtime::Runtime::new().unwrap();
    rt.block_on(async move {
        RestfulClient::new("kvengine-config", vec![status_addr], security_mgr)
            .unwrap()
            .request(path, Method::GET, None)
            .await
            .unwrap()
    })
}

fn get_config(status_addr: String) -> serde_json::Value {
    serde_json::from_slice(&get_status(status_addr, "config")).unwrap()
}

#[test]
fn test_online_compaction_route_is_applied_and_persisted() {
    let nodes = alloc_node_id_vec(1);
    let node = nodes[0];
    let config_file = tempfile::NamedTempFile::new().unwrap();
    let config_path = config_file.path().to_str().unwrap();
    let mut cluster = ServerCluster::new(nodes, |_, cfg| {
        cfg.cfg_path = config_path.to_owned();
        cfg.dfs.remote_compactor_addr.clear();
        cfg.rocksdb.max_background_jobs = 4;
        cfg.kvengine.num_local_compactors = Some(5);
        cfg.server.simplify_metrics = true;
    });
    let engine = cluster.get_kvengine(node);
    let status = cluster.status_addr(node);
    assert_eq!(engine.opts.num_local_compactors, Some(4));
    assert_eq!(
        get_config(status.clone())["dfs"]["remote-compactor-addr"],
        ""
    );
    let metrics = get_status(status.clone(), "metrics");
    let metrics = std::str::from_utf8(&metrics).unwrap();
    for name in [
        "tikv_server_pending_tasks",
        "tikv_server_pending_tasks_oldest_age_seconds",
        "tikv_server_running_tasks",
    ] {
        let series: Vec<_> = metrics
            .lines()
            .filter(|line| line.starts_with(&format!("{name}{{")))
            .collect();
        assert_eq!(
            series,
            [format!(r#"{name}{{workload_type="compaction"}} 0"#)]
        );
    }

    for url in [
        "http://worker-a:19000/compact",
        "http://worker-b:19000/compact",
        "",
        "",
    ] {
        update_config(status.clone(), "dfs.remote-compactor-addr", url);
        assert_eq!(
            get_config(status.clone())["dfs"]["remote-compactor-addr"],
            url
        );
        let endpoints = engine.comp_client.get_remote_compactors();
        if url.is_empty() {
            assert!(endpoints.is_empty());
        } else {
            assert_eq!(endpoints, [url]);
        }
        let persisted = TikvConfig::from_file(config_file.path(), None).unwrap();
        assert_eq!(persisted.dfs.remote_compactor_addr, url);
    }
    try_update_config(status.clone(), "dfs.allow-fallback-local", "false").unwrap_err();
    try_update_config(status, "kvengine.num-local-compactors", "1").unwrap_err();

    // Restart with the persisted route and a larger store-level total.
    let persisted = TikvConfig::from_file(config_file.path(), None).unwrap();
    drop(engine);
    cluster.restart_node(node, Duration::ZERO, false, |_, cfg| {
        cfg.dfs
            .remote_compactor_addr
            .clone_from(&persisted.dfs.remote_compactor_addr);
        cfg.rocksdb.max_background_jobs = 8;
    });
    let engine = cluster.get_kvengine(node);
    assert_eq!(engine.opts.num_local_compactors, Some(5));
    assert!(engine.comp_client.get_remote_compactors().is_empty());
    let metrics = get_status(cluster.status_addr(node), "metrics");
    let metrics = std::str::from_utf8(&metrics).unwrap();
    for name in [
        "tikv_server_pending_tasks",
        "tikv_server_pending_tasks_oldest_age_seconds",
        "tikv_server_running_tasks",
    ] {
        let sample = format!(r#"{name}{{workload_type="compaction"}} 0"#);
        assert!(
            metrics.lines().any(|line| line == sample),
            "missing {}",
            sample
        );
    }
}

#[test]
fn test_local_compaction_limit_requires_a_positive_value() {
    let mut config = kvengine::KvEngineConfig::default();
    assert_eq!(config.num_local_compactors, None);
    config.num_local_compactors = Some(0);
    assert!(
        config
            .validate()
            .unwrap_err()
            .to_string()
            .contains("num-local-compactors")
    );
    for limit in [1, 4, 5] {
        config.num_local_compactors = Some(limit);
        config.validate().unwrap();
    }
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
