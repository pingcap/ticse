// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::{collections::HashMap, sync::Arc, time::Duration};

use bytes::Bytes;
use file_system::{IoPriority, IoType};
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
fn test_compaction_demand_metrics_are_exported_in_both_routing_modes() {
    use std::num::NonZeroUsize;

    let nodes = alloc_node_id_vec(2);
    let local_first = nodes[1];
    let cluster = ServerCluster::new(nodes.clone(), move |node, cfg| {
        cfg.kvengine.num_local_compactors = (node == local_first).then_some(NonZeroUsize::MIN);
        cfg.dfs.remote_compactor_addr.clear();
        cfg.server.simplify_metrics = true;
    });
    let runtime = tokio::runtime::Runtime::new().unwrap();
    runtime.block_on(async {
        let client = hyper::Client::new();
        for node in nodes {
            for encoding in ["identity", "gzip"] {
                let req = hyper::Request::get(format!("http://{}/metrics", cluster.status_addr(node)))
                    .header(hyper::header::ACCEPT_ENCODING, encoding)
                    .body(hyper::Body::empty())
                    .unwrap();
                let response = client.request(req).await.unwrap();
                assert_eq!(response.status(), hyper::StatusCode::OK);
                let gzip = response.headers().get(hyper::header::CONTENT_ENCODING)
                    .is_some_and(|header| header == "gzip");
                assert_eq!(gzip, encoding == "gzip");
                let body = hyper::body::to_bytes(response.into_body()).await.unwrap();
                if gzip {
                    assert!(body.starts_with(&[0x1f, 0x8b]));
                    continue;
                }
                let metrics = std::str::from_utf8(&body).unwrap();
                let series: Vec<_> = metrics.lines()
                    .filter(|line| line.starts_with("tikv_server_pending_tasks") || line.starts_with("tikv_server_running_tasks"))
                    .collect();
                assert_eq!(series, [
                    r#"tikv_server_pending_tasks{workload_type="compaction"} 0"#,
                    r#"tikv_server_pending_tasks_oldest_age_seconds{workload_type="compaction"} 0"#,
                    r#"tikv_server_running_tasks{location="local",workload_type="compaction"} 0"#,
                    r#"tikv_server_running_tasks{location="remote",workload_type="compaction"} 0"#,
                ]);
            }
        }
    });
}

#[test]
fn test_online_compaction_route_is_applied_and_persisted() {
    let nodes = alloc_node_id_vec(1);
    let node = nodes[0];
    let config_file = tempfile::NamedTempFile::new().unwrap();
    let mut cluster = ServerCluster::new(nodes, |_, cfg| {
        cfg.cfg_path = config_file.path().to_str().unwrap().to_owned();
        cfg.dfs.remote_compactor_addr.clear();
    });
    let status = cluster.status_addr(node);
    let engine = cluster.get_kvengine(node);
    let key = "dfs.remote-compactor-addr";
    assert!(engine.comp_client.get_remote_compactors().is_empty());

    let first = "http://worker-a:19000/compact?pool=blue";
    // Set, replace and clear the URL; an invalid write must preserve the last good
    // route.
    for expected in [
        first,
        "http://[::1]:80/compact",
        "http://worker-b/compact?pool=green",
        "",
        "",
    ] {
        update_config(status.clone(), key, expected);
        if expected == first {
            for (invalid, message) in [
                ("/relative", "must be an absolute HTTP(S) URL"),
                ("https://worker:19000/compact", "must use HTTP when"),
                ("http://worker:70000/compact", "invalid port"),
                ("http://worker:abc/compact", "invalid port"),
                ("http://worker:/compact", "empty port"),
                ("http://:80/compact", "empty host"),
            ] {
                let err = try_update_config(status.clone(), key, invalid).unwrap_err();
                assert!(err.to_string().contains(message), "{}: {}", invalid, err);
            }
            try_update_config(status.clone(), "dfs.allow-fallback-local", "false").unwrap_err();
        }
        assert_eq!(
            get_config(status.clone())["dfs"]["remote-compactor-addr"],
            expected
        );
        let routes = engine.comp_client.get_remote_compactors();
        if expected.is_empty() {
            assert!(routes.is_empty());
        } else {
            assert_eq!(routes, [expected]);
        }
        let persisted = TikvConfig::from_file(config_file.path(), None).unwrap();
        assert_eq!(persisted.dfs.remote_compactor_addr, expected);
    }

    // The test cluster rebuilds startup config; load the persisted DFS route.
    drop(engine);
    cluster.restart_node(node, Duration::ZERO, false, |_, cfg| {
        cfg.dfs.remote_compactor_addr = TikvConfig::from_file(config_file.path(), None)
            .unwrap()
            .dfs
            .remote_compactor_addr;
    });
    assert!(
        cluster
            .get_kvengine(node)
            .comp_client
            .get_remote_compactors()
            .is_empty()
    );
}

#[test]
fn test_startup_compaction_route_matches_store_transport() {
    let (mut cfg, dir) = TikvConfig::with_tmp().unwrap();
    let path = dir.path().join("tikv.toml");
    for (tls, route, valid) in [
        (false, "", true),
        (true, "", true),
        (false, "http://worker:19000/compact?pool=blue", true),
        (true, "https://worker:19000/compact", true),
        (false, "/relative", false),
        (false, "http://worker:70000/compact", false),
        (false, "https://worker/compact", false),
        (true, "http://worker/compact", false),
    ] {
        cfg.security = if tls {
            test_util::new_security_cfg(None)
        } else {
            SecurityConfig::default()
        };
        cfg.dfs.remote_compactor_addr = route.to_owned();
        cfg.write_to_file(&path).unwrap();
        let mut loaded = TikvConfig::from_file(&path, None).unwrap();
        let result = cloud_server::setup::normalize_and_validate_config(&mut loaded);
        if valid {
            result.unwrap();
            assert_eq!(loaded.dfs.remote_compactor_addr, route);
        } else {
            let err = result.unwrap_err().to_string();
            assert!(
                err.contains("dfs.remote-compactor-addr"),
                "{}: {}",
                route,
                err
            );
        }
    }
}

#[test]
fn test_online_compaction_route_requires_https_with_ca() {
    use kvengine::{config_manager::DfsConfigManager, test_engine::new_test_engine};
    use online_config::OnlineConfig;
    use tikv::config::{ConfigController, Module};

    let (engine, _apply_tx) = new_test_engine();
    let (mut cfg, _dir) = TikvConfig::with_tmp().unwrap();
    cfg.security = test_util::new_security_cfg(None);
    cfg.validate().unwrap();
    let config_file = std::path::PathBuf::from(&cfg.cfg_path);
    let manager = DfsConfigManager::new(engine.engine.clone());
    let controller = ConfigController::new(cfg);
    controller.register(Module::Dfs, Box::new(manager));
    let key = "dfs.remote-compactor-addr";
    let https = "https://worker:19000/compact";

    // The dry run accepts the route without changing the live engine.
    let current = controller.get_current();
    let mut candidate = current.clone();
    candidate.dfs.remote_compactor_addr = https.to_owned();
    assert_eq!(
        controller.dry_run(&candidate).unwrap(),
        current.diff(&candidate)
    );
    assert!(engine.comp_client.get_remote_compactors().is_empty());
    controller.update_config(key, https).unwrap();

    // A rejected downgrade preserves both the active route and the config on disk.
    let err = controller
        .update_config(key, "http://worker:19000/compact")
        .unwrap_err();
    assert!(err.to_string().contains("must use HTTPS"), "{}", err);
    assert_eq!(engine.comp_client.get_remote_compactors(), [https]);
    let persisted = TikvConfig::from_file(&config_file, None).unwrap();
    assert_eq!(persisted.dfs.remote_compactor_addr, https);

    controller.update_config(key, "").unwrap();
    assert!(engine.comp_client.get_remote_compactors().is_empty());
    let persisted = TikvConfig::from_file(&config_file, None).unwrap();
    assert!(persisted.dfs.remote_compactor_addr.is_empty());
}

#[test]
fn test_dry_run_block_cache_capacity_requires_enabled_cache() {
    use file_system::IoRateLimiter;
    use kvengine::table::sstable::BlockCacheType;
    use online_config::{ConfigManager, OnlineConfig};
    use tikv::storage::{
        TestStorageBuilderApiV1, config_manager::StorageConfigManager,
        lock_manager::MockLockManager,
    };
    use tikv_util::config::ReadableSize;

    // Both configurations expose a KV engine through RaftKv.
    for cache_type in [BlockCacheType::None, BlockCacheType::Quick] {
        let nodes = alloc_node_id_vec(1);
        let node = nodes[0];
        let cluster =
            ServerCluster::new(nodes, |_, cfg| cfg.kvengine.block_cache_type = cache_type);
        let storage = TestStorageBuilderApiV1::from_engine_and_lock_mgr(
            cluster.get_raft_kv(node).unwrap(),
            MockLockManager::new(),
        )
        .build()
        .unwrap();
        let manager = StorageConfigManager::new(
            storage.get_engine(),
            storage.get_concurrency_manager(),
            Arc::new(IoRateLimiter::new_for_test()),
            storage.get_scheduler(),
            storage.get_runtime_config(),
            false,
        );

        // A capacity change requires a live cache that dispatch can resize.
        let current = &cluster.get_node_config(node).storage;
        let mut candidate = current.clone();
        candidate.block_cache.capacity = Some(ReadableSize::mb(8).into());
        let change = current.diff(&candidate);
        assert!(change.contains_key("block_cache"));
        if cache_type == BlockCacheType::None {
            assert!(manager.dry_run(&change).is_empty());
        } else {
            assert_eq!(manager.dry_run(&change), change);
        }
    }
}

#[test]
fn test_io_priorities_match_after_online_update_and_restart() {
    use IoPriority::{High, Low, Medium};

    test_util::init_log_for_test();
    let node_ids = alloc_node_id_vec(1);
    let node_id = node_ids[0];
    let mut cluster = ServerCluster::new(node_ids, |_, _| {});
    let status_addr = cluster.status_addr(node_id);
    let expected = [
        (IoType::Other, High),
        (IoType::ForegroundRead, High),
        (IoType::ForegroundWrite, High),
        (IoType::Flush, High),
        (IoType::LevelZeroCompaction, High),
        (IoType::Compaction, Medium),
        (IoType::Replication, High),
        (IoType::LoadBalance, High),
        (IoType::Gc, High),
        (IoType::Import, Low),
        (IoType::Export, High),
    ];
    let priorities = |cluster: &ServerCluster| {
        let engine = cluster.get_kvengine(node_id);
        expected.map(|(ty, _)| engine.io_rate_limiter().io_priority(ty))
    };

    // Starting without priority overrides preserves the all-High runtime map.
    assert!(priorities(&cluster).iter().all(|p| *p == High));

    // Inspect the limiter owned by the engine after the online updates.
    update_config(
        status_addr.clone(),
        "storage.io-rate-limit.compaction-priority",
        "medium",
    );
    update_config(status_addr, "storage.io-rate-limit.import-priority", "low");
    let online = priorities(&cluster);
    assert_eq!(online, expected.map(|(_, priority)| priority));

    // Cold-start the same node with those explicit priorities.
    cluster.restart_node(node_id, Duration::ZERO, false, |_, config| {
        config.storage.io_rate_limit.compaction_priority = Medium;
        config.storage.io_rate_limit.import_priority = Low;
    });
    assert_eq!(priorities(&cluster), online);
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
