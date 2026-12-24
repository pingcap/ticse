// Copyright 2026 PingCAP, Inc.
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

use std::io;

use bytes::Bytes;
use http::StatusCode;
use hyper::{Body, Client, Request};
use kvproto::coprocessor::DelegateResponse;
use pd_client::PdClient;
use protobuf::Message;
use test_cloud_server::ServerCluster;
use tikv_util::{
    config::{AbsoluteOrPercentSize, ReadableDuration, ReadableSize},
    logger::get_log_level,
    sys::SysQuota,
};

use crate::{alloc_node_id, i_to_key, i_to_val};

#[test]
fn test_status_server_rejects_malformed_protobuf_without_stopping_node() {
    test_util::init_log_for_test();
    let node_id = alloc_node_id();
    let mut cluster = ServerCluster::new(vec![node_id], |_, _| {});
    let mut client = cluster.new_client();
    client.put_kv(0..1, i_to_key, i_to_val);
    let region_id = client.get_region_id(&i_to_key(0));
    let cluster_id = cluster.get_pd_client().get_cluster_id().unwrap();
    let status_addr = cluster.status_addr(node_id);
    let recovery_path =
        format!("/unsafe_recover/clear?cluster_id={cluster_id}&region_id={region_id}");

    // A truncated varint is invalid in both the outer and nested protobufs.
    let malformed = vec![0x80];
    let mut delegate = DelegateResponse::default();
    delegate.set_snapshot(malformed.clone());
    let cases = [
        (
            "/ingest_files",
            malformed.clone(),
            "invalid ChangeSet protobuf",
        ),
        (
            "/restore-shard",
            malformed.clone(),
            "invalid ChangeSet protobuf",
        ),
        (
            recovery_path.as_str(),
            malformed,
            "invalid DelegateResponse protobuf",
        ),
        (
            recovery_path.as_str(),
            delegate.write_to_bytes().unwrap(),
            "invalid snapshot ChangeSet protobuf",
        ),
    ];

    let rt = tokio::runtime::Runtime::new().unwrap();
    rt.block_on(async {
        let http_client = Client::new();
        for (path, payload, expected_error) in cases {
            // Exercise both buffered and chunked HTTP request bodies.
            for chunked in [false, true] {
                let body = if chunked {
                    let chunks = payload
                        .iter()
                        .map(|byte| Ok::<_, io::Error>(Bytes::copy_from_slice(&[*byte])))
                        .collect::<Vec<_>>();
                    Body::wrap_stream(futures::stream::iter(chunks))
                } else {
                    Body::from(payload.clone())
                };
                let req = Request::post(format!("http://{status_addr}{path}"))
                    .body(body)
                    .unwrap();
                let resp = http_client.request(req).await.unwrap();
                assert_eq!(resp.status(), StatusCode::BAD_REQUEST, "{path}");
                let body = hyper::body::to_bytes(resp.into_body()).await.unwrap();
                assert!(String::from_utf8_lossy(&body).contains(expected_error));

                // The same status server must continue serving after rejection.
                let resp = http_client
                    .get(format!("http://{status_addr}/status").parse().unwrap())
                    .await
                    .unwrap();
                assert_eq!(resp.status(), StatusCode::OK);
                hyper::body::to_bytes(resp.into_body()).await.unwrap();
            }
        }
    });

    // Rejected recovery requests must leave the existing data usable.
    assert_eq!(client.verify_data_with_ref_store(), (1, 0));
    cluster.stop();
}

async fn put_config_reload(
    http_client: &Client<hyper::client::HttpConnector>,
    status_addr: &str,
    body: impl Into<Body>,
) -> (StatusCode, serde_json::Value) {
    let req = Request::put(format!("http://{status_addr}/config/reload"))
        .header("Content-Type", "application/json")
        .body(body.into())
        .unwrap();
    let resp = http_client.request(req).await.unwrap();
    let status = resp.status();
    assert_eq!(resp.headers()["Content-Type"], "application/json");
    let body = hyper::body::to_bytes(resp.into_body()).await.unwrap();
    (status, serde_json::from_slice(&body).unwrap())
}

async fn get_config(
    http_client: &Client<hyper::client::HttpConnector>,
    config_url: &str,
) -> serde_json::Value {
    let resp = http_client.get(config_url.parse().unwrap()).await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let body = hyper::body::to_bytes(resp.into_body()).await.unwrap();
    serde_json::from_slice(&body).unwrap()
}

async fn put_log_level(
    http_client: &Client<hyper::client::HttpConnector>,
    status_addr: &str,
    level: &str,
) -> StatusCode {
    let req = Request::put(format!("http://{status_addr}/log-level"))
        .body(Body::from(
            serde_json::json!({ "log-level": level }).to_string(),
        ))
        .unwrap();
    http_client.request(req).await.unwrap().status()
}

fn reload_request(expected_sha256: &str) -> String {
    serde_json::json!({ "expected_sha256": expected_sha256 }).to_string()
}

fn sha256(contents: &[u8]) -> String {
    hex::encode(openssl::sha::sha256(contents))
}

/// Publishes `config` as the config file and returns its digest.
fn publish_config(path: &std::path::Path, config: &tikv::config::TikvConfig) -> String {
    let mut file = toml::Value::try_from(config).unwrap();
    // Serde omits the raft client backoffs, which the raft client still reads
    // and the harness sets, so write them for the file to hold `config`.
    let server = file["server"].as_table_mut().unwrap();
    server.insert(
        "raft-client-initial-reconnect-backoff".to_owned(),
        toml::Value::try_from(config.server.raft_client_initial_reconnect_backoff).unwrap(),
    );
    server.insert(
        "raft-client-max-backoff".to_owned(),
        toml::Value::try_from(config.server.raft_client_max_backoff).unwrap(),
    );
    let contents = toml::to_string(&file).unwrap();
    std::fs::write(path, &contents).unwrap();
    sha256(contents.as_bytes())
}

#[test]
fn test_config_reload_applies_the_published_file_with_the_expected_digest() {
    test_util::init_log_for_test();
    let node_id = alloc_node_id();
    let config_dir = tempfile::tempdir().unwrap();
    let config_path = config_dir.path().join("tikv.toml");
    let startup_path = config_path.clone();
    let mut cluster = ServerCluster::new(vec![node_id], move |_, config| {
        // Start from a published config file, as a ConfigMap deployment does.
        config.cfg_path = startup_path.display().to_string();
        // The harness skips `TikvServer::prepare`, which applies the
        // DFS-dependent defaults that reload resolution also applies.
        config.adjust_dfs_config();
        // Without an explicit limit, validation derives the startup-only
        // memory-usage-limit from the block cache capacity, so a cache change
        // would correctly require a restart.
        config.memory_usage_limit = Some(ReadableSize(SysQuota::memory_limit_in_bytes() / 2));
        publish_config(&startup_path, config);
    });
    let status_addr = cluster.status_addr(node_id);
    let mut config = cluster.get_node_config(node_id).clone();
    let startup_digest = sha256(&std::fs::read(&config_path).unwrap());
    // The block cache is a runtime consumer of `storage.block-cache.capacity`.
    let kvengine = cluster.get_kvengine(node_id);
    let startup_capacity = kvengine.block_cache_capacity().unwrap();

    let rt = tokio::runtime::Runtime::new().unwrap();
    rt.block_on(async {
        let http_client = Client::new();
        // The startup file resolves to the live config.
        let (status, body) =
            put_config_reload(&http_client, &status_addr, reload_request(&startup_digest)).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        assert_eq!(
            body,
            serde_json::json!({
                "code": "unchanged",
                "applied_sha256": startup_digest,
                "changed_fields": [],
                "overridden_fields": [],
            })
        );

        // Malformed requests are rejected.
        for request in [
            "not json".to_owned(),
            "{}".to_owned(),
            serde_json::json!([startup_digest]).to_string(),
            serde_json::json!({ "expected_sha256": startup_digest, "path": "/etc/passwd" })
                .to_string(),
            reload_request(&startup_digest.to_uppercase()),
            format!("{}{}", reload_request(&startup_digest), " ".repeat(8192)),
        ] {
            let (status, body) = put_config_reload(&http_client, &status_addr, request).await;
            assert_eq!(status, StatusCode::BAD_REQUEST);
            assert_eq!(body, serde_json::json!({ "code": "invalid_request" }));
        }

        // A runtime change is applied once the mount has the expected content.
        config.storage.block_cache.capacity = Some(AbsoluteOrPercentSize::Percent(10.0));
        let digest = publish_config(&config_path, &config);
        let (status, body) =
            put_config_reload(&http_client, &status_addr, reload_request(&startup_digest)).await;
        assert_eq!(status, StatusCode::PRECONDITION_FAILED);
        assert_eq!(
            body,
            serde_json::json!({
                "code": "config_content_mismatch",
                "expected_sha256": startup_digest,
                "observed_sha256": digest,
            })
        );
        assert_eq!(kvengine.block_cache_capacity(), Some(startup_capacity));
        let (status, body) =
            put_config_reload(&http_client, &status_addr, reload_request(&digest)).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        assert_eq!(body["code"], "reloaded");
        assert_eq!(body["applied_sha256"], digest.as_str());
        assert_eq!(
            body["changed_fields"],
            serde_json::json!(["storage.block-cache.capacity"])
        );
        let reloaded_capacity = kvengine.block_cache_capacity().unwrap();
        assert!(reloaded_capacity < startup_capacity);

        // An invalid resource-control interval also rejects the block cache change.
        let mut mixed = config.clone();
        mixed.storage.block_cache.capacity = Some(AbsoluteOrPercentSize::Percent(5.0));
        mixed.resource_control.stats_interval = ReadableDuration::millis(0);
        let mixed_digest = publish_config(&config_path, &mixed);
        let (status, body) =
            put_config_reload(&http_client, &status_addr, reload_request(&mixed_digest)).await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert_eq!(body, serde_json::json!({ "code": "invalid_config" }));
        assert_eq!(kvengine.block_cache_capacity(), Some(reloaded_capacity));

        // At the valid lower bound, the queued interval goes through normal
        // admission, like the restart-only raft setting and the store heartbeat
        // interval, which some consumers read only at startup. Reload can apply
        // none of them.
        mixed.resource_control.stats_interval = ReadableDuration::millis(1);
        mixed.raft_store.raft_log_gc_threshold += 1;
        mixed.raft_store.pd_store_heartbeat_tick_interval = ReadableDuration::secs(73);
        let mixed_digest = publish_config(&config_path, &mixed);
        let (status, body) =
            put_config_reload(&http_client, &status_addr, reload_request(&mixed_digest)).await;
        assert_eq!(status, StatusCode::CONFLICT);
        assert_eq!(
            body,
            serde_json::json!({
                "code": "restart_required",
                "fields": [
                    "raftstore.pd-store-heartbeat-tick-interval",
                    "raftstore.raft-log-gc-threshold",
                    "resource-control.stats-interval",
                ],
            })
        );
        assert_eq!(kvengine.block_cache_capacity(), Some(reloaded_capacity));
        // Republishing the applied file confirms nothing else changed.
        let digest = publish_config(&config_path, &config);
        let (status, body) =
            put_config_reload(&http_client, &status_addr, reload_request(&digest)).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["code"], "unchanged");

        // A log level set through /log-level is part of the live config, so
        // reloading the file restores the file's level.
        assert_eq!(
            put_log_level(&http_client, &status_addr, "debug").await,
            StatusCode::OK
        );
        assert_eq!(get_log_level(), Some(slog::Level::Debug));
        let (status, body) =
            put_config_reload(&http_client, &status_addr, reload_request(&digest)).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        assert_eq!(body["changed_fields"], serde_json::json!(["log.level"]));
        assert_eq!(get_log_level(), Some(config.log.level.into()));

        // An invalid file with the expected digest is rejected.
        std::fs::write(&config_path, "[split\n").unwrap();
        let (status, body) = put_config_reload(
            &http_client,
            &status_addr,
            reload_request(&sha256(b"[split\n")),
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert_eq!(body, serde_json::json!({ "code": "invalid_config" }));

        // A missing file cannot be read.
        std::fs::remove_file(&config_path).unwrap();
        let (status, body) =
            put_config_reload(&http_client, &status_addr, reload_request(&digest)).await;
        assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
        assert_eq!(body, serde_json::json!({ "code": "config_read_failed" }));

        // Setting a restart-only engine switch to its current value changes
        // nothing; flipping it leaves reload unable to prove the file applied.
        let digest = publish_config(&config_path, &config);
        let build_fts_index = kvengine.opts.build_fts_index();
        for (switch, expected_code) in [
            (build_fts_index, "unchanged"),
            (!build_fts_index, "runtime_state_uncertain"),
        ] {
            let uri = format!("http://{status_addr}/build_fts_index?switch={switch}");
            let req = Request::post(uri).body(Body::empty()).unwrap();
            assert_eq!(
                http_client.request(req).await.unwrap().status(),
                StatusCode::OK
            );
            let (_, body) =
                put_config_reload(&http_client, &status_addr, reload_request(&digest)).await;
            assert_eq!(body["code"], expected_code, "{body}");
        }
        let (status, body) =
            put_config_reload(&http_client, &status_addr, reload_request(&digest)).await;
        assert_eq!(status, StatusCode::CONFLICT);
        assert!(body.get("applied_sha256").is_none());
    });
    cluster.stop();
}

#[test]
fn test_config_update_rejects_store_heartbeat_interval_below_one_millisecond() {
    test_util::init_log_for_test();
    let node_id = alloc_node_id();
    let config_dir = tempfile::tempdir().unwrap();
    let config_path = config_dir.path().join("tikv.toml");
    let startup_path = config_path.clone();
    let mut cluster = ServerCluster::new(vec![node_id], move |_, config| {
        config.cfg_path = startup_path.display().to_string();
        config.raft_store.raft_log_gc_tick_interval = ReadableDuration::secs(3);
        std::fs::write(&startup_path, toml::to_string(config).unwrap()).unwrap();
    });
    let config_url = format!("http://{}/config", cluster.status_addr(node_id));
    let kvengine = cluster.get_kvengine(node_id);
    let startup_capacity = kvengine.block_cache_capacity().unwrap();
    let startup_file = std::fs::read_to_string(&config_path).unwrap();

    let rt = tokio::runtime::Runtime::new().unwrap();
    rt.block_on(async {
        let http_client = Client::new();
        // Every request also changes a raftstore field and another module.
        let post_config = async |interval: &str| {
            let change = serde_json::json!({
                "raftstore.pd-store-heartbeat-tick-interval": interval,
                "raftstore.raft-log-gc-tick-interval": "7s",
                "storage.block-cache.capacity": "10%",
            });
            let req = Request::post(&config_url)
                .body(Body::from(change.to_string()))
                .unwrap();
            let resp = http_client.request(req).await.unwrap();
            let status = resp.status();
            let body = hyper::body::to_bytes(resp.into_body()).await.unwrap();
            (status, String::from_utf8(body.to_vec()).unwrap())
        };

        // A rejected request leaves the live config, its consumers and the
        // file unchanged.
        let startup_config = get_config(&http_client, &config_url).await;
        for interval in ["0s", "999us"] {
            let (status, body) = post_config(interval).await;
            assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
            assert!(
                body.contains("pd-store-heartbeat-tick-interval must be at least 1ms"),
                "{}",
                body
            );
            assert_eq!(get_config(&http_client, &config_url).await, startup_config);
            assert_eq!(kvengine.block_cache_capacity(), Some(startup_capacity));
            assert_eq!(std::fs::read_to_string(&config_path).unwrap(), startup_file);
        }

        // The lower bound is applied together with the other changes.
        let (status, body) = post_config("1ms").await;
        assert_eq!(status, StatusCode::OK, "{body}");
        let config = get_config(&http_client, &config_url).await;
        assert_eq!(
            config["raftstore"]["pd-store-heartbeat-tick-interval"],
            "1ms"
        );
        assert_eq!(config["raftstore"]["raft-log-gc-tick-interval"], "7s");
        assert!(kvengine.block_cache_capacity().unwrap() < startup_capacity);
    });
    cluster.stop();
}

#[test]
fn test_config_reload_rejects_store_heartbeat_interval_below_one_millisecond() {
    test_util::init_log_for_test();
    let node_id = alloc_node_id();
    let config_dir = tempfile::tempdir().unwrap();
    let config_path = config_dir.path().join("tikv.toml");
    let startup_path = config_path.clone();
    let mut cluster = ServerCluster::new(vec![node_id], move |_, config| {
        // See `test_config_reload_applies_the_published_file_with_the_expected_digest`.
        config.cfg_path = startup_path.display().to_string();
        config.adjust_dfs_config();
        config.memory_usage_limit = Some(ReadableSize(SysQuota::memory_limit_in_bytes() / 2));
        config.raft_store.raft_log_gc_tick_interval = ReadableDuration::secs(3);
        publish_config(&startup_path, config);
    });
    let status_addr = cluster.status_addr(node_id);
    let config_url = format!("http://{status_addr}/config");
    let kvengine = cluster.get_kvengine(node_id);
    let startup_capacity = kvengine.block_cache_capacity().unwrap();

    // Every file also changes a raftstore field and another module.
    let mut config = cluster.get_node_config(node_id).clone();
    config.raft_store.raft_log_gc_tick_interval = ReadableDuration::secs(7);
    config.storage.block_cache.capacity = Some(AbsoluteOrPercentSize::Percent(10.0));

    let rt = tokio::runtime::Runtime::new().unwrap();
    rt.block_on(async {
        let http_client = Client::new();
        // A rejected file leaves the live config and its consumers unchanged.
        let startup_config = get_config(&http_client, &config_url).await;
        for interval in [ReadableDuration::ZERO, ReadableDuration::micros(999)] {
            config.raft_store.pd_store_heartbeat_tick_interval = interval;
            let digest = publish_config(&config_path, &config);
            let (status, body) =
                put_config_reload(&http_client, &status_addr, reload_request(&digest)).await;
            assert_eq!(status, StatusCode::BAD_REQUEST);
            assert_eq!(body, serde_json::json!({ "code": "invalid_config" }));
            assert_eq!(get_config(&http_client, &config_url).await, startup_config);
            assert_eq!(kvengine.block_cache_capacity(), Some(startup_capacity));
        }

        // The lower bound is valid, but some consumers read the interval only at
        // startup, so reload requires a restart and applies none of the changes.
        config.raft_store.pd_store_heartbeat_tick_interval = ReadableDuration::millis(1);
        let digest = publish_config(&config_path, &config);
        let (status, body) =
            put_config_reload(&http_client, &status_addr, reload_request(&digest)).await;
        assert_eq!(status, StatusCode::CONFLICT);
        assert_eq!(
            body,
            serde_json::json!({
                "code": "restart_required",
                "fields": ["raftstore.pd-store-heartbeat-tick-interval"],
            })
        );
        assert_eq!(get_config(&http_client, &config_url).await, startup_config);
        assert_eq!(kvengine.block_cache_capacity(), Some(startup_capacity));
    });
    cluster.stop();
}
