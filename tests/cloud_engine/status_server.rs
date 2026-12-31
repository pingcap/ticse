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

use std::{io, time::Duration};

use bytes::Bytes;
use http::StatusCode;
use hyper::{Body, Client, Request};
use kvproto::coprocessor::DelegateResponse;
use pd_client::PdClient;
use protobuf::Message;
use test_cloud_server::{ServerCluster, ServerClusterBuilder};
use tikv_util::{
    config::{AbsoluteOrPercentSize, ReadableDuration, ReadableSize},
    logger::get_log_level,
    sys::SysQuota,
};

use crate::{alloc_node_id, i_to_key, i_to_val};

#[test]
fn test_status_and_worker_listeners_only_serve_http1() {
    test_util::init_log_for_test();
    let node_id = alloc_node_id();
    let cluster = ServerClusterBuilder::new(vec![node_id], |_, _| {})
        .pd_server_cnt(1)
        .tikv_worker_cnt(1)
        .build_ext();
    let status = cluster.status_addr(node_id);
    let worker = cluster.tikv_worker_endpoints().pop().unwrap();

    tokio::runtime::Runtime::new().unwrap().block_on(async {
        let http1 = Client::new();
        let http2 = Client::builder().http2_only(true).build_http::<Body>();
        for url in [
            format!("http://{status}/status"),
            format!("http://{worker}/healthz"),
        ] {
            // Plain TCP has no ALPN. Reject HTTP/2 prior knowledge at the listener.
            let uri = url.parse::<http::Uri>().unwrap();
            let result = tokio::time::timeout(Duration::from_secs(5), http2.get(uri.clone()))
                .await
                .expect("HTTP/2 connection did not terminate");
            result.expect_err("listener accepted HTTP/2");

            let response = http1.get(uri).await.unwrap();
            assert_eq!(response.status(), StatusCode::OK, "{url}");
            assert_eq!(response.version(), http::Version::HTTP_11);
        }
    });
}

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

        // At the valid lower bound, the queued interval and restart-only raft
        // setting go through normal admission. Neither can be applied by reload.
        mixed.resource_control.stats_interval = ReadableDuration::millis(1);
        mixed.raft_store.raft_log_gc_threshold += 1;
        let mixed_digest = publish_config(&config_path, &mixed);
        let (status, body) =
            put_config_reload(&http_client, &status_addr, reload_request(&mixed_digest)).await;
        assert_eq!(status, StatusCode::CONFLICT);
        assert_eq!(
            body,
            serde_json::json!({
                "code": "restart_required",
                "fields": ["raftstore.raft-log-gc-threshold", "resource-control.stats-interval"],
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
fn test_dfs_gc_inventory_includes_published_export_only_on_versioned_request() {
    use kvproto::raft_cmdpb::RaftCmdRequest;
    use rfstore::store::{
        CustomBuilder, DfsGcRoots, DfsGcSnapshot, peer_storage::load_engine_meta,
    };

    test_util::init_log_for_test();
    let node_id = alloc_node_id();
    let mut cluster = ServerCluster::new(vec![node_id], |_, _| {});
    let mut client = cluster.new_client();
    client.put_kv(0..1, i_to_key, i_to_val);
    let region_id = client.get_region_id(&i_to_key(0));
    let ctx = client.new_rpc_ctx(region_id, b"").unwrap();
    let peer = ctx.get_peer();
    let meta = load_engine_meta(&cluster.get_rfengine(node_id), peer.store_id, peer.id).unwrap();

    // Publish a snapshot location and an SST that the online shard does not own.
    let mut update = rfenginepb::RaftLogBackupStateUpdate::new();
    update.previous_revision = meta.raft_log_backup_revision;
    let export = update.mut_state();
    export.epoch_version = meta.ver;
    export.exported_index = meta.data_sequence;
    export.nop_after_index = meta.data_sequence;
    let snapshot = export.mut_initial_snapshot();
    snapshot.index = meta.data_sequence;
    snapshot.segment_meta_id = 101;
    snapshot.ordinal = 2;
    let file_id = 123456789;
    export.dependency_objects.push(rfenginepb::FileDependency {
        file_type: kvengine::dfs::FileType::Sst as u32,
        file_id,
        index: meta.data_sequence,
        ..Default::default()
    });
    let mut builder = CustomBuilder::new();
    builder.set_raft_log_backup_state_update(&update);
    let mut request = RaftCmdRequest::new();
    request.mut_header().region_id = region_id;
    request.mut_header().set_peer(peer.clone());
    request
        .mut_header()
        .set_region_epoch(ctx.get_region_epoch().clone());
    request.set_custom_request(builder.build());
    let response = cluster.send_raft_command(request).unwrap();
    assert!(!response.get_header().has_error(), "{:?}", response);

    let url = format!("http://{}/kvengine/files", cluster.status_addr(node_id));
    tokio::runtime::Runtime::new().unwrap().block_on(async {
        let client = Client::new();
        let response = client.get(url.parse().unwrap()).await.unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        assert!(!response.headers().contains_key("x-cse-dfs-gc-roots"));
        let body = hyper::body::to_bytes(response.into_body()).await.unwrap();
        let files: Vec<(u64, Vec<u64>)> = serde_json::from_slice(&body).unwrap();
        assert!(!files.iter().any(|(_, ids)| ids.contains(&file_id)));

        let url = format!("{url}?dfs_gc_roots=2");
        let response = client.get(url.parse().unwrap()).await.unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(response.headers()["x-cse-dfs-gc-roots"], "2");
        let body = hyper::body::to_bytes(response.into_body()).await.unwrap();
        let roots: DfsGcRoots = serde_json::from_slice(&body).unwrap();
        assert!(
            roots
                .files
                .iter()
                .any(|(id, ids)| *id == region_id && ids.contains(&file_id))
        );
        assert_eq!(
            roots.snapshots,
            [DfsGcSnapshot {
                region_id,
                segment_meta_id: 101,
                ordinal: 2,
                index: meta.data_sequence,
            }]
        );
    });
    cluster.stop();
}
