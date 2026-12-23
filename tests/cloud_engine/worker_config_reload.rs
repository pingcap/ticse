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

//! `PUT /config/reload` on the two independently deployed worker roles: the
//! `tikv-worker` (native BR, analyze, checksum, compaction) and the
//! coprocessor worker (`copr-worker`, IA-backed DAG requests).

use std::path::{Path, PathBuf};

use cloud_worker::{
    CloudWorker, CommandLineOverrides, Config, StartupConfigSource, native_br::NativeBrConfig,
    resolve_config,
};
use http::StatusCode;
use hyper::{Body, Client, Request, client::HttpConnector};
use kvengine::ia::util::IaConfig;
use kvproto::coprocessor;
use protobuf::Message;
use test_cloud_server::{ServerCluster, TIKV_WORKER_MEMORY_UPPER_THRESHOLD_DEF};
use tikv::coprocessor::{
    REQ_TYPE_ANALYZE, REQ_TYPE_DAG, remote_dispatcher::encode_remote_cop_request,
};
use tikv_util::config::{AbsoluteOrPercentSize, ReadableDuration, ReadableSize};

use crate::alloc_node_id;

const BLOCKED_KEYSPACE: u32 = 4242;
const MIB: f64 = 1024.0 * 1024.0;

/// A worker started, as `tikv-worker --config` does, from a published file.
struct WorkerFixture {
    worker: CloudWorker,
    config_path: PathBuf,
    /// The settings the file was first published with.
    published: Config,
    _dir: tempfile::TempDir,
}

impl WorkerFixture {
    /// Publishes `config`, resolves the file as startup does, and starts a
    /// worker from it.
    fn start(cluster: &ServerCluster, mut config: Config) -> Self {
        let dir = tempfile::tempdir().unwrap();
        config.addr = free_local_addr();
        config.data_dir = dir.path().join("data").display().to_string();
        let config_path = dir.path().join("worker.toml");
        let contents = publish(&config_path, &config);
        let resolved = resolve_config(&contents, &CommandLineOverrides::default()).unwrap();
        assert!(
            resolved.unknown_fields.is_empty(),
            "{:?}",
            resolved.unknown_fields
        );
        let source = StartupConfigSource {
            path: config_path.clone(),
            command_line: CommandLineOverrides::default(),
        };
        let mut worker = CloudWorker::new(
            resolved.config,
            Some(source),
            2,
            cluster.get_pure_pd_client(),
        );
        worker.start();
        Self {
            worker,
            config_path,
            published: config,
            _dir: dir,
        }
    }

    /// Publishes `config` and returns its digest.
    fn publish(&self, config: &Config) -> String {
        sha256(publish(&self.config_path, config).as_bytes())
    }

    fn publish_raw(&self, contents: &str) -> String {
        std::fs::write(&self.config_path, contents).unwrap();
        sha256(contents.as_bytes())
    }

    fn startup_digest(&self) -> String {
        sha256(&std::fs::read(&self.config_path).unwrap())
    }

    async fn reload(
        &self,
        client: &Client<HttpConnector>,
        digest: &str,
    ) -> (StatusCode, serde_json::Value) {
        let req = Request::put(format!("http://{}/config/reload", self.worker.addr()))
            .body(Body::from(
                serde_json::json!({ "expected_sha256": digest }).to_string(),
            ))
            .unwrap();
        let resp = client.request(req).await.unwrap();
        let status = resp.status();
        assert_eq!(resp.headers()["Content-Type"], "application/json");
        let body = hyper::body::to_bytes(resp.into_body()).await.unwrap();
        (status, serde_json::from_slice(&body).unwrap())
    }

    /// Whether the black list rejects an HTTP remote coprocessor request of
    /// type `tp` for `keyspace_id`. A request that passes the black list
    /// fails later, since it carries no snapshot.
    async fn black_list_rejects(
        &self,
        client: &Client<HttpConnector>,
        tp: i64,
        keyspace_id: u32,
    ) -> bool {
        let mut cop_req = coprocessor::Request::default();
        cop_req.set_tp(tp);
        cop_req.mut_context().set_keyspace_id(keyspace_id);
        cop_req.mut_context().set_max_execution_duration_ms(1000);
        let body = encode_remote_cop_request(&cop_req.write_to_bytes().unwrap(), &[], &[]);
        let req = Request::post(format!("http://{}/coprocessor", self.worker.addr()))
            .body(Body::from(body))
            .unwrap();
        let resp = client.request(req).await.unwrap();
        let status = resp.status();
        let body = hyper::body::to_bytes(resp.into_body()).await.unwrap();
        status == StatusCode::FORBIDDEN && body.as_ref() == b"rejected"
    }
}

fn free_local_addr() -> String {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    listener.local_addr().unwrap().to_string()
}

fn publish(path: &Path, config: &Config) -> String {
    let contents = toml::to_string(config).unwrap();
    std::fs::write(path, &contents).unwrap();
    contents
}

fn sha256(contents: &[u8]) -> String {
    hex::encode(openssl::sha::sha256(contents))
}

/// The settings shared by both roles, pointing at the cluster's DFS.
fn base_worker_config(cluster: &ServerCluster, node_id: u16) -> Config {
    let tikv_config = cluster.get_node_config(node_id);
    let mut dfs = tikv_config.dfs.clone();
    dfs.conn_options = Default::default();
    Config {
        io_capacity: tikv::storage::config::IoCapacityConfig { enabled: false },
        cop_addr: String::new(),
        // The worker gets the cluster's mock PD client directly.
        pd: tikv_config.pd.clone(),
        security: tikv_config.security.clone(),
        dfs,
        memory_upper_threshold: TIKV_WORKER_MEMORY_UPPER_THRESHOLD_DEF,
        ..Default::default()
    }
}

#[test]
fn test_copr_worker_reload_applies_remote_cop_black_list() {
    test_util::init_log_for_test();
    let node_id = alloc_node_id();
    let mut cluster = ServerCluster::new(vec![node_id], |_, _| {});
    let mut config = base_worker_config(&cluster, node_id);
    // The coprocessor worker serves DAG requests from an IA cache on disk.
    config.cop_block_cache_size = ReadableSize::mb(16);
    config.ia = IaConfig {
        segment_size: 64 * 1024,
        mem_cap: ReadableSize::mb(8).0.into(),
        disk_cap: ReadableSize::mb(64).0.into(),
        ..Default::default()
    };
    let fixture = WorkerFixture::start(&cluster, config);
    let mut config = fixture.published.clone();

    let rt = tokio::runtime::Runtime::new().unwrap();
    rt.block_on(async {
        let client = Client::new();
        // The startup file resolves to the running config.
        let startup_digest = fixture.startup_digest();
        let (status, body) = fixture.reload(&client, &startup_digest).await;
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
        assert!(
            !fixture
                .black_list_rejects(&client, REQ_TYPE_DAG, BLOCKED_KEYSPACE)
                .await
        );

        // Until the mount has the expected content, nothing is applied.
        config.black_list.remote_cop.keyspace_ids = vec![BLOCKED_KEYSPACE];
        let digest = fixture.publish(&config);
        let (status, body) = fixture.reload(&client, &startup_digest).await;
        assert_eq!(status, StatusCode::PRECONDITION_FAILED, "{body}");
        assert_eq!(body["code"], "config_content_mismatch");
        assert_eq!(body["observed_sha256"], digest.as_str());
        assert!(
            !fixture
                .black_list_rejects(&client, REQ_TYPE_DAG, BLOCKED_KEYSPACE)
                .await
        );

        // The black list change reaches the request path without a restart.
        let (status, body) = fixture.reload(&client, &digest).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        assert_eq!(body["code"], "reloaded");
        assert_eq!(body["applied_sha256"], digest.as_str());
        assert_eq!(
            body["changed_fields"],
            serde_json::json!(["black-list.remote-cop.keyspace-ids"])
        );
        assert!(
            fixture
                .black_list_rejects(&client, REQ_TYPE_DAG, BLOCKED_KEYSPACE)
                .await
        );
        assert!(
            !fixture
                .black_list_rejects(&client, REQ_TYPE_DAG, BLOCKED_KEYSPACE + 1)
                .await
        );
        // Only the remote-cop entry was changed.
        assert!(
            !fixture
                .black_list_rejects(&client, REQ_TYPE_ANALYZE, BLOCKED_KEYSPACE)
                .await
        );
        let (_, body) = fixture.reload(&client, &digest).await;
        assert_eq!(body["code"], "unchanged");

        // A restart-only change rejects the whole file, including its black
        // list change. The block cache is sized when the worker starts.
        let mut mixed = config.clone();
        mixed.black_list.remote_cop.keyspace_ids.clear();
        mixed.cop_block_cache_size = ReadableSize::mb(32);
        let mixed_digest = fixture.publish(&mixed);
        let (status, body) = fixture.reload(&client, &mixed_digest).await;
        assert_eq!(status, StatusCode::CONFLICT, "{body}");
        assert_eq!(
            body,
            serde_json::json!({
                "code": "restart_required",
                "fields": ["cop-block-cache-size"],
            })
        );
        assert!(
            fixture
                .black_list_rejects(&client, REQ_TYPE_DAG, BLOCKED_KEYSPACE)
                .await
        );

        // A misspelled setting would silently reset the black list; reject it.
        let typo = toml::to_string(&config)
            .unwrap()
            .replace("[black-list.remote-cop]", "[black-list.remote-coprocessor]");
        let typo_digest = fixture.publish_raw(&typo);
        let (status, body) = fixture.reload(&client, &typo_digest).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
        assert_eq!(body, serde_json::json!({ "code": "invalid_config" }));
        assert!(
            fixture
                .black_list_rejects(&client, REQ_TYPE_DAG, BLOCKED_KEYSPACE)
                .await
        );

        // Files that the worker could not start with are invalid, not restart
        // candidates, and their live black list and restore rate changes are
        // not applied, by a reload or by the native BR reread: IA options and
        // disk capacities that the IA manager rejects, and a gRPC address that
        // startup cannot parse.
        assert_eq!(fixture.worker.native_br_global_speed_limit(), f64::INFINITY);
        let mut unblock = config.clone();
        unblock.black_list.remote_cop.keyspace_ids.clear();
        unblock.native_br.restore_rate_limit.enable = true;
        unblock.native_br.restore_rate_limit.max_throughput = ReadableSize::mb(24);
        let mut negative_ratio = unblock.clone();
        negative_ratio.ia.cache_cap_to_total_data_size_ratio = -0.25;
        let mut infinite_ratio = unblock.clone();
        infinite_ratio.ia.cache_cap_to_total_data_size_ratio = f64::INFINITY;
        let mut host_cop_addr = unblock.clone();
        host_cop_addr.cop_addr = "localhost:9500".to_owned();
        let mut negative_disk_cap = unblock.clone();
        negative_disk_cap.ia.disk_cap = AbsoluteOrPercentSize::Percent(-1.0);
        let mut over_i64_disk_cap = unblock.clone();
        over_i64_disk_cap.ia.disk_cap = ReadableSize(1 << 63).into();
        for invalid in [
            negative_ratio,
            infinite_ratio,
            negative_disk_cap,
            over_i64_disk_cap,
            host_cop_addr,
        ] {
            let digest = fixture.publish(&invalid);
            let (status, body) = fixture.reload(&client, &digest).await;
            assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
            assert_eq!(body, serde_json::json!({ "code": "invalid_config" }));
            fixture.worker.reread_native_br_config();
            assert_eq!(fixture.worker.native_br_global_speed_limit(), f64::INFINITY);
            assert!(
                fixture
                    .black_list_rejects(&client, REQ_TYPE_DAG, BLOCKED_KEYSPACE)
                    .await
            );
        }

        // Valid values of the same settings need a restart.
        let mut valid_ratio = unblock.clone();
        valid_ratio.ia.cache_cap_to_total_data_size_ratio = 0.5;
        let mut valid_disk_cap = unblock.clone();
        valid_disk_cap.ia.disk_cap = ReadableSize::mb(128).into();
        let mut ipv6_cop_addr = unblock.clone();
        ipv6_cop_addr.cop_addr = "[::1]:9500".to_owned();
        for (restart_only, field) in [
            (valid_ratio, "ia.cache-cap-to-total-data-size-ratio"),
            (valid_disk_cap, "ia.disk-cap"),
            (ipv6_cop_addr, "cop-addr"),
        ] {
            let digest = fixture.publish(&restart_only);
            let (status, body) = fixture.reload(&client, &digest).await;
            assert_eq!(status, StatusCode::CONFLICT, "{body}");
            assert_eq!(
                body,
                serde_json::json!({ "code": "restart_required", "fields": [field] })
            );
            fixture.worker.reread_native_br_config();
            assert_eq!(fixture.worker.native_br_global_speed_limit(), f64::INFINITY);
            assert!(
                fixture
                    .black_list_rejects(&client, REQ_TYPE_DAG, BLOCKED_KEYSPACE)
                    .await
            );
        }

        // Republishing the applied file confirms nothing else changed.
        let digest = fixture.publish(&config);
        let (_, body) = fixture.reload(&client, &digest).await;
        assert_eq!(body["code"], "unchanged");
    });
    fixture.worker.shutdown();
    cluster.stop();
}

#[test]
fn test_tikv_worker_reload_applies_native_br_rate_limit_and_analyze_black_list() {
    test_util::init_log_for_test();
    let node_id = alloc_node_id();
    let mut cluster = ServerCluster::new(vec![node_id], |_, _| {});
    // The tikv-worker runs without IA.
    let fixture = WorkerFixture::start(&cluster, base_worker_config(&cluster, node_id));
    let mut config = fixture.published.clone();
    assert_eq!(fixture.worker.native_br_global_speed_limit(), f64::INFINITY);

    let rt = tokio::runtime::Runtime::new().unwrap();
    rt.block_on(async {
        let client = Client::new();
        // Throttle restores and stop analyze offload for one keyspace.
        config.native_br.restore_rate_limit.enable = true;
        config.native_br.restore_rate_limit.max_throughput = ReadableSize::mb(10);
        config.black_list.analyze.keyspace_ids = vec![BLOCKED_KEYSPACE];
        let digest = fixture.publish(&config);
        let (status, body) = fixture.reload(&client, &digest).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        assert_eq!(
            body["changed_fields"],
            serde_json::json!([
                "black-list.analyze.keyspace-ids",
                "native-br.restore-rate-limit.enable",
                "native-br.restore-rate-limit.max-throughput",
            ])
        );
        assert_eq!(fixture.worker.native_br_global_speed_limit(), 10.0 * MIB);
        assert!(
            fixture
                .black_list_rejects(&client, REQ_TYPE_ANALYZE, BLOCKED_KEYSPACE)
                .await
        );

        // A mixed file is rejected by the request and also skipped by the
        // background native BR reread, so no part of it is applied. Runtime
        // threads are created when the worker starts.
        let mut mixed = config.clone();
        mixed.native_br.restore_rate_limit.max_throughput = ReadableSize::mb(20);
        mixed.thread_pool_size_factor = 2.0;
        let mixed_digest = fixture.publish(&mixed);
        let (status, body) = fixture.reload(&client, &mixed_digest).await;
        assert_eq!(status, StatusCode::CONFLICT, "{body}");
        assert_eq!(
            body["fields"],
            serde_json::json!(["thread-pool-size-factor"])
        );
        fixture.worker.reread_native_br_config();
        assert_eq!(fixture.worker.native_br_global_speed_limit(), 10.0 * MIB);

        // A native BR settings change is still applied by the background
        // reread, as before reload existed; a reload then confirms it.
        config.native_br.restore_rate_limit.max_throughput = ReadableSize::mb(30);
        let digest = fixture.publish(&config);
        fixture.worker.reread_native_br_config();
        assert_eq!(fixture.worker.native_br_global_speed_limit(), 30.0 * MIB);
        let (status, body) = fixture.reload(&client, &digest).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        assert_eq!(body["code"], "unchanged");

        // A startup-only native BR setting needs a restart and is not reread.
        config.native_br.restore_concurrency_per_core = 4.0;
        config.native_br.restore_rate_limit.max_throughput = ReadableSize::mb(40);
        let digest = fixture.publish(&config);
        fixture.worker.reread_native_br_config();
        assert_eq!(fixture.worker.native_br_global_speed_limit(), 30.0 * MIB);
        let (status, body) = fixture.reload(&client, &digest).await;
        assert_eq!(status, StatusCode::CONFLICT, "{body}");
        assert_eq!(
            body["fields"],
            serde_json::json!(["native-br.restore-concurrency-per-core"])
        );
        assert_eq!(fixture.worker.native_br_global_speed_limit(), 30.0 * MIB);
        config.native_br.restore_concurrency_per_core = 1.0;
        config.native_br.restore_rate_limit.max_throughput = ReadableSize::mb(30);

        // Native BR settings that the background reread used to apply, but
        // whose consumers are built at startup, need a restart, alone or
        // together with live settings; the reread skips them too.
        for legacy in [
            |config: &mut Config| {
                config.native_br.instant_backup_timeout = ReadableDuration::minutes(7)
            },
            |config: &mut Config| config.native_br.restore_cache_for_decompressed_wal_chunks = true,
        ] {
            let mut alone = config.clone();
            legacy(&mut alone);
            let mut with_live = alone.clone();
            with_live.native_br.restore_rate_limit.max_throughput = ReadableSize::mb(50);
            for file in [alone, with_live] {
                let digest = fixture.publish(&file);
                fixture.worker.reread_native_br_config();
                let (status, body) = fixture.reload(&client, &digest).await;
                assert_eq!(status, StatusCode::CONFLICT, "{body}");
                assert_eq!(body["code"], "restart_required");
                assert_eq!(fixture.worker.native_br_global_speed_limit(), 30.0 * MIB);
            }
        }

        // A file that changes live native BR settings together with the black
        // list is skipped by the reread and applied by a reload.
        config.native_br.restore_rate_limit.max_throughput = ReadableSize::mb(60);
        config.black_list.analyze.keyspace_ids.clear();
        let digest = fixture.publish(&config);
        fixture.worker.reread_native_br_config();
        assert_eq!(fixture.worker.native_br_global_speed_limit(), 30.0 * MIB);
        let (status, body) = fixture.reload(&client, &digest).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        assert_eq!(body["code"], "reloaded");
        assert_eq!(fixture.worker.native_br_global_speed_limit(), 60.0 * MIB);
        assert!(
            !fixture
                .black_list_rejects(&client, REQ_TYPE_ANALYZE, BLOCKED_KEYSPACE)
                .await
        );

        // A zero restore timeout would fail later restores or exit the worker.
        // Neither the reread nor a reload applies it or the live rate limit
        // published with it.
        for zero_timeout in [
            |config: &mut NativeBrConfig| {
                config.restore_timeout_restore_snapshot = ReadableDuration::ZERO
            },
            |config: &mut NativeBrConfig| config.restore_timeout_fetch_wal = ReadableDuration::ZERO,
            |config: &mut NativeBrConfig| {
                config.restore_timeout_wait_flush = ReadableDuration::ZERO
            },
            |config: &mut NativeBrConfig| {
                config.restore_timeout_pd_control = ReadableDuration::ZERO
            },
            |config: &mut NativeBrConfig| {
                config.restore_rate_limit.store_req_timeout = ReadableDuration::ZERO
            },
        ] {
            let mut invalid = config.clone();
            invalid.native_br.restore_rate_limit.max_throughput = ReadableSize::mb(70);
            zero_timeout(&mut invalid.native_br);
            let digest = fixture.publish(&invalid);
            fixture.worker.reread_native_br_config();
            assert_eq!(fixture.worker.native_br_global_speed_limit(), 60.0 * MIB);
            let (status, body) = fixture.reload(&client, &digest).await;
            assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
            assert_eq!(body, serde_json::json!({ "code": "invalid_config" }));
            assert_eq!(fixture.worker.native_br_global_speed_limit(), 60.0 * MIB);
            // The applied settings, including the timeout, are still those of
            // the previous file.
            let digest = fixture.publish(&config);
            let (_, body) = fixture.reload(&client, &digest).await;
            assert_eq!(body["code"], "unchanged");
        }

        // Files that the worker could not run are invalid, not restart
        // candidates, and nothing in them is applied: a split factor that
        // restores divide by, an online snapshot attempt timeout that fails
        // every online snapshot, addresses and a compression level that startup
        // parses, a misspelled master key field, and a NaN, which the comparison
        // cannot tell from infinity.
        let mut live = config.clone();
        live.black_list.analyze.keyspace_ids = vec![BLOCKED_KEYSPACE];
        live.native_br.restore_rate_limit.max_throughput = ReadableSize::mb(70);
        let mut zero_split_factor = live.clone();
        zero_split_factor
            .native_br
            .restore_coarse_split_regions_factor = 0;
        let mut zero_attempt_timeout = live.clone();
        zero_attempt_timeout
            .native_br
            .online_snapshot_attempt_timeout = ReadableDuration::ZERO;
        let mut bad_addr = live.clone();
        bad_addr.addr = "not-an-address".to_owned();
        let mut bad_cop_addr = live.clone();
        bad_cop_addr.cop_addr = "127.0.0.1:port".to_owned();
        let mut bad_compression = live.clone();
        bad_compression.dfs.zstd_compression_level = "high".to_owned();
        let mut invalid_files: Vec<_> = [
            zero_split_factor,
            zero_attempt_timeout,
            bad_addr,
            bad_cop_addr,
            bad_compression,
        ]
        .iter()
        .map(|file| toml::to_string(file).unwrap())
        .collect();
        let mut misspelled_master_key = toml::Value::try_from(&live).unwrap();
        misspelled_master_key["security"]["encryption"]["previous-master-key"]
            .as_table_mut()
            .unwrap()
            .insert("paht".to_owned(), "/k".into());
        invalid_files.push(toml::to_string(&misspelled_master_key).unwrap());
        let mut nan_limiter = toml::Value::try_from(&live).unwrap();
        nan_limiter["write-sst-limiter"]
            .as_table_mut()
            .unwrap()
            .insert("global-concurrency-factor".to_owned(), f64::NAN.into());
        invalid_files.push(toml::to_string(&nan_limiter).unwrap());
        for contents in invalid_files {
            let digest = fixture.publish_raw(&contents);
            let (status, body) = fixture.reload(&client, &digest).await;
            assert_eq!(status, StatusCode::BAD_REQUEST, "{body}\n{contents}");
            assert_eq!(body, serde_json::json!({ "code": "invalid_config" }));
            fixture.worker.reread_native_br_config();
            assert_eq!(fixture.worker.native_br_global_speed_limit(), 60.0 * MIB);
            assert!(
                !fixture
                    .black_list_rejects(&client, REQ_TYPE_ANALYZE, BLOCKED_KEYSPACE)
                    .await
            );
        }
    });
    fixture.worker.shutdown();
    cluster.stop();
}
