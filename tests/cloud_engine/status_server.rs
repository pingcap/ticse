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
use kvengine::config::LocalCompactionAdmissionMode;
use kvproto::coprocessor::DelegateResponse;
use pd_client::PdClient;
use protobuf::Message;
use test_cloud_server::{MajorCompactionTarget, ServerCluster, must_wait};
use tikv_util::config::ReadableDuration;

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

#[test]
fn test_local_compaction_admission_enforce_runs_policy_without_enforcing_limit() {
    test_util::init_log_for_test();
    let node = alloc_node_id();
    let mut cluster = ServerCluster::new(vec![node], |_, cfg| {
        cfg.resource_control.enabled = false;
        cfg.rocksdb.max_background_jobs = 4;
        cfg.dfs.remote_compactor_addr.clear();
        let admission = &mut cfg.kvengine.local_compaction_admission;
        admission.mode = LocalCompactionAdmissionMode::Enforce;
        admission.stall_timeout = ReadableDuration::secs(300);
    });
    let mut client = cluster.new_client();
    client.put_kv(0..10, i_to_key, i_to_val);
    let region = client.get_region_id(&i_to_key(0));
    let engine = cluster.get_kvengine(node);
    let rt = tokio::runtime::Runtime::new().unwrap();
    let addr = cluster.status_addr(node);
    let uri = format!("http://{addr}/metrics")
        .parse::<http::Uri>()
        .unwrap();
    let http = Client::new();
    let scrape = || {
        rt.block_on(async {
            let response = http.get(uri.clone()).await.unwrap();
            assert_eq!(response.status(), StatusCode::OK);
            let body = hyper::body::to_bytes(response.into_body()).await.unwrap();
            String::from_utf8(body.to_vec()).unwrap()
        })
    };
    let limit = "tikv_server_local_compaction_proposed_limit 0";
    let pressure_5s = "tikv_server_local_compaction_cpu_pressure_ratio{window=\"5s\"} ";
    let pressure_60s = "tikv_server_local_compaction_cpu_pressure_ratio{window=\"60s\"} ";
    let sample_age = "tikv_server_local_compaction_cpu_sample_age_seconds ";
    let decision = "tikv_server_local_compaction_decision{reason=\"";

    // With resource control disabled, the live store still publishes CPU pressure.
    must_wait(
        || {
            let metrics = scrape();
            let has_finite_sample = |prefix: &str| {
                metrics
                    .lines()
                    .find_map(|line| line.strip_prefix(prefix)?.parse::<f64>().ok())
                    .is_some_and(f64::is_finite)
            };
            let active_reasons = metrics
                .lines()
                .filter_map(|line| line.strip_prefix(decision))
                .filter(|sample| {
                    sample
                        .split_once('"')
                        .is_some_and(|(_, tail)| tail == "} 1")
                })
                .count();
            metrics.lines().any(|line| line == limit)
                && has_finite_sample(pressure_5s)
                && metrics.lines().any(|line| line.starts_with(pressure_60s))
                && has_finite_sample(sample_age)
                && active_reasons == 1
        },
        30,
        || "local compaction admission gauges were not visible as expected in /metrics".to_owned(),
    );

    // The same store must still run a real local major compaction with K=0.
    cluster.flush_memtable(region).unwrap();
    assert!(cluster.wait_for_memtable_flushed(region, Duration::from_secs(30)));
    cluster.request_major_compaction(
        MajorCompactionTarget::Region(region),
        false,
        Duration::from_secs(30),
    );
    must_wait(
        || engine.get_shard_stat(region).is_major_compacted(),
        30,
        || "local major compaction did not complete with a proposed limit of zero".to_owned(),
    );
    assert!(
        rt.block_on(engine.observe_compaction())
            .unwrap()
            .last_success_at
            .is_some()
    );
    assert!(scrape().lines().any(|line| line == limit));
    cluster.stop();
}
