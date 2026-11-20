// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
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

use std::{
    sync::{Mutex, mpsc},
    time::Duration,
};

use api_version::ApiV2;
use http::StatusCode;
use hyper::Client;
use kvproto::{errorpb, kvrpcpb::Op};
use protobuf::Message;
use test_cloud_server::{ServerCluster, alloc_node_id, util::Mutation};
use tikv_util::{config::ReadableDuration, http::CONTENT_TYPE_PROTOBUF};

use super::FailpointGuard;

fn pause_once(name: &'static str) -> (mpsc::Receiver<()>, mpsc::SyncSender<()>, FailpointGuard) {
    let (entered_tx, entered_rx) = mpsc::sync_channel(1);
    let (resume_tx, resume_rx) = mpsc::sync_channel(1);
    let resume_rx = Mutex::new(Some(resume_rx));
    let guard = FailpointGuard::new().cfg_callback(name, move || {
        let Some(resume_rx) = resume_rx.lock().unwrap().take() else {
            return;
        };
        if entered_tx.send(()).is_ok() {
            // Dropping the sender also releases the worker on test failure.
            match resume_rx.recv_timeout(Duration::from_secs(30)) {
                Ok(()) | Err(mpsc::RecvTimeoutError::Disconnected) => {}
                Err(mpsc::RecvTimeoutError::Timeout) => panic!("timed out resuming {}", name),
            }
        }
    });
    (entered_rx, resume_tx, guard)
}

fn snapshot_leader_check_fixture() -> (ServerCluster, String, u64, u64) {
    let node_id = alloc_node_id();
    let cluster = ServerCluster::new(vec![node_id], |_, config| {
        config.raft_store.raft_store_max_leader_lease = ReadableDuration::secs(0);
    });
    // A committed write ensures the leader has applied its current term.
    let mut client = cluster.new_client();
    let keyspace_id = 42;
    client.split_keyspace(keyspace_id);
    let key = [
        ApiV2::get_txn_keyspace_prefix(keyspace_id).as_slice(),
        b"key",
    ]
    .concat();
    client
        .kv_mutate(vec![Mutation {
            op: Op::Put,
            key: key.clone().into(),
            value: b"value".as_slice().into(),
            ..Default::default()
        }])
        .unwrap();
    let shard_id = client.get_region_id(&key);
    let shard = cluster.get_kvengine(node_id).get_shard(shard_id).unwrap();
    let addr = cluster.status_addr(node_id);
    (cluster, addr, shard_id, shard.ver)
}

#[test]
fn test_snapshot_read_index_error_uses_http_error() {
    let (_cluster, addr, shard_id, shard_ver) = snapshot_leader_check_fixture();
    let query = format!("shard_ver={shard_ver}");
    let endpoints = [
        format!("snapshot/{shard_id}?{query}&start_ts={}", u64::MAX),
        format!("online-snapshot/capture/{shard_id}?{query}&branch_ts=1"),
        format!("online-snapshot/file-refs/{shard_id}?{query}"),
    ];
    let _guard = FailpointGuard::new().cfg("before_propose_readindex", "return(false)");

    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(async {
        let client = Client::new();
        for endpoint in endpoints {
            let uri = format!("http://{addr}/kvengine/{endpoint}");
            let response = client.get(uri.parse().unwrap()).await.unwrap();
            assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
            assert_eq!(
                response.headers()[http::header::CONTENT_TYPE],
                CONTENT_TYPE_PROTOBUF
            );
            let body = hyper::body::to_bytes(response.into_body()).await.unwrap();
            let mut error = errorpb::Error::default();
            error.merge_from_bytes(&body).unwrap();
            assert!(
                error
                    .get_message()
                    .contains("can not read due to injected failure")
            );
        }
    });
}

#[test]
fn test_snapshot_read_index_timeout_uses_http_error() {
    let (_cluster, addr, shard_id, shard_ver) = snapshot_leader_check_fixture();
    let uri: hyper::Uri = format!(
        "http://{addr}/kvengine/online-snapshot/file-refs/{shard_id}?shard_ver={shard_ver}"
    )
    .parse()
    .unwrap();
    let (paused, resume, guard) = pause_once("before_propose_readindex");

    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(async {
        let client = Client::new();
        let response = tokio::time::timeout(Duration::from_secs(15), client.get(uri.clone()))
            .await
            .expect("the server should time out the stalled leader check")
            .unwrap();
        paused.try_recv().expect("read index must still be paused");
        assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
        let body = hyper::body::to_bytes(response.into_body()).await.unwrap();
        assert!(
            std::str::from_utf8(&body)
                .unwrap()
                .contains("check leader timed out")
        );

        resume.send(()).unwrap();
        drop(guard);
        let response = tokio::time::timeout(Duration::from_secs(15), client.get(uri))
            .await
            .expect("the retry should proceed after the timed-out request returns")
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
    });
}
