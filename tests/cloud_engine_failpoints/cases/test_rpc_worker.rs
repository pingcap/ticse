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
    collections::HashMap,
    sync::{Arc, Condvar, Mutex, mpsc},
    thread,
    time::Duration,
};

use api_version::ApiV2;
use bytes::Bytes;
use futures::{SinkExt, StreamExt, executor::block_on};
use grpcio::{
    CallOption, GrpcSlice, Marshaller, MetadataBuilder, Method as GrpcMethod, MethodType,
    RpcStatusCode, WriteFlags,
};
use hyper::Method;
use kvproto::tikvpb::{BatchCommandsRequest, BatchCommandsRequestRequest, BatchCommandsResponse};
use security::{RestfulClient, SecurityManager};
use test_cloud_server::{ServerCluster, own_threads};
use tikv::server::config::RpcWorkerTasks;
use tikv_util::config::ReadableSize;

use super::{FailpointGuard, alloc_node_id};

#[derive(Default)]
struct CodecState {
    active: usize,
    max_active: usize,
    release_one: bool,
    released: bool,
}

#[derive(Default)]
struct CodecGate(Arc<(Mutex<CodecState>, Condvar)>);

impl CodecGate {
    fn enter(
        state: &Arc<(Mutex<CodecState>, Condvar)>,
        tx: &mpsc::Sender<(&str, String)>,
        kind: &'static str,
    ) {
        let name = thread::current().name().unwrap_or_default().to_owned();
        let mut current = state.0.lock().unwrap();
        current.active += 1;
        current.max_active = current.max_active.max(current.active);
        tx.send((kind, name)).unwrap();
        let (mut current, timeout) = state
            .1
            .wait_timeout_while(current, Duration::from_secs(20), |current| {
                !current.released && !current.release_one
            })
            .unwrap();
        assert!(!timeout.timed_out(), "codec gate was not released");
        current.release_one = false;
        current.active -= 1;
    }

    fn release_one(&self) {
        self.0.0.lock().unwrap().release_one = true;
        self.0.1.notify_all();
    }

    fn release_all(&self) {
        self.0.0.lock().unwrap().released = true;
        self.0.1.notify_all();
    }
}

impl Drop for CodecGate {
    fn drop(&mut self) {
        self.release_all();
    }
}

fn set_concurrency(status_addr: String, limit: usize) {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    runtime.block_on(async move {
        let mut client = RestfulClient::new(
            "heavy-codec-concurrency",
            vec![status_addr],
            Arc::new(SecurityManager::default()),
        )
        .unwrap();
        client.set_retry_on_server_error(false);
        let change = HashMap::from([(
            "server.rpc-worker.heavy-codec-max-concurrency",
            limit.to_string(),
        )]);
        client
            .request(
                "config",
                Method::POST,
                Some(Bytes::from(serde_json::to_vec(&change).unwrap())),
            )
            .await
            .unwrap();
    });
}

#[test]
fn test_heavy_codec_shares_execution_limit_across_directions_and_keyspaces() {
    // Shared workers do what `rpc_worker` chooses here.
    let _own_threads = own_threads();
    let node_id = alloc_node_id();
    let cluster = ServerCluster::new(vec![node_id], |_, config| {
        config.readpool.unified.min_thread_count = 4;
        config.readpool.unified.max_thread_count = 4;
        config.readpool.unified.keyspace_fairness.enabled = true;
        // Both transport tasks stay on CQ. Codec admission is independent.
        config.server.rpc_worker.tasks = RpcWorkerTasks::HEAVY_CODEC;
        config.server.rpc_worker.heavy_codec_threshold = ReadableSize::kb(1);
        config.server.rpc_worker.heavy_codec_max_concurrency = Some(2);
        config
            .server
            .rpc_worker
            .heavy_codec_backlog_limit_per_keyspace = 8;
    });
    let mut client = cluster.new_client();
    let value = vec![b'v'; 4096];
    let keys: Vec<_> = (0..6)
        .map(|id| {
            let mut key = ApiV2::get_txn_keyspace_prefix(42 + id);
            key.extend(vec![b'k'; if id % 2 == 0 { 16 } else { 2048 }]);
            key
        })
        .collect();
    for key in &keys {
        client.put_kv(0..1, |_| key.clone(), |_| value.clone());
    }
    let read_ts = client.get_ts().into_inner();
    let kv_client = client.get_kv_client(cluster.get_store_id(node_id));

    // Reuse the running server after shrinking the global cap online. Each
    // phase mixes large responses with large requests in separate keyspaces.
    for limit in [2, 1] {
        set_concurrency(cluster.status_addr(node_id), limit);
        let gate = CodecGate::default();
        let (entered_tx, entered_rx) = mpsc::channel();
        let (waiting_tx, waiting_rx) = mpsc::channel();
        let mut guard =
            FailpointGuard::new().cfg_callback("rpc_worker_codec_semaphore_waiting", move || {
                waiting_tx.send(()).unwrap();
            });
        for (name, kind) in [
            ("rpc_worker_heavy_codec_before_decode", "decode"),
            ("rpc_worker_heavy_codec_before_encode", "encode"),
        ] {
            let state = gate.0.clone();
            let tx = entered_tx.clone();
            guard = guard.cfg_callback(name, move || CodecGate::enter(&state, &tx, kind));
        }
        let next_codec = || {
            let (kind, name) = entered_rx
                .recv_timeout(Duration::from_secs(5))
                .expect("no codec acquired the execution permit");
            assert!(
                name.starts_with("unified-read-pool"),
                "codec ran on {}",
                name
            );
            kind
        };

        let mut streams = Vec::new();
        for (id, key) in keys.iter().enumerate() {
            let keyspace_id = 42 + id as u32;
            let region = client.get_region_by_key(key);
            let mut context = client.new_rpc_ctx(region.id, key).unwrap();
            context.set_keyspace_id(keyspace_id);
            let mut metadata = MetadataBuilder::with_capacity(1);
            metadata
                .add_str("tikv-keyspace-id", &keyspace_id.to_string())
                .unwrap();
            let (mut sender, receiver) = kv_client
                .batch_commands_opt(
                    CallOption::default()
                        .headers(metadata.build())
                        .timeout(Duration::from_secs(30)),
                )
                .unwrap();
            let mut command = BatchCommandsRequestRequest::default();
            command.mut_get().set_context(context);
            command.mut_get().set_key(key.clone());
            command.mut_get().set_version(read_ts);
            let mut request = BatchCommandsRequest::default();
            request.mut_request_ids().push(id as u64);
            request.mut_requests().push(command);
            block_on(sender.send((request, WriteFlags::default()))).unwrap();
            streams.push((sender, receiver));
            if id < limit {
                // A short request first holds an encode permit, and a long
                // request then holds a decode permit when the cap is two.
                assert_eq!(next_codec(), if id % 2 == 0 { "encode" } else { "decode" });
            }
        }

        // Every remaining request reached a failed try_acquire. Backlog slots
        // cannot contend here: each keyspace has only one submitted body.
        for _ in limit..keys.len() {
            waiting_rx
                .recv_timeout(Duration::from_secs(5))
                .expect("excess codec did not wait for execution capacity");
        }
        {
            let current = gate.0.0.lock().unwrap();
            assert_eq!(current.active, limit);
            assert_eq!(current.max_active, limit);
        }
        assert_eq!(
            entered_rx.try_recv().unwrap_err(),
            mpsc::TryRecvError::Empty
        );

        // Releasing one holder must admit a waiter without releasing the
        // other holders or letting the active count exceed the cap.
        gate.release_one();
        next_codec();
        assert_eq!(gate.0.0.lock().unwrap().active, limit);
        gate.release_all();

        for (id, (mut sender, mut receiver)) in streams.into_iter().enumerate() {
            let response = block_on(receiver.next()).unwrap().unwrap();
            assert_eq!(response.get_request_ids(), &[id as u64]);
            assert_eq!(response.responses.len(), 1);
            let get = response.responses[0].get_get();
            assert!(!get.has_region_error(), "{:?}", get.get_region_error());
            assert!(!get.has_error(), "{:?}", get.get_error());
            assert_eq!(get.get_value(), value);
            block_on(sender.close()).unwrap();
            assert!(block_on(receiver.next()).is_none());
        }
        let current = gate.0.0.lock().unwrap();
        assert_eq!(current.active, 0);
        assert_eq!(current.max_active, limit);
        drop(current);
        drop(guard);
    }
}

#[test]
fn test_heavy_decode_failure_after_request_eof_cancels_rpc_with_pending_response() {
    // Shared workers do what `rpc_worker` chooses here.
    let _own_threads = own_threads();
    let node_id = alloc_node_id();
    let cluster = ServerCluster::new(vec![node_id], |_, config| {
        config.readpool.unified.min_thread_count = 4;
        config.readpool.unified.max_thread_count = 4;
        config.readpool.unified.keyspace_fairness.enabled = true;
        // Keep receiving on CQ while the codec worker is paused.
        config.server.rpc_worker.tasks = RpcWorkerTasks::HEAVY_CODEC;
        config.server.rpc_worker.heavy_codec_threshold = ReadableSize::kb(1);
    });
    let mut client = cluster.new_client();
    let mut key = ApiV2::get_txn_keyspace_prefix(42);
    key.extend_from_slice(b"pending-get");
    let region = client.get_region_by_key(&key);
    let mut context = client.new_rpc_ctx(region.id, &key).unwrap();
    context.set_keyspace_id(42);
    let mut command = BatchCommandsRequestRequest::default();
    command.mut_get().set_context(context);
    command.mut_get().set_key(key);
    command.mut_get().set_version(client.get_ts().into_inner());
    let mut request = BatchCommandsRequest::default();
    request.mut_request_ids().push(1);
    request.mut_requests().push(command);
    let mut request_bytes = GrpcSlice::default();
    grpcio::pb_ser(&request, &mut request_bytes).unwrap();

    let channel = client.get_client_channel(cluster.get_store_id(node_id));
    let method: GrpcMethod<GrpcSlice, BatchCommandsResponse> = GrpcMethod {
        ty: MethodType::Duplex,
        name: "/tikvpb.Tikv/BatchCommands",
        req_mar: Marshaller {
            ser: |bytes, output| {
                *output = bytes.clone();
                Ok(())
            },
            de: |_| unreachable!(),
        },
        resp_mar: Marshaller {
            ser: |_, _| unreachable!(),
            de: grpcio::pb_de,
        },
    };
    let raw_client = grpcio::Client::new(channel);
    let (get_started_tx, get_started_rx) = mpsc::channel();
    let (entered_tx, entered_rx) = mpsc::channel();
    let (eof_tx, eof_rx) = mpsc::channel();
    let mut guard = FailpointGuard::new();
    let get_gate = CodecGate::default();
    let get_state = get_gate.0.clone();
    let gate = CodecGate::default();
    let state = gate.0.clone();
    guard = guard
        .cfg_callback("before-storage-check-memory-locks", move || {
            CodecGate::enter(&get_state, &get_started_tx, "get");
        })
        .cfg_callback("rpc_worker_heavy_codec_before_decode", move || {
            CodecGate::enter(&state, &entered_tx, "decode");
        })
        .cfg_callback("rpc_worker_decode_stream_input_eof", move || {
            let _ = eof_tx.send(());
        });
    let mut metadata = MetadataBuilder::with_capacity(1);
    metadata.add_str("tikv-keyspace-id", "42").unwrap();
    let (mut sender, mut receiver) = raw_client
        .duplex_streaming(
            &method,
            CallOption::default()
                .headers(metadata.build())
                .timeout(Duration::from_secs(10)),
        )
        .unwrap();

    // The Get keeps its response sender alive until the test releases it.
    block_on(sender.send((request_bytes, WriteFlags::default()))).unwrap();
    get_started_rx
        .recv_timeout(Duration::from_secs(5))
        .expect("Get did not reach the storage failpoint");

    // Hold malformed-body decoding until the server observes the request EOF.
    block_on(sender.send((GrpcSlice::from(vec![0xff; 4096]), WriteFlags::default()))).unwrap();
    entered_rx
        .recv_timeout(Duration::from_secs(5))
        .expect("malformed request was not offloaded");
    block_on(sender.close()).unwrap();
    eof_rx
        .recv_timeout(Duration::from_secs(5))
        .expect("server did not observe request EOF while decoding was paused");
    gate.release_all();

    // Receive the decode error before unblocking the earlier Get.
    let error = block_on(receiver.next())
        .expect("malformed request ended with a successful EOF")
        .expect_err("malformed request unexpectedly produced a response");
    match error {
        grpcio::Error::RpcFailure(status) => {
            assert_eq!(status.code(), RpcStatusCode::CANCELLED);
            assert_eq!(status.message(), "failed to decode BatchCommands request");
        }
        error => panic!("unexpected RPC error: {:?}", error),
    }
    get_gate.release_all();
    drop(guard);
}
