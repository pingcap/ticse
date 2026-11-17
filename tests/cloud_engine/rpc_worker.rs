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
    sync::{Arc, Mutex, MutexGuard},
    thread,
    time::{Duration, Instant},
};

use api_version::ApiV2;
use bytes::Bytes;
use futures::{SinkExt, StreamExt, executor::block_on};
use grpcio::{
    CallOption, GrpcSlice, Marshaller, MetadataBuilder, Method as GrpcMethod, MethodType,
    WriteFlags,
};
use hyper::Method;
use kvproto::{
    kvrpcpb::{Context, GetRequest},
    tikvpb::{
        BatchCommandsEmptyRequest, BatchCommandsRequest, BatchCommandsRequestRequest,
        BatchCommandsResponse, BatchCommandsResponseResponse, TikvClient,
    },
};
use security::{RestfulClient, SecurityConfig, SecurityManager};
use test_cloud_server::{ServerCluster, client::ClusterClient};

use super::alloc_node_id;

const KEYSPACE_ID: u32 = 42;
const STREAM_TASKS_METRIC: &str = "tikv_grpc_batch_commands_stream_tasks";
const CODEC_CHECKPOINT_BYTES: usize = 300 * 1024;

// The gauge metrics are process-wide, and the cloud_engine suite runs tests in
// parallel. Serialize tests that assert on them.
static STREAM_METRIC_LOCK: Mutex<()> = Mutex::new(());

fn lock_stream_metrics() -> MutexGuard<'static, ()> {
    STREAM_METRIC_LOCK
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

fn keyspace_key(raw: &[u8]) -> Vec<u8> {
    let mut key = ApiV2::get_txn_keyspace_prefix(KEYSPACE_ID);
    key.extend_from_slice(raw);
    key
}

fn new_context(client: &mut ClusterClient, key: &[u8]) -> Context {
    let region = client.get_region_by_key(key);
    let mut context = client.new_rpc_ctx(region.id, key).unwrap();
    context.set_keyspace_id(KEYSPACE_ID);
    context
}

fn get_command(context: Context, key: Vec<u8>, read_ts: u64) -> BatchCommandsRequestRequest {
    let mut get = GetRequest::default();
    get.set_context(context);
    get.set_key(key);
    get.set_version(read_ts);

    let mut command = BatchCommandsRequestRequest::default();
    command.set_get(get);
    command
}

fn empty_command() -> BatchCommandsRequestRequest {
    let mut command = BatchCommandsRequestRequest::default();
    command.set_empty(BatchCommandsEmptyRequest::default());
    command
}

fn batch_request(requests: Vec<(u64, BatchCommandsRequestRequest)>) -> BatchCommandsRequest {
    let mut request = BatchCommandsRequest::default();
    for (id, command) in requests {
        request.mut_request_ids().push(id);
        request.mut_requests().push(command);
    }
    request
}

fn keyspace_stream(
    kv_client: &TikvClient,
) -> (
    grpcio::ClientDuplexSender<BatchCommandsRequest>,
    grpcio::ClientDuplexReceiver<BatchCommandsResponse>,
) {
    let mut metadata = MetadataBuilder::with_capacity(1);
    metadata
        .add_str("tikv-keyspace-id", &KEYSPACE_ID.to_string())
        .unwrap();
    kv_client
        .batch_commands_opt(CallOption::default().headers(metadata.build()))
        .unwrap()
}

fn receive_responses(
    receiver: &mut grpcio::ClientDuplexReceiver<BatchCommandsResponse>,
    expected: usize,
) -> HashMap<u64, BatchCommandsResponseResponse> {
    let mut responses = HashMap::new();
    while responses.len() < expected {
        let response = block_on(receiver.next())
            .expect("batch commands response stream ended early")
            .unwrap();
        assert_eq!(
            response.get_request_ids().len(),
            response.get_responses().len()
        );
        responses.extend(
            response
                .get_request_ids()
                .iter()
                .copied()
                .zip(response.get_responses().iter().cloned()),
        );
    }
    responses
}

fn stream_tasks(pool: &str, stream_type: &str) -> i64 {
    prometheus::gather()
        .into_iter()
        .find(|family| family.get_name() == STREAM_TASKS_METRIC)
        .map(|family| {
            family
                .get_metric()
                .iter()
                .filter(|metric| {
                    let labels = metric.get_label();
                    let matches = |key: &str, value: &str| {
                        labels
                            .iter()
                            .any(|label| label.get_name() == key && label.get_value() == value)
                    };
                    matches("pool", pool) && matches("type", stream_type)
                })
                .map(|metric| metric.get_gauge().get_value() as i64)
                .sum()
        })
        .unwrap_or(0)
}

fn stream_tasks_snapshot(pool: &str) -> (i64, i64) {
    (stream_tasks(pool, "recv"), stream_tasks(pool, "send"))
}

fn wait_for_stream_tasks(pool: &str, expected: (i64, i64)) {
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let current = stream_tasks_snapshot(pool);
        if current == expected {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "{} stream tasks did not return to {:?}: {:?}",
            pool,
            expected,
            current
        );
        thread::sleep(Duration::from_millis(10));
    }
}

fn update_server_config(status_addr: String, key: &str, value: &str) {
    let security_mgr = Arc::new(SecurityManager::new(&SecurityConfig::default()).unwrap());
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let change = HashMap::from([(key.to_owned(), value.to_owned())]);
    runtime.block_on(async move {
        let mut client =
            RestfulClient::new("rpc-worker-config", vec![status_addr], security_mgr).unwrap();
        client.set_retry_on_server_error(false);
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

fn assert_stream_executors(
    kv_client: &TikvClient,
    recv_worker: bool,
    send_worker: bool,
    id: u64,
    rpc_worker_baseline: (i64, i64),
    grpc_cq_baseline: (i64, i64),
) {
    let (mut sender, mut receiver) = keyspace_stream(kv_client);
    block_on(sender.send((
        batch_request(vec![(id, empty_command())]),
        WriteFlags::default(),
    )))
    .unwrap();
    let responses = receive_responses(&mut receiver, 1);
    assert!(responses[&id].has_empty());
    let task_count = |worker: bool| if worker { 1 } else { 0 };

    assert_eq!(
        stream_tasks_snapshot("rpc_worker"),
        (
            rpc_worker_baseline.0 + task_count(recv_worker),
            rpc_worker_baseline.1 + task_count(send_worker),
        )
    );
    assert_eq!(
        stream_tasks_snapshot("grpc_cq"),
        (
            grpc_cq_baseline.0 + task_count(!recv_worker),
            grpc_cq_baseline.1 + task_count(!send_worker),
        )
    );

    block_on(sender.close()).unwrap();
    drop(receiver);
    wait_for_stream_tasks("rpc_worker", rpc_worker_baseline);
    wait_for_stream_tasks("grpc_cq", grpc_cq_baseline);
}

#[test]
fn test_rpc_worker_online_switches_apply_to_new_streams() {
    let _lock = lock_stream_metrics();
    let node_id = alloc_node_id();
    let cluster = ServerCluster::new(vec![node_id], |_, config| {
        config.readpool.unified.keyspace_fairness.enabled = true;
        config.server.rpc_worker.request_enabled = false;
        config.server.rpc_worker.response_enabled = false;
    });
    let client = cluster.new_client();
    let kv_client = client.get_kv_client(cluster.get_store_id(node_id));
    let status_addr = cluster.status_addr(node_id);
    let rpc_worker_baseline = stream_tasks_snapshot("rpc_worker");
    let grpc_cq_baseline = stream_tasks_snapshot("grpc_cq");

    assert_stream_executors(
        &kv_client,
        false,
        false,
        70,
        rpc_worker_baseline,
        grpc_cq_baseline,
    );

    update_server_config(
        status_addr.clone(),
        "server.rpc-worker.request-enabled",
        "true",
    );
    thread::sleep(Duration::from_millis(20));
    assert_stream_executors(
        &kv_client,
        true,
        false,
        71,
        rpc_worker_baseline,
        grpc_cq_baseline,
    );

    update_server_config(
        status_addr.clone(),
        "server.rpc-worker.request-enabled",
        "false",
    );
    update_server_config(
        status_addr.clone(),
        "server.rpc-worker.response-enabled",
        "true",
    );
    thread::sleep(Duration::from_millis(20));
    assert_stream_executors(
        &kv_client,
        false,
        true,
        72,
        rpc_worker_baseline,
        grpc_cq_baseline,
    );

    update_server_config(status_addr, "server.rpc-worker.request-enabled", "true");
    thread::sleep(Duration::from_millis(20));
    assert_stream_executors(
        &kv_client,
        true,
        true,
        73,
        rpc_worker_baseline,
        grpc_cq_baseline,
    );
}

#[test]
fn test_batch_commands_use_selected_executor() {
    let _lock = lock_stream_metrics();
    let node_id = alloc_node_id();
    let cluster = ServerCluster::new(vec![node_id], |_, config| {
        config.readpool.unified.min_thread_count = 1;
        config.readpool.unified.max_thread_count = 1;
        config.readpool.unified.keyspace_fairness.enabled = true;
        config.server.rpc_worker.request_enabled = true;
        config.server.rpc_worker.response_enabled = true;
    });
    let mut client = cluster.new_client();
    let read_ts = client.get_ts();
    let key = keyspace_key(b"rpc-worker/batch-commands");

    // Consume the startup window in which the first read can be rejected with
    // `StaleCommand`.
    client.get_key_version(&key, read_ts.into_inner()).unwrap();

    let rpc_worker_baseline = stream_tasks_snapshot("rpc_worker");
    let grpc_cq_baseline = stream_tasks_snapshot("grpc_cq");

    let context = new_context(&mut client, &key);
    let store_id = context.get_peer().get_store_id();
    let kv_client = client.get_kv_client(store_id);

    // With the keyspace header and both switches enabled, both stream
    // directions must be admitted to the read pool.
    let (mut sender, mut receiver) = keyspace_stream(&kv_client);
    block_on(sender.send((
        batch_request(vec![(
            1,
            get_command(context.clone(), key.clone(), read_ts.into_inner()),
        )]),
        WriteFlags::default(),
    )))
    .unwrap();

    let responses = receive_responses(&mut receiver, 1);
    let response = &responses[&1];
    assert!(response.has_get());
    assert!(!response.get_get().has_region_error());
    assert!(!response.get_get().has_error());
    assert!(stream_tasks("rpc_worker", "recv") > rpc_worker_baseline.0);
    assert!(stream_tasks("rpc_worker", "send") > rpc_worker_baseline.1);
    let rpc_worker_streaming = stream_tasks_snapshot("rpc_worker");

    // Multiple normal Gets exercise the batcher on the read-pool task.
    let requests = (10..14)
        .map(|id| {
            (
                id,
                get_command(context.clone(), key.clone(), read_ts.into_inner()),
            )
        })
        .collect();
    block_on(sender.send((batch_request(requests), WriteFlags::default()))).unwrap();
    let responses = receive_responses(&mut receiver, 4);
    for id in 10..14 {
        assert!(responses[&id].has_get(), "missing response for {}", id);
    }

    // A single message larger than the codec checkpoint must still round trip.
    let mut large_key = ApiV2::get_txn_keyspace_prefix(KEYSPACE_ID);
    large_key.extend(std::iter::repeat_n(b'k', CODEC_CHECKPOINT_BYTES));
    block_on(sender.send((
        batch_request(vec![(
            20,
            get_command(context.clone(), large_key, read_ts.into_inner()),
        )]),
        WriteFlags::default(),
    )))
    .unwrap();
    let responses = receive_responses(&mut receiver, 1);
    assert!(responses[&20].has_get());

    // Without the keyspace header, the same switches must keep both tasks on
    // the gRPC executor.
    let context = new_context(&mut client, &key);
    let (mut sender_without_keyspace, mut receiver_without_keyspace) =
        kv_client.batch_commands().unwrap();
    block_on(sender_without_keyspace.send((
        batch_request(vec![(30, get_command(context, key, read_ts.into_inner()))]),
        WriteFlags::default(),
    )))
    .unwrap();
    let responses = receive_responses(&mut receiver_without_keyspace, 1);
    assert!(responses[&30].has_get());
    assert_eq!(
        stream_tasks_snapshot("rpc_worker"),
        rpc_worker_streaming,
        "the keyspace-less stream must not change the rpc_worker gauge"
    );
    assert!(stream_tasks("grpc_cq", "recv") > grpc_cq_baseline.0);
    assert!(stream_tasks("grpc_cq", "send") > grpc_cq_baseline.1);

    block_on(sender.close()).unwrap();
    block_on(sender_without_keyspace.close()).unwrap();
    drop(receiver);
    drop(receiver_without_keyspace);
    wait_for_stream_tasks("rpc_worker", rpc_worker_baseline);
    wait_for_stream_tasks("grpc_cq", grpc_cq_baseline);
}

#[test]
fn test_forwarded_batch_commands_preserve_keyspace_metadata() {
    let _lock = lock_stream_metrics();
    let node_a = alloc_node_id();
    let node_b = alloc_node_id();
    let cluster = ServerCluster::new(vec![node_a, node_b], move |node_id, config| {
        config.readpool.unified.keyspace_fairness.enabled = true;
        let is_target = node_id == node_b;
        config.server.rpc_worker.request_enabled = is_target;
        config.server.rpc_worker.response_enabled = is_target;
    });
    let client = cluster.new_client();
    let source_store = cluster.get_store_id(node_a);
    let target_addr = cluster.get_node_config(node_b).server.addr.clone();
    let kv_client = client.get_kv_client(source_store);
    let baseline = stream_tasks_snapshot("rpc_worker");

    let mut metadata = MetadataBuilder::with_capacity(2);
    metadata
        .add_str("tikv-forwarded-host", &target_addr)
        .unwrap();
    metadata
        .add_str("tikv-keyspace-id", &KEYSPACE_ID.to_string())
        .unwrap();
    let (mut sender, mut receiver) = kv_client
        .batch_commands_opt(CallOption::default().headers(metadata.build()))
        .unwrap();
    block_on(sender.send((
        batch_request(vec![(40, empty_command())]),
        WriteFlags::default(),
    )))
    .unwrap();

    let responses = receive_responses(&mut receiver, 1);
    assert!(responses[&40].has_empty());
    // Only the forwarding target has the switches enabled. A read-pool task
    // here proves both the forward and the keyspace metadata propagation.
    assert!(stream_tasks("rpc_worker", "recv") > baseline.0);
    assert!(stream_tasks("rpc_worker", "send") > baseline.1);
    let rpc_worker_with_keyspace = stream_tasks_snapshot("rpc_worker");
    let grpc_cq_before = stream_tasks_snapshot("grpc_cq");

    // A forwarded stream without the keyspace header must stay on CQ at the
    // target store.
    let mut metadata = MetadataBuilder::with_capacity(1);
    metadata
        .add_str("tikv-forwarded-host", &target_addr)
        .unwrap();
    let (mut sender_without_keyspace, mut receiver_without_keyspace) = kv_client
        .batch_commands_opt(CallOption::default().headers(metadata.build()))
        .unwrap();
    block_on(sender_without_keyspace.send((
        batch_request(vec![(41, empty_command())]),
        WriteFlags::default(),
    )))
    .unwrap();
    let responses = receive_responses(&mut receiver_without_keyspace, 1);
    assert!(responses[&41].has_empty());
    assert_eq!(
        stream_tasks_snapshot("rpc_worker"),
        rpc_worker_with_keyspace,
        "a forwarded stream without keyspace metadata must not use the read pool"
    );
    assert!(stream_tasks("grpc_cq", "recv") > grpc_cq_before.0);
    assert!(stream_tasks("grpc_cq", "send") > grpc_cq_before.1);

    block_on(sender.close()).unwrap();
    block_on(sender_without_keyspace.close()).unwrap();
    drop(receiver);
    drop(receiver_without_keyspace);
    wait_for_stream_tasks("rpc_worker", baseline);
    wait_for_stream_tasks("grpc_cq", grpc_cq_before);
}

#[test]
fn test_manual_batch_commands_rejects_invalid_protobuf() {
    let _lock = lock_stream_metrics();
    let node_id = alloc_node_id();
    let cluster = ServerCluster::new(vec![node_id], |_, config| {
        config.readpool.unified.keyspace_fairness.enabled = true;
        config.server.rpc_worker.request_enabled = true;
        config.server.rpc_worker.response_enabled = true;
    });
    let client = cluster.new_client();
    let channel = client.get_client_channel(cluster.get_store_id(node_id));
    let method: GrpcMethod<GrpcSlice, GrpcSlice> = GrpcMethod {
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
            de: |_| unreachable!(),
        },
    };
    let raw_client = grpcio::Client::new(channel);
    let (mut sender, mut receiver) = raw_client
        .duplex_streaming(&method, CallOption::default())
        .unwrap();
    let send_result = block_on(sender.send((
        GrpcSlice::from(vec![0xff, 0xff, 0xff, 0xff]),
        WriteFlags::default(),
    )));
    // The server may reject the bytes before the send completion is delivered.
    // Still require the receive side to report the stream error below.
    assert!(
        matches!(send_result, Ok(()) | Err(grpcio::Error::RpcFinished(_))),
        "failed to send malformed protobuf: {:?}",
        send_result
    );

    let (result_tx, result_rx) = std::sync::mpsc::channel();
    let receiver_thread = thread::spawn(move || {
        let ended_with_error = match block_on(receiver.next()) {
            Some(Err(_)) => true,
            Some(Ok(_)) | None => false,
        };
        let _ = result_tx.send(ended_with_error);
    });
    assert!(
        result_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("invalid protobuf stream did not terminate"),
        "invalid protobuf must terminate the stream with an error"
    );
    receiver_thread.join().unwrap();
    drop(sender);
}

fn task_limited_cluster(max_tasks_per_keyspace: usize) -> (ServerCluster, ClusterClient) {
    let node_id = alloc_node_id();
    let cluster = ServerCluster::new(vec![node_id], move |_, config| {
        config.readpool.unified.keyspace_fairness.enabled = true;
        config
            .readpool
            .unified
            .keyspace_fairness
            .max_tasks_per_keyspace = max_tasks_per_keyspace;
        config.server.rpc_worker.request_enabled = true;
        config.server.rpc_worker.response_enabled = true;
    });
    let client = cluster.new_client();
    (cluster, client)
}

#[test]
fn test_long_lived_streams_do_not_consume_read_task_limits() {
    let _lock = lock_stream_metrics();
    let (_cluster, mut client) = task_limited_cluster(2);
    let read_ts = client.get_ts();
    let key = keyspace_key(b"rpc-worker/read-task-admission");

    // Consume the startup window in which the first read can be rejected with
    // `StaleCommand`.
    client.get_key_version(&key, read_ts.into_inner()).unwrap();

    let context = new_context(&mut client, &key);
    let store_id = context.get_peer().get_store_id();
    let kv_client = client.get_kv_client(store_id);

    // Open more long-lived streams than the read-task limit. Stream tasks must
    // not consume the per-keyspace read task permits.
    let mut streams = Vec::new();
    for id in 50..53 {
        let (mut sender, mut receiver) = keyspace_stream(&kv_client);
        block_on(sender.send((
            batch_request(vec![(id, empty_command())]),
            WriteFlags::default(),
        )))
        .unwrap();
        let _ = receive_responses(&mut receiver, 1);
        streams.push((sender, receiver));
    }

    // A real read dispatched by BatchCommands must still be admitted.
    let (mut sender, mut receiver) = keyspace_stream(&kv_client);
    block_on(sender.send((
        batch_request(vec![(60, get_command(context, key, read_ts.into_inner()))]),
        WriteFlags::default(),
    )))
    .unwrap();
    let responses = receive_responses(&mut receiver, 1);
    assert!(responses[&60].has_get());
    assert!(!responses[&60].get_get().has_region_error());
    assert!(!responses[&60].get_get().has_error());

    block_on(sender.close()).unwrap();
    drop(receiver);
    for (mut sender, receiver) in streams {
        block_on(sender.close()).unwrap();
        drop(receiver);
    }
}
