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
use tikv::server::config::RpcWorkerTasks;
use tikv_util::config::ReadableSize;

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

const SERVER_CODEC_TYPES: [&str; 2] = ["server_decode", "server_encode"];

pub(super) fn heavy_codec_samples<const N: usize>(types: [&str; N]) -> [u64; N] {
    let mut counts = [0; N];
    for family in prometheus::gather() {
        if family.get_name() != "tikv_rpc_worker_heavy_codec_bytes" {
            continue;
        }
        for metric in family.get_metric() {
            let codec_type = metric
                .get_label()
                .iter()
                .find(|label| label.get_name() == "type")
                .map(|label| label.get_value());
            if let Some(index) = types.iter().position(|kind| Some(*kind) == codec_type) {
                counts[index] += metric.get_histogram().get_sample_count();
            }
        }
    }
    counts
}

fn assert_heavy_codec_round_trip(
    sender: &mut grpcio::ClientDuplexSender<BatchCommandsRequest>,
    receiver: &mut grpcio::ClientDuplexReceiver<BatchCommandsResponse>,
    context: &Context,
    read_ts: u64,
    data: &[(&[u8], &[u8])],
    offloaded: bool,
) {
    let before = heavy_codec_samples(SERVER_CODEC_TYPES);
    let requests = data
        .iter()
        .enumerate()
        .map(|(id, (key, _))| {
            (
                id as u64,
                get_command(context.clone(), key.to_vec(), read_ts),
            )
        })
        .collect();
    block_on(sender.send((batch_request(requests), WriteFlags::default()))).unwrap();

    // IDs, values, and multiplicity must survive batching and out-of-order
    // codec completion. In particular, oversized responses must not be lost.
    let mut seen = vec![false; data.len()];
    let mut remaining = data.len();
    while remaining > 0 {
        let batch = block_on(receiver.next())
            .expect("BatchCommands ended before all responses arrived")
            .unwrap();
        assert_eq!(batch.request_ids.len(), batch.responses.len());
        for (id, response) in batch.request_ids.iter().zip(&batch.responses) {
            let id = *id as usize;
            assert!(id < data.len(), "unexpected response ID {}", id);
            assert!(!seen[id], "duplicate response ID {}", id);
            seen[id] = true;
            remaining -= 1;
            assert!(response.has_get());
            let get = response.get_get();
            assert!(!get.has_region_error(), "{:?}", get.get_region_error());
            assert!(!get.has_error(), "{:?}", get.get_error());
            assert!(!get.get_not_found());
            assert_eq!(get.get_value(), data[id].1);
        }
    }
    let after = heavy_codec_samples(SERVER_CODEC_TYPES);
    if offloaded {
        assert!(after[0] > before[0], "request decoding did not offload");
        assert!(
            after[1] >= before[1] + 2,
            "large response encoding did not offload"
        );
    } else {
        assert_eq!(after, before, "disabled/ineligible codecs must stay inline");
    }
}

#[test]
fn test_heavy_codec_online_updates_are_independent_of_stream_tasks() {
    let _lock = lock_stream_metrics();
    let node_id = alloc_node_id();
    let cluster = ServerCluster::new(vec![node_id], |_, config| {
        config.readpool.unified.min_thread_count = 2;
        config.readpool.unified.max_thread_count = 2;
        config.readpool.unified.enable_yatp_keyspace_metrics = true;
        config.readpool.unified.keyspace_fairness.enabled = true;
        config.server.rpc_worker.tasks = RpcWorkerTasks::empty();
        config.server.rpc_worker.heavy_codec_threshold = ReadableSize::kb(1);
        config.server.rpc_worker.heavy_codec_max_concurrency = Some(1);
        config
            .server
            .rpc_worker
            .heavy_codec_backlog_limit_per_keyspace = 1;
    });
    let mut client = cluster.new_client();
    let large_key = keyspace_key(&vec![b'k'; 2048]);
    let small_key = keyspace_key(b"heavy-codec/small");
    let large_value = vec![b'v'; 1024 * 1024 + 17];
    let small_value = b"small";
    let keys = [large_key.clone(), small_key.clone()];
    client.put_kv(
        0..2,
        |id| keys[id].clone(),
        |id| {
            if id == 0 {
                large_value.clone()
            } else {
                small_value.to_vec()
            }
        },
    );
    let read_ts = client.get_ts().into_inner();
    let context = new_context(&mut client, &large_key);
    let kv_client = client.get_kv_client(context.get_peer().get_store_id());
    let status_addr = cluster.status_addr(node_id);
    let data = [
        (large_key.as_slice(), large_value.as_slice()),
        (small_key.as_slice(), small_value.as_slice()),
        (large_key.as_slice(), large_value.as_slice()),
    ];

    // Exercise each transport placement independently of codec offloading.
    for transport in [
        RpcWorkerTasks::empty(),
        RpcWorkerTasks::STREAM_RECV,
        RpcWorkerTasks::STREAM_SEND,
        RpcWorkerTasks::STREAM_RECV | RpcWorkerTasks::STREAM_SEND,
    ] {
        let set_tasks = |tasks| {
            update_server_config(
                status_addr.clone(),
                "server.rpc-worker.tasks",
                &String::from(tasks),
            );
        };
        set_tasks(transport);
        let worker_before = stream_tasks_snapshot("rpc_worker");
        let cq_before = stream_tasks_snapshot("grpc_cq");
        let mut metadata = MetadataBuilder::with_capacity(1);
        metadata.add_str("tikv-keyspace-id", "42").unwrap();
        let options = CallOption::default()
            .headers(metadata.build())
            .timeout(Duration::from_secs(60));
        let (mut sender, mut receiver) = kv_client.batch_commands_opt(options.clone()).unwrap();
        assert_heavy_codec_round_trip(&mut sender, &mut receiver, &context, read_ts, &data, false);
        let worker_streaming = stream_tasks_snapshot("rpc_worker");
        let cq_streaming = stream_tasks_snapshot("grpc_cq");
        let recv = i64::from(transport.contains(RpcWorkerTasks::STREAM_RECV));
        let send = i64::from(transport.contains(RpcWorkerTasks::STREAM_SEND));
        assert_eq!(
            worker_streaming,
            (worker_before.0 + recv, worker_before.1 + send)
        );
        assert_eq!(
            cq_streaming,
            (cq_before.0 + 1 - recv, cq_before.1 + 1 - send)
        );

        set_tasks(transport | RpcWorkerTasks::HEAVY_CODEC);
        // A stream created with heavy codec disabled stays inline until EOF.
        assert_heavy_codec_round_trip(&mut sender, &mut receiver, &context, read_ts, &data, false);
        block_on(sender.close()).unwrap();
        assert!(block_on(receiver.next()).is_none());
        wait_for_stream_tasks("rpc_worker", worker_before);
        wait_for_stream_tasks("grpc_cq", cq_before);

        let (mut sender, mut receiver) = kv_client.batch_commands_opt(options).unwrap();
        assert_heavy_codec_round_trip(&mut sender, &mut receiver, &context, read_ts, &data, true);

        // The threshold is also live: suppress both directions, then lower it
        // again without replacing the stream or changing its executor.
        update_server_config(
            status_addr.clone(),
            "server.rpc-worker.heavy-codec-threshold",
            "8MiB",
        );
        assert_heavy_codec_round_trip(&mut sender, &mut receiver, &context, read_ts, &data, false);
        update_server_config(
            status_addr.clone(),
            "server.rpc-worker.heavy-codec-threshold",
            "1KiB",
        );
        assert_heavy_codec_round_trip(&mut sender, &mut receiver, &context, read_ts, &data, true);
        set_tasks(transport);
        assert_heavy_codec_round_trip(&mut sender, &mut receiver, &context, read_ts, &data, false);
        assert_eq!(stream_tasks_snapshot("rpc_worker"), worker_streaming);
        assert_eq!(stream_tasks_snapshot("grpc_cq"), cq_streaming);

        block_on(sender.close()).unwrap();
        assert!(
            block_on(receiver.next()).is_none(),
            "unexpected trailing response"
        );
        wait_for_stream_tasks("rpc_worker", worker_before);
        wait_for_stream_tasks("grpc_cq", cq_before);
    }

    // No keyspace header means both codecs must stay inline even with all
    // categories enabled, while the same large bodies still round trip.
    update_server_config(status_addr, "server.rpc-worker.tasks", "all");
    let (mut sender, mut receiver) = kv_client
        .batch_commands_opt(CallOption::default().timeout(Duration::from_secs(60)))
        .unwrap();
    assert_heavy_codec_round_trip(&mut sender, &mut receiver, &context, read_ts, &data, false);
    block_on(sender.close()).unwrap();
    assert!(block_on(receiver.next()).is_none());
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
        config.server.rpc_worker.tasks = RpcWorkerTasks::empty();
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
        "server.rpc-worker.tasks",
        "stream-recv",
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
        "server.rpc-worker.tasks",
        "stream-send",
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

    update_server_config(status_addr, "server.rpc-worker.tasks", "all,stream-recv");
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

// Each call sends one request on the same stream and reads the batch-level
// hint.
fn reconnect_hint_probe(
    kv_client: &TikvClient,
    forwarded_host: Option<&str>,
    keyspace_id: Option<u32>,
) -> impl FnMut() -> bool {
    let mut metadata = MetadataBuilder::with_capacity(2);
    if let Some(host) = forwarded_host {
        metadata.add_str("tikv-forwarded-host", host).unwrap();
    }
    if let Some(id) = keyspace_id {
        metadata
            .add_str("tikv-keyspace-id", &id.to_string())
            .unwrap();
    }
    let options = CallOption::default()
        .headers(metadata.build())
        .timeout(Duration::from_secs(30));
    let (mut sender, mut receiver) = kv_client.batch_commands_opt(options).unwrap();
    let mut id = 0;
    move || {
        id += 1;
        let request = batch_request(vec![(id, empty_command())]);
        block_on(sender.send((request, WriteFlags::default()))).unwrap();
        let batch = block_on(receiver.next()).unwrap().unwrap();
        assert_eq!(batch.get_request_ids(), &[id]);
        assert!(batch.get_responses()[0].has_empty());
        batch.get_graceful_reconnect()
    }
}

#[test]
fn test_graceful_reconnect_hint_tracks_stream_settings() {
    let _lock = lock_stream_metrics();
    let node = alloc_node_id();
    let cluster = ServerCluster::new(vec![node], |_, config| {
        config.readpool.unified.keyspace_fairness.enabled = true;
        config.server.rpc_worker.tasks = RpcWorkerTasks::empty();
    });
    let client = cluster.new_client();
    let kv_client = client.get_kv_client(cluster.get_store_id(node));
    let set_tasks = |tasks| {
        update_server_config(cluster.status_addr(node), "server.rpc-worker.tasks", tasks);
    };
    let mut original = reconnect_hint_probe(&kv_client, None, Some(KEYSPACE_ID));
    assert!(!original());

    for tasks in ["stream-recv", "stream-send", "heavy-codec"] {
        set_tasks(tasks);
        assert!(original(), "missing hint for {}", tasks);
        assert!(original(), "hint was not repeated for {}", tasks);
    }
    set_tasks("");
    assert!(!original());

    set_tasks("all");
    let mut replacement = reconnect_hint_probe(&kv_client, None, Some(KEYSPACE_ID));
    assert!(!replacement());
    assert!(original());
    // The reserved bits in "all" do not affect the current stream.
    set_tasks("stream-recv,stream-send,heavy-codec");
    assert!(!replacement());
    update_server_config(
        cluster.status_addr(node),
        "server.rpc-worker.heavy-codec-threshold",
        "1KiB",
    );
    assert!(!replacement());
    set_tasks("stream-recv,stream-send");
    assert!(replacement());
}

#[test]
fn test_forwarded_graceful_reconnect_hint() {
    let _lock = lock_stream_metrics();
    let proxy = alloc_node_id();
    let target = alloc_node_id();
    let cluster = ServerCluster::new(vec![proxy, target], |_, config| {
        config.readpool.unified.keyspace_fairness.enabled = true;
        config.server.rpc_worker.tasks = RpcWorkerTasks::empty();
    });
    let client = cluster.new_client();
    let kv_client = client.get_kv_client(cluster.get_store_id(proxy));
    let addr = &cluster.get_node_config(target).server.addr;
    let set_tasks = |node, tasks| {
        update_server_config(cluster.status_addr(node), "server.rpc-worker.tasks", tasks);
    };
    let mut forwarded = reconnect_hint_probe(&kv_client, Some(addr), Some(KEYSPACE_ID));
    let mut without_keyspace = reconnect_hint_probe(&kv_client, Some(addr), None);
    assert!(!forwarded());
    assert!(!without_keyspace());

    // The proxy runs both forwarding tasks on gRPC and preserves the target's hint.
    set_tasks(proxy, "stream-recv,stream-send");
    assert!(!forwarded());
    set_tasks(target, "stream-recv");
    assert!(forwarded());
    assert!(!without_keyspace());
    set_tasks(target, "");
    assert!(!forwarded());

    set_tasks(proxy, "heavy-codec");
    assert!(forwarded());
    assert!(!without_keyspace());
    set_tasks(proxy, "");
    assert!(!forwarded());
}

#[test]
fn test_batch_commands_use_selected_executor() {
    let _lock = lock_stream_metrics();
    let node_id = alloc_node_id();
    let cluster = ServerCluster::new(vec![node_id], |_, config| {
        config.readpool.unified.min_thread_count = 1;
        config.readpool.unified.max_thread_count = 1;
        config.readpool.unified.keyspace_fairness.enabled = true;
        config.server.rpc_worker.tasks = RpcWorkerTasks::ALL;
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
        config.server.rpc_worker.tasks = if is_target {
            RpcWorkerTasks::ALL
        } else {
            RpcWorkerTasks::empty()
        };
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
        config.readpool.unified.enable_yatp_keyspace_metrics = true;
        config.readpool.unified.keyspace_fairness.enabled = true;
        config.server.rpc_worker.tasks = RpcWorkerTasks::ALL;
        config.server.rpc_worker.heavy_codec_threshold = ReadableSize::kb(1);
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
    // Both inline and offloaded decoding must cancel the RPC after a protobuf
    // error.
    for size in [4, 4096] {
        let before = heavy_codec_samples(SERVER_CODEC_TYPES);
        let mut metadata = MetadataBuilder::with_capacity(1);
        metadata.add_str("tikv-keyspace-id", "42").unwrap();
        let (mut sender, mut receiver) = raw_client
            .duplex_streaming(
                &method,
                CallOption::default()
                    .headers(metadata.build())
                    .timeout(Duration::from_secs(5)),
            )
            .unwrap();
        let send_result =
            block_on(sender.send((GrpcSlice::from(vec![0xff; size]), WriteFlags::default())));
        // The server may reject the bytes before the send completion is
        // delivered. The receive side must still report the stream error.
        assert!(
            matches!(send_result, Ok(()) | Err(grpcio::Error::RpcFinished(_))),
            "failed to send malformed protobuf: {:?}",
            send_result
        );
        let error = block_on(receiver.next())
            .expect("invalid protobuf stream ended without an error")
            .expect_err("invalid protobuf must terminate the stream with an error");
        assert!(
            matches!(&error, grpcio::Error::RpcFailure(status) if status.code() == grpcio::RpcStatusCode::CANCELLED),
            "invalid protobuf must cancel the RPC, got {:?}",
            error
        );
        let after = heavy_codec_samples(SERVER_CODEC_TYPES);
        if size >= 1024 {
            assert!(
                after[0] > before[0],
                "invalid body was not decoded on a worker"
            );
        } else {
            assert_eq!(after[0], before[0]);
        }
        drop(sender);
    }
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
        config.server.rpc_worker.tasks = RpcWorkerTasks::ALL;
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
