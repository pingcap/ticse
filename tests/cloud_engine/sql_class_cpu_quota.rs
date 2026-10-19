// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2026 PingCAP, Inc.

use std::{
    collections::{HashMap, HashSet},
    sync::{Arc, Mutex},
    time::Duration,
};

use futures::{FutureExt, SinkExt, StreamExt};
use grpcio::{CallOption, ClientDuplexReceiver, WriteFlags};
use kvproto::{
    kvrpcpb::{Context, GetRequest, GetResponse},
    tikvpb::{BatchCommandsRequest, BatchCommandsRequestRequest, BatchCommandsResponse},
};
use protobuf::Message;
use test_cloud_server::{ServerClusterBuilder, alloc_node_id, client::ClusterClient, try_wait};
use tikv_util::config::ReadableDuration;
use tipb::ResourceGroupTag;
use tokio::runtime::Runtime;

use crate::generate_keyspace_key;

const CLASS_ID: u32 = 7;
const RPC_TIMEOUT: Duration = Duration::from_secs(5);
const CPU_COUNTER: &str = "tikv_cpu_throttle_sql_class_cpu_us_total";
const WAIT_COUNTER: &str = "tikv_cpu_throttle_sql_class_waits_total";

fn class_counter(name: &str, keyspace_id: u32, class_id: u32) -> f64 {
    let keyspace = keyspace_id.to_string();
    let class = class_id.to_string();
    prometheus::gather()
        .into_iter()
        .find(|family| family.get_name() == name)
        .and_then(|family| {
            family.get_metric().iter().find_map(|metric| {
                let matches = |name: &str, value: &str| {
                    metric
                        .get_label()
                        .iter()
                        .any(|label| label.get_name() == name && label.get_value() == value)
                };
                (matches("keyspace_id", &keyspace) && matches("class_id", &class))
                    .then(|| metric.get_counter().get_value())
            })
        })
        .unwrap_or(0.0)
}

fn get_request(context: &Context, key: &[u8], version: u64) -> GetRequest {
    let mut request = GetRequest::default();
    request.set_context(context.clone());
    request.set_key(key.to_vec());
    request.set_version(version);
    request
}

fn tagged_context(client: &mut ClusterClient, keyspace_id: u32, key: &[u8]) -> Context {
    let region_id = client.get_region_id(key);
    let mut context = client.new_rpc_ctx(region_id, key).unwrap();
    context.set_keyspace_id(keyspace_id);
    context
}

fn assert_value(response: &GetResponse, expected: &[u8]) {
    assert!(!response.has_region_error(), "{:?}", response);
    assert!(!response.has_error(), "{:?}", response);
    assert!(!response.get_not_found(), "{:?}", response);
    assert_eq!(response.get_value(), expected);
    assert!(
        response
            .get_exec_details_v2()
            .get_read_pool_task_details()
            .get_fair_queue_enabled(),
        "request did not execute through the fair read pool: {:?}",
        response
    );
}

fn batch_request(requests: impl IntoIterator<Item = (u64, GetRequest)>) -> BatchCommandsRequest {
    let mut batch = BatchCommandsRequest::default();
    for (id, request) in requests {
        let mut command = BatchCommandsRequestRequest::default();
        command.set_get(request);
        batch.mut_request_ids().push(id);
        batch.mut_requests().push(command);
    }
    batch
}

fn receive_expected(
    runtime: &Runtime,
    receiver: &mut ClientDuplexReceiver<BatchCommandsResponse>,
    expected: &[(u64, &[u8])],
) {
    let expected: HashMap<_, _> = expected.iter().copied().collect();
    runtime.block_on(async {
        tokio::time::timeout(RPC_TIMEOUT, async {
            let mut received = HashSet::new();
            while received.len() < expected.len() {
                let mut response = receiver
                    .next()
                    .await
                    .expect("batch response stream ended early")
                    .unwrap();
                let ids = response.take_request_ids();
                let responses = response.take_responses();
                assert_eq!(ids.len(), responses.len());
                for (id, command) in ids.into_iter().zip(responses.iter()) {
                    let value = expected
                        .get(&id)
                        .unwrap_or_else(|| panic!("unexpected or still-throttled request {}", id));
                    assert!(received.insert(id), "duplicate response for request {}", id);
                    assert!(command.has_get(), "{:?}", command);
                    assert_value(command.get_get(), value);
                }
            }
        })
        .await
        .expect("eligible batch requests stopped making progress");
    });
}

#[test]
fn test_grpc_sql_class_tags_isolate_tenants_and_resume_after_quota_increase() {
    let node_id = alloc_node_id();
    let keyspace_a = 8_300_000 + u32::from(node_id) * 2;
    let keyspace_b = keyspace_a + 1;
    let captured_manager = Arc::new(Mutex::new(None));
    let capture = captured_manager.clone();
    let cluster = ServerClusterBuilder::new(vec![node_id], |_, config| {
        config.readpool.storage.use_unified_pool = Some(true);
        config.readpool.coprocessor.use_unified_pool = Some(true);
        config.readpool.unified.use_tokio = false;
        config.readpool.unified.min_thread_count = 1;
        config.readpool.unified.max_thread_count = 1;
        config.readpool.unified.keyspace_fairness.enabled = true;
        config.server.enable_request_batch = true;
        config.storage.use_separated_scheduler_pool = true;
        config.resource_control.enabled = true;
        config.resource_control.dry_run = false;
        let cpu = &mut config.resource_control.cpu_throttle;
        cpu.enabled = true;
        cpu.enable_pd_service_limit = false;
        cpu.keyspace_cpu_quotas = format!("{keyspace_a}:100,{keyspace_b}:100");
        cpu.refill_interval = ReadableDuration::millis(10);
        // Retain enough parent capacity to seed child debt without exhausting
        // the tenant. Recovery uses a quota update, not a timing-sensitive load.
        cpu.burst_window = ReadableDuration::secs(60);
        cpu.sql_class_cpu_limits = serde_json::json!([
            {"keyspace_id": keyspace_a, "class_id": CLASS_ID, "name": "batch",
             "max_ratio": 0.7, "resource_groups": ["batch"],
             "sql_digests": ["11".repeat(32)]},
            {"keyspace_id": keyspace_b, "class_id": CLASS_ID, "name": "batch",
             "max_ratio": 0.8, "resource_groups": ["batch"]}
        ])
        .to_string();
    })
    .before_run_server(move |_, server| {
        *capture.lock().unwrap() = server.get_cpu_throttle_manager();
    })
    .build();
    let manager = captured_manager.lock().unwrap().take().unwrap();
    let mut client = cluster.new_client();
    let key_a = generate_keyspace_key(keyspace_a)(0);
    let key_b = generate_keyspace_key(keyspace_b)(0);
    for (keyspace, value) in [(keyspace_a, b"tenant-a"), (keyspace_b, b"tenant-b")] {
        client.split_keyspace(keyspace);
        client.put_kv(0..1, generate_keyspace_key(keyspace), |_| value.to_vec());
    }
    let read_ts = client.get_ts().into_inner();
    let default_a = tagged_context(&mut client, keyspace_a, &key_a);
    let mut group_a = default_a.clone();
    group_a
        .mut_resource_control_context()
        .set_resource_group_name("batch".into());
    let mut digest_a = default_a.clone();
    let mut tag = ResourceGroupTag::default();
    tag.set_sql_digest(vec![0x11; 32]);
    digest_a.set_resource_group_tag(tag.write_to_bytes().unwrap());
    let mut group_b = tagged_context(&mut client, keyspace_b, &key_b);
    group_b
        .mut_resource_control_context()
        .set_resource_group_name("batch".into());
    let store_id = default_a.get_peer().get_store_id();
    assert_eq!(group_b.get_peer().get_store_id(), store_id);
    let kv_client = client.get_kv_client(store_id);

    // Both protobuf resource-group context and digest tags must survive the
    // real unary gRPC path and charge the configured class's measured CPU.
    for context in [&group_a, &digest_a] {
        let before = class_counter(CPU_COUNTER, keyspace_a, CLASS_ID);
        let response = kv_client
            .kv_get_opt(
                &get_request(context, &key_a, read_ts),
                CallOption::default().timeout(RPC_TIMEOUT),
            )
            .unwrap();
        assert_value(&response, b"tenant-a");
        assert!(try_wait(
            || class_counter(CPU_COUNTER, keyspace_a, CLASS_ID) > before,
            5
        ));
    }

    // The batch stream carries independent request IDs. It may use ordinary
    // Get dispatch or ReqBatcher; both must preserve tenant/class ownership.
    let runtime = Runtime::new().unwrap();
    let (mut sender, mut receiver) = kv_client.batch_commands().unwrap();
    assert!(manager.consume_sql_class_cpu(keyspace_a, CLASS_ID, 5_600_000));
    assert!(manager.sql_class_cpu_retry_at(keyspace_a, 0).is_none());
    let waits = class_counter(WAIT_COUNTER, keyspace_a, CLASS_ID);
    runtime
        .block_on(sender.send((
            batch_request([
                (1, get_request(&group_a, &key_a, read_ts)),
                (2, get_request(&digest_a, &key_a, read_ts)),
                (3, get_request(&default_a, &key_a, read_ts)),
                (4, get_request(&group_b, &key_b, read_ts)),
            ]),
            WriteFlags::default(),
        )))
        .unwrap();
    receive_expected(
        &runtime,
        &mut receiver,
        &[(3, b"tenant-a"), (4, b"tenant-b")],
    );
    assert!(try_wait(
        || class_counter(WAIT_COUNTER, keyspace_a, CLASS_ID) > waits,
        5
    ));
    assert!(receiver.next().now_or_never().is_none());
    manager.update_keyspace_quota(keyspace_a, 2_000);
    receive_expected(
        &runtime,
        &mut receiver,
        &[(1, b"tenant-a"), (2, b"tenant-a")],
    );

    // Parent exhaustion blocks every class of A, while B's identically named
    // class continues. Increasing A's quota releases the original requests.
    assert!(manager.consume_sql_class_cpu(keyspace_a, 0, 20_000_000));
    let parent_waits = class_counter(WAIT_COUNTER, keyspace_a, 0);
    runtime
        .block_on(sender.send((
            batch_request([
                (5, get_request(&group_a, &key_a, read_ts)),
                (6, get_request(&default_a, &key_a, read_ts)),
                (7, get_request(&group_b, &key_b, read_ts)),
            ]),
            WriteFlags::default(),
        )))
        .unwrap();
    receive_expected(&runtime, &mut receiver, &[(7, b"tenant-b")]);
    assert!(try_wait(
        || class_counter(WAIT_COUNTER, keyspace_a, 0) > parent_waits,
        5
    ));
    assert!(receiver.next().now_or_never().is_none());
    manager.update_keyspace_quota(keyspace_a, 10_000);
    receive_expected(
        &runtime,
        &mut receiver,
        &[(5, b"tenant-a"), (6, b"tenant-a")],
    );
    runtime.block_on(sender.close()).unwrap();
}
