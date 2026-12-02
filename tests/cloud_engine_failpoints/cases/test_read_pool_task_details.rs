// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2026 PingCAP, Inc.

use std::{
    collections::{HashMap, HashSet},
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use api_version::ApiV2;
use futures::{SinkExt, StreamExt, channel::oneshot, executor::block_on};
use grpcio::WriteFlags;
use kvproto::{
    coprocessor::{KeyRange, Request as CopRequest, Response as CopResponse, StoreBatchTask},
    kvrpcpb::{
        BatchGetRequest, CommandPri, Context, ExecDetailsV2, GetRequest, PoolTaskDetails,
        ScanLockRequest,
    },
    tikvpb::{BatchCommandsRequest, BatchCommandsRequestRequest, BatchCommandsResponseResponse},
};
use protobuf::Message;
use raftstore::store::{ReadStats, WriteStats};
use test_cloud_server::{ServerCluster, client::ClusterClient};
use test_coprocessor::{ColumnBuilder, DagSelect, TYPE_LONG, Table, TableBuilder};
use tikv::{
    config::{FairnessConfig, UnifiedReadPoolConfig},
    coprocessor::REQ_TYPE_ANALYZE,
    read_pool::{
        build_yatp_read_pool,
        test_util::{
            PoolTaskMetricsSyncObserverGuard, SpawnIdMockGuard,
            set_pool_task_metrics_sync_observer, set_spawn_task_id_mock,
        },
    },
    rpc_worker::{RpcTaskType, RpcWorkerPoolHandle},
    storage::{TestEngineBuilder, kv::FlowStatsReporter},
};
use tikv_util::yatp_pool::RpcTaskMetricType;
use tipb::{AnalyzeColumnsReq, AnalyzeReq, AnalyzeType};
use tracker::{PoolTaskMetrics, RequestType};
use txn_types::TimeStamp;

use super::{FailpointGuard, alloc_node_id};

const TEST_KEYSPACE_ID: u32 = 42;

#[derive(Debug)]
struct ObservedPoolTaskMetrics {
    spawn_id: u64,
    tracker_sync_sequence: u64,
    resource_group_tag: Vec<u8>,
    region_id: u64,
    request_type: RequestType,
    metrics: PoolTaskMetrics,
}

type ObservedMetrics = Arc<Mutex<Vec<ObservedPoolTaskMetrics>>>;

#[derive(Clone, Copy, Debug)]
struct ExpectedPoolTaskSync {
    spawn_id: u64,
    tracker_sync_sequence: u64,
}

impl ExpectedPoolTaskSync {
    fn single(spawn_id: u64) -> Self {
        Self {
            spawn_id,
            tracker_sync_sequence: 1,
        }
    }
}

fn observe_test_metrics(
    tag_prefix: Vec<u8>,
) -> (ObservedMetrics, PoolTaskMetricsSyncObserverGuard) {
    let observed = Arc::new(Mutex::new(Vec::new()));
    let observed_for_callback = Arc::clone(&observed);
    let guard = set_pool_task_metrics_sync_observer(
        move |spawn_id, tracker_sync_sequence, request_info, metrics| {
            if !request_info.resource_group_tag.starts_with(&tag_prefix) {
                return;
            }
            observed_for_callback
                .lock()
                .unwrap()
                .push(ObservedPoolTaskMetrics {
                    spawn_id,
                    tracker_sync_sequence,
                    resource_group_tag: request_info.resource_group_tag.clone(),
                    region_id: request_info.region_id,
                    request_type: request_info.request_type,
                    metrics: metrics.clone(),
                });
        },
    );
    (observed, guard)
}

#[derive(Default)]
struct SpawnIdMockState {
    spawn_ids: HashMap<(Vec<u8>, u64), u64>,
    used_spawn_ids: HashSet<u64>,
}

struct TestSpawnIdMock {
    state: Arc<Mutex<SpawnIdMockState>>,
    guard: Option<SpawnIdMockGuard>,
}

impl TestSpawnIdMock {
    fn new(tag_prefix: Vec<u8>) -> Self {
        let state = Arc::new(Mutex::new(SpawnIdMockState::default()));
        let state_for_callback = Arc::clone(&state);
        let guard = set_spawn_task_id_mock(move |resource_group_tag, region_id| {
            if !resource_group_tag.starts_with(&tag_prefix) {
                return None;
            }

            let mut state = state_for_callback.lock().unwrap();
            let key = (resource_group_tag.to_vec(), region_id);
            let spawn_id = *state.spawn_ids.get(&key).unwrap_or_else(|| {
                panic!(
                    "missing mocked spawn ID for tag {:?}, region {}",
                    resource_group_tag, region_id,
                )
            });
            assert!(
                state.used_spawn_ids.insert(spawn_id),
                "mocked spawn ID {} was used more than once",
                spawn_id,
            );
            Some(spawn_id)
        });
        Self {
            state,
            guard: Some(guard),
        }
    }

    fn expect(&self, spawn_id: u64, requests: impl IntoIterator<Item = (Vec<u8>, u64)>) {
        let mut state = self.state.lock().unwrap();
        assert!(
            !state.spawn_ids.values().any(|id| *id == spawn_id),
            "mocked spawn ID {} is already registered",
            spawn_id,
        );
        let mut request_count = 0;
        for request in requests {
            assert!(
                state.spawn_ids.insert(request, spawn_id).is_none(),
                "request already has a mocked spawn ID",
            );
            request_count += 1;
        }
        assert!(request_count > 0, "a mocked spawn ID needs a request");
    }

    fn assert_used(&self, spawn_id: u64) {
        assert!(
            self.state
                .lock()
                .unwrap()
                .used_spawn_ids
                .contains(&spawn_id),
            "mocked spawn ID {} was not used",
            spawn_id,
        );
    }
}

impl Drop for TestSpawnIdMock {
    fn drop(&mut self) {
        drop(self.guard.take());
        if std::thread::panicking() {
            return;
        }
        let state = self.state.lock().unwrap();
        let expected_spawn_ids: HashSet<_> = state.spawn_ids.values().copied().collect();
        assert_eq!(state.used_spawn_ids, expected_spawn_ids);
    }
}

fn tagged_context(
    client: &mut ClusterClient,
    key: &[u8],
    tag: &[u8],
    priority: CommandPri,
) -> (Context, u64, u64) {
    let region = client.get_region_by_key(key);
    let mut context = client.new_rpc_ctx(region.id, key).unwrap();
    context.set_keyspace_id(TEST_KEYSPACE_ID);
    context.set_resource_group_tag(tag.to_vec());
    context.set_priority(priority);
    let store_id = context.get_peer().get_store_id();
    (context, region.id, store_id)
}

fn assert_pool_task_details(
    observed: &ObservedMetrics,
    expected_sync: ExpectedPoolTaskSync,
    tag: &[u8],
    region_id: u64,
    request_type: RequestType,
    exec_details: &ExecDetailsV2,
) -> PoolTaskMetrics {
    assert!(
        exec_details.has_read_pool_task_details(),
        "missing read-pool task details for tag {:?}, region {}, request {:?}",
        tag,
        region_id,
        request_type,
    );

    let mut observed = observed.lock().unwrap();
    let positions: Vec<_> = observed
        .iter()
        .enumerate()
        .filter_map(|(index, item)| {
            (item.spawn_id == expected_sync.spawn_id
                && item.tracker_sync_sequence == expected_sync.tracker_sync_sequence
                && item.resource_group_tag == tag
                && item.region_id == region_id
                && item.request_type == request_type)
                .then_some(index)
        })
        .collect();
    assert_eq!(
        positions.len(),
        1,
        "expected exactly one raw metric sync for {:?}, tag {:?}, region {}, request {:?}; observed: {:?}",
        expected_sync,
        tag,
        region_id,
        request_type,
        *observed,
    );
    let metrics = observed.remove(positions[0]).metrics;
    drop(observed);

    let details = exec_details.get_read_pool_task_details();
    assert_details_equal(details, &metrics);
    assert_details_are_sane(details);
    metrics
}

fn assert_details_equal(details: &PoolTaskDetails, metrics: &PoolTaskMetrics) {
    assert_eq!(details.get_poll_count(), metrics.poll_count);
    assert_eq!(details.get_dispatch_count(), metrics.dispatch_count);
    assert_eq!(details.get_total_wall_nanos(), metrics.total_wall_nanos);
    assert_eq!(
        details.get_total_queue_wait_nanos(),
        metrics.total_queue_wait_nanos
    );
    assert_eq!(
        details.get_max_queue_wait_nanos(),
        metrics.max_queue_wait_nanos
    );
    assert_eq!(
        details.get_min_queue_wait_nanos(),
        metrics.min_queue_wait_nanos
    );
    assert_eq!(
        details.get_total_wake_wait_nanos(),
        metrics.total_wake_wait_nanos
    );
    assert_eq!(
        details.get_max_wake_wait_nanos(),
        metrics.max_wake_wait_nanos
    );
    assert_eq!(
        details.get_min_wake_wait_nanos(),
        metrics.min_wake_wait_nanos
    );
    assert_eq!(details.get_fair_queue_enabled(), metrics.fair_queue_enabled);
    assert_eq!(
        details.get_total_fair_queue_waited_task_slices(),
        metrics.total_fair_queue_waited_task_slices
    );
    assert_eq!(
        details.get_max_fair_queue_waited_task_slices(),
        metrics.max_fair_queue_waited_task_slices
    );
    assert_eq!(
        details.get_min_fair_queue_waited_task_slices(),
        metrics.min_fair_queue_waited_task_slices
    );
    assert_eq!(details.get_poll_cpu_nanos(), metrics.poll_cpu_nanos);
    assert_eq!(details.get_max_poll_cpu_nanos(), metrics.max_poll_cpu_nanos);
    assert_eq!(details.get_min_poll_cpu_nanos(), metrics.min_poll_cpu_nanos);
    assert_eq!(details.get_poll_wall_nanos(), metrics.poll_wall_nanos);
    assert_eq!(
        details.get_min_poll_wall_nanos(),
        metrics.min_poll_wall_nanos
    );
    assert_eq!(
        details.get_max_poll_wall_nanos(),
        metrics.max_poll_wall_nanos
    );
}

fn assert_details_are_sane(details: &PoolTaskDetails) {
    assert!(details.get_poll_count() > 0);
    assert!(details.get_dispatch_count() > 0);
    assert!(details.get_poll_count() >= details.get_dispatch_count());
    assert!(details.get_fair_queue_enabled());
    assert!(details.get_total_wall_nanos() >= details.get_poll_wall_nanos());
    assert_sample_bounds(
        details.get_total_queue_wait_nanos(),
        details.get_min_queue_wait_nanos(),
        details.get_max_queue_wait_nanos(),
    );
    assert_sample_bounds(
        details.get_total_wake_wait_nanos(),
        details.get_min_wake_wait_nanos(),
        details.get_max_wake_wait_nanos(),
    );
    assert_sample_bounds(
        details.get_total_fair_queue_waited_task_slices(),
        details.get_min_fair_queue_waited_task_slices(),
        details.get_max_fair_queue_waited_task_slices(),
    );
    assert_sample_bounds(
        details.get_poll_cpu_nanos(),
        details.get_min_poll_cpu_nanos(),
        details.get_max_poll_cpu_nanos(),
    );
    assert_sample_bounds(
        details.get_poll_wall_nanos(),
        details.get_min_poll_wall_nanos(),
        details.get_max_poll_wall_nanos(),
    );
}

fn assert_sample_bounds(total: u64, min: u64, max: u64) {
    assert!(min <= max, "min {} is greater than max {}", min, max);
    assert!(max <= total, "max {} is greater than total {}", max, total);
}

fn get_request(context: Context, key: &[u8], read_ts: TimeStamp) -> GetRequest {
    let mut request = GetRequest::default();
    request.set_context(context);
    request.set_key(key.to_vec());
    request.set_version(read_ts.into_inner());
    request
}

fn test_key(raw_key: &[u8]) -> Vec<u8> {
    let mut key = ApiV2::get_txn_keyspace_prefix(TEST_KEYSPACE_ID);
    key.extend_from_slice(raw_key);
    key
}

fn test_key_range(mut range: KeyRange) -> KeyRange {
    let start = test_key(range.get_start());
    let end = test_key(range.get_end());
    range.set_start(start);
    range.set_end(end);
    range
}

fn batch_get_request(
    context: Context,
    keys: impl IntoIterator<Item = Vec<u8>>,
    read_ts: TimeStamp,
) -> BatchGetRequest {
    let mut request = BatchGetRequest::default();
    request.set_context(context);
    request.set_keys(keys.into_iter().collect::<Vec<_>>().into());
    request.set_version(read_ts.into_inner());
    request
}

fn batch_commands_get(request: GetRequest) -> BatchCommandsRequestRequest {
    let mut command = BatchCommandsRequestRequest::default();
    command.set_get(request);
    command
}

fn send_batch_commands(
    client: &ClusterClient,
    store_id: u64,
    requests: Vec<(u64, BatchCommandsRequestRequest)>,
) -> HashMap<u64, BatchCommandsResponseResponse> {
    let request_count = requests.len();
    let kv_client = client.get_kv_client(store_id);
    let (mut sender, mut receiver) = kv_client.batch_commands().unwrap();
    let mut batch_request = BatchCommandsRequest::default();
    for (id, request) in requests {
        batch_request.mut_request_ids().push(id);
        batch_request.mut_requests().push(request);
    }
    block_on(sender.send((batch_request, WriteFlags::default()))).unwrap();

    let mut responses = HashMap::new();
    while responses.len() < request_count {
        let mut batch_response = block_on(receiver.next())
            .expect("batch commands response stream ended early")
            .unwrap();
        let ids = batch_response.take_request_ids();
        let commands: Vec<_> = batch_response.take_responses().into();
        assert_eq!(ids.len(), commands.len());
        responses.extend(ids.into_iter().zip(commands));
    }
    block_on(sender.close()).unwrap();
    responses
}

fn table_for_coprocessor() -> Table {
    TableBuilder::new()
        .add_col(
            "id",
            ColumnBuilder::new()
                .col_type(TYPE_LONG)
                .primary_key(true)
                .build(),
        )
        .build()
}

fn set_coprocessor_context(
    client: &mut ClusterClient,
    request: &mut CopRequest,
    tag: &[u8],
) -> (u64, u64) {
    let start_key = request.get_ranges()[0].get_start();
    let region = client.get_region_by_key(start_key);
    let mut context = client.new_rpc_ctx(region.id, start_key).unwrap();
    context.set_keyspace_id(TEST_KEYSPACE_ID);
    context.set_resource_group_tag(tag.to_vec());
    let store_id = context.get_peer().get_store_id();
    request.set_context(context);
    (region.id, store_id)
}

fn send_coprocessor(client: &ClusterClient, store_id: u64, request: &CopRequest) -> CopResponse {
    client.get_kv_client(store_id).coprocessor(request).unwrap()
}

#[test]
fn test_read_pool_task_details_match_their_requests() {
    let node_id = alloc_node_id();
    let tag_prefix = format!("read-pool-task-details/{node_id}/").into_bytes();
    let (observed, _observer_guard) = observe_test_metrics(tag_prefix.clone());
    let spawn_id_mock = TestSpawnIdMock::new(tag_prefix.clone());
    let _failpoint_guard = FailpointGuard::new()
        .cfg("force_batch_get_command", "return")
        .cfg("force_get_read_pool", "return");
    let cluster = ServerCluster::new(vec![node_id], |_, config| {
        config.readpool.unified.use_tokio = false;
        config.readpool.unified.min_thread_count = 1;
        config.readpool.unified.max_thread_count = 1;
        config.readpool.unified.keyspace_fairness.enabled = true;
        config.server.enable_request_batch = true;
    });
    let mut client = cluster.new_client();
    // Consume the startup window in which the peer can reject its first read
    // with `StaleCommand` because it has not applied to the current term yet.
    let read_ts = client.get_ts();
    let readiness_key = test_key(b"read-pool-task-details/readiness");
    client
        .get_key_version(&readiness_key, read_ts.into_inner())
        .unwrap();

    // Verify every non-batch RPC whose response already carries ExecDetailsV2.
    let get_spawn_id = 1001;
    let get_key = test_key(b"read-pool-task-details/get");
    let get_tag = [tag_prefix.as_slice(), b"get"].concat();
    let (context, get_region_id, get_store_id) =
        tagged_context(&mut client, &get_key, &get_tag, CommandPri::Normal);
    spawn_id_mock.expect(get_spawn_id, [(get_tag.clone(), get_region_id)]);
    let get_response = client
        .get_kv_client(get_store_id)
        .kv_get(&get_request(context, &get_key, read_ts))
        .unwrap();
    spawn_id_mock.assert_used(get_spawn_id);
    assert!(!get_response.has_region_error(), "{:?}", get_response);
    assert!(!get_response.has_error(), "{:?}", get_response);
    assert!(get_response.get_not_found());
    assert_pool_task_details(
        &observed,
        ExpectedPoolTaskSync::single(get_spawn_id),
        &get_tag,
        get_region_id,
        RequestType::KvGet,
        get_response.get_exec_details_v2(),
    );

    let batch_get_spawn_id = 1002;
    let batch_get_keys = vec![
        test_key(b"read-pool-task-details/batch-get-a"),
        test_key(b"read-pool-task-details/batch-get-b"),
    ];
    let batch_get_tag = [tag_prefix.as_slice(), b"batch-get"].concat();
    let (context, batch_get_region_id, batch_get_store_id) = tagged_context(
        &mut client,
        &batch_get_keys[0],
        &batch_get_tag,
        CommandPri::Normal,
    );
    spawn_id_mock.expect(
        batch_get_spawn_id,
        [(batch_get_tag.clone(), batch_get_region_id)],
    );
    let batch_get_response = client
        .get_kv_client(batch_get_store_id)
        .kv_batch_get(&batch_get_request(context, batch_get_keys, read_ts))
        .unwrap();
    spawn_id_mock.assert_used(batch_get_spawn_id);
    assert!(
        !batch_get_response.has_region_error(),
        "{:?}",
        batch_get_response,
    );
    assert!(!batch_get_response.has_error(), "{:?}", batch_get_response,);
    assert_pool_task_details(
        &observed,
        ExpectedPoolTaskSync::single(batch_get_spawn_id),
        &batch_get_tag,
        batch_get_region_id,
        RequestType::KvBatchGet,
        batch_get_response.get_exec_details_v2(),
    );

    let scan_lock_spawn_id = 1003;
    let scan_lock_start = test_key(b"read-pool-task-details/scan-lock-a");
    let scan_lock_end = test_key(b"read-pool-task-details/scan-lock-z");
    let scan_lock_tag = [tag_prefix.as_slice(), b"scan-lock"].concat();
    let (context, scan_lock_region_id, scan_lock_store_id) = tagged_context(
        &mut client,
        &scan_lock_start,
        &scan_lock_tag,
        CommandPri::Normal,
    );
    spawn_id_mock.expect(
        scan_lock_spawn_id,
        [(scan_lock_tag.clone(), scan_lock_region_id)],
    );
    let mut scan_lock_request = ScanLockRequest::default();
    scan_lock_request.set_context(context);
    scan_lock_request.set_start_key(scan_lock_start);
    scan_lock_request.set_end_key(scan_lock_end);
    scan_lock_request.set_max_version(read_ts.into_inner());
    scan_lock_request.set_limit(16);
    let scan_lock_response = client
        .get_kv_client(scan_lock_store_id)
        .kv_scan_lock(&scan_lock_request)
        .unwrap();
    spawn_id_mock.assert_used(scan_lock_spawn_id);
    assert!(
        !scan_lock_response.has_region_error(),
        "{:?}",
        scan_lock_response,
    );
    assert!(!scan_lock_response.has_error(), "{:?}", scan_lock_response,);
    assert_pool_task_details(
        &observed,
        ExpectedPoolTaskSync::single(scan_lock_spawn_id),
        &scan_lock_tag,
        scan_lock_region_id,
        RequestType::KvScanLock,
        scan_lock_response.get_exec_details_v2(),
    );

    // A high-priority Get cannot enter ReqBatcher and covers the ordinary
    // batch_commands dispatch path.
    let batch_command_spawn_id = 1004;
    let batch_command_key = test_key(b"read-pool-task-details/batch-command");
    let batch_command_tag = [tag_prefix.as_slice(), b"batch-command"].concat();
    let (context, batch_command_region_id, batch_command_store_id) = tagged_context(
        &mut client,
        &batch_command_key,
        &batch_command_tag,
        CommandPri::High,
    );
    spawn_id_mock.expect(
        batch_command_spawn_id,
        [(batch_command_tag.clone(), batch_command_region_id)],
    );
    let mut responses = send_batch_commands(
        &client,
        batch_command_store_id,
        vec![(
            100,
            batch_commands_get(get_request(context, &batch_command_key, read_ts)),
        )],
    );
    spawn_id_mock.assert_used(batch_command_spawn_id);
    let response = responses.remove(&100).unwrap();
    assert!(response.has_get(), "{:?}", response);
    assert_pool_task_details(
        &observed,
        ExpectedPoolTaskSync::single(batch_command_spawn_id),
        &batch_command_tag,
        batch_command_region_id,
        RequestType::KvGet,
        response.get_get().get_exec_details_v2(),
    );

    // Normal-priority Gets are forced into one batch_get_command task. Their
    // snapshots are cumulative, but each response must match the child tracker
    // selected at its own response boundary.
    let batch_get_command_spawn_id = 1010;
    let mut batched_requests = Vec::new();
    let mut batched_identities = HashMap::new();
    let mut batched_spawn_targets = Vec::new();
    for id in 200..204 {
        let key = test_key(format!("read-pool-task-details/batch-get-command-{id}").as_bytes());
        let tag = [
            tag_prefix.as_slice(),
            format!("batch-get-command-{id}").as_bytes(),
        ]
        .concat();
        let (context, region_id, store_id) =
            tagged_context(&mut client, &key, &tag, CommandPri::Normal);
        assert_eq!(store_id, batch_command_store_id);
        batched_requests.push((id, batch_commands_get(get_request(context, &key, read_ts))));
        batched_spawn_targets.push((tag.clone(), region_id));
        batched_identities.insert(id, (tag, region_id));
    }
    // ReqBatcher may choose any child as requests[0]. Register every child
    // identity as an alias for the one shared read-pool future.
    spawn_id_mock.expect(batch_get_command_spawn_id, batched_spawn_targets);
    let mut responses = send_batch_commands(&client, batch_command_store_id, batched_requests);
    spawn_id_mock.assert_used(batch_get_command_spawn_id);
    for id in 200..204 {
        let response = responses.remove(&id).unwrap();
        assert!(response.has_get(), "{:?}", response);
        let (tag, region_id) = batched_identities.remove(&id).unwrap();
        assert_pool_task_details(
            &observed,
            ExpectedPoolTaskSync {
                spawn_id: batch_get_command_spawn_id,
                tracker_sync_sequence: id - 199,
            },
            &tag,
            region_id,
            RequestType::KvBatchGetCommand,
            response.get_get().get_exec_details_v2(),
        );
    }

    // Split three empty table ranges so the DAG parent and child tasks have the
    // same tag but distinct region identities.
    let table = table_for_coprocessor();
    let ranges = [
        test_key_range(table.get_record_range(1, 2)),
        test_key_range(table.get_record_range(4, 5)),
        test_key_range(table.get_record_range(8, 9)),
    ];
    client.split(ranges[1].get_start());
    cluster.wait_keys_split(ranges[0].get_start(), ranges[1].get_start());
    client.split(ranges[2].get_start());
    cluster.wait_keys_split(ranges[1].get_start(), ranges[2].get_start());
    // Fence the post-split stale-command window before sending raw child tasks.
    for range in &ranges {
        client
            .get_key_version(range.get_start(), read_ts.into_inner())
            .unwrap();
    }

    // Analyze has its own coprocessor handler but is scheduled by the same read
    // pool as DAG requests.
    let analyze_spawn_id = 1020;
    let analyze_tag = [tag_prefix.as_slice(), b"analyze"].concat();
    let mut columns_request = AnalyzeColumnsReq::default();
    columns_request.set_columns_info(table.columns_info().into());
    let mut analyze = AnalyzeReq::default();
    analyze.set_tp(AnalyzeType::TypeColumn);
    analyze.set_col_req(columns_request);
    let mut analyze_request = CopRequest::default();
    analyze_request.set_start_ts(read_ts.into_inner());
    analyze_request.set_ranges(vec![ranges[0].clone()].into());
    analyze_request.set_tp(REQ_TYPE_ANALYZE);
    analyze_request.set_data(analyze.write_to_bytes().unwrap());
    let (analyze_region_id, analyze_store_id) =
        set_coprocessor_context(&mut client, &mut analyze_request, &analyze_tag);
    spawn_id_mock.expect(analyze_spawn_id, [(analyze_tag.clone(), analyze_region_id)]);
    let analyze_response = send_coprocessor(&client, analyze_store_id, &analyze_request);
    spawn_id_mock.assert_used(analyze_spawn_id);
    assert!(
        !analyze_response.has_region_error(),
        "{:?}",
        analyze_response,
    );
    assert!(
        analyze_response.get_other_error().is_empty(),
        "{:?}",
        analyze_response,
    );
    assert_pool_task_details(
        &observed,
        ExpectedPoolTaskSync::single(analyze_spawn_id),
        &analyze_tag,
        analyze_region_id,
        RequestType::CoprocessorAnalyze,
        analyze_response.get_exec_details_v2(),
    );

    // The parent and both StoreBatchTask children run as separate read-pool
    // tasks. StoreBatchTask.task_id only correlates child responses; region_id
    // identifies each destination tracker independently of its spawn ID.
    let dag_parent_spawn_id = 1021;
    let dag_tag = [tag_prefix.as_slice(), b"dag-batch"].concat();
    let mut dag_request = DagSelect::from(&table)
        .key_ranges(vec![ranges[0].clone()])
        .start_ts(read_ts)
        .build();
    let (dag_region_id, dag_store_id) =
        set_coprocessor_context(&mut client, &mut dag_request, &dag_tag);
    spawn_id_mock.expect(dag_parent_spawn_id, [(dag_tag.clone(), dag_region_id)]);
    let mut child_expectations = HashMap::new();
    for (store_batch_task_id, child_spawn_id, range) in
        [(22, 1022, ranges[1].clone()), (23, 1023, ranges[2].clone())]
    {
        let region = client.get_region_by_key(range.get_start());
        let context = client.new_rpc_ctx(region.id, range.get_start()).unwrap();
        let mut task = StoreBatchTask::default();
        task.set_task_id(store_batch_task_id);
        task.set_region_id(region.id);
        task.set_region_epoch(context.get_region_epoch().clone());
        task.set_peer(context.get_peer().clone());
        task.set_ranges(vec![range].into());
        dag_request.mut_tasks().push(task);
        spawn_id_mock.expect(child_spawn_id, [(dag_tag.clone(), region.id)]);
        child_expectations.insert(store_batch_task_id, (region.id, child_spawn_id));
    }
    let dag_response = send_coprocessor(&client, dag_store_id, &dag_request);
    spawn_id_mock.assert_used(dag_parent_spawn_id);
    for (_, child_spawn_id) in child_expectations.values() {
        spawn_id_mock.assert_used(*child_spawn_id);
    }
    assert!(!dag_response.has_region_error(), "{:?}", dag_response);
    assert!(
        dag_response.get_other_error().is_empty(),
        "{:?}",
        dag_response,
    );
    assert_pool_task_details(
        &observed,
        ExpectedPoolTaskSync::single(dag_parent_spawn_id),
        &dag_tag,
        dag_region_id,
        RequestType::CoprocessorDag,
        dag_response.get_exec_details_v2(),
    );
    assert_eq!(dag_response.get_batch_responses().len(), 2);
    for child_response in dag_response.get_batch_responses() {
        assert!(!child_response.has_region_error(), "{:?}", child_response,);
        assert!(
            child_response.get_other_error().is_empty(),
            "{:?}",
            child_response,
        );
        let (region_id, child_spawn_id) = child_expectations
            .remove(&child_response.get_task_id())
            .expect("unexpected StoreBatchTask response");
        assert_pool_task_details(
            &observed,
            ExpectedPoolTaskSync::single(child_spawn_id),
            &dag_tag,
            region_id,
            RequestType::CoprocessorDag,
            child_response.get_exec_details_v2(),
        );
    }
    assert!(child_expectations.is_empty());

    let observed = observed.lock().unwrap();
    assert!(
        observed.is_empty(),
        "unexpected extra raw metric snapshots: {:?}",
        *observed,
    );
}

const RPC_WORKER_POLL_CPU_METRIC: &str = "tikv_rpc_worker_poll_cpu_duration_seconds";
const SECONDS_PER_HOUR: u64 = 60 * 60;

#[derive(Clone)]
struct RpcMetricReporter;

impl FlowStatsReporter for RpcMetricReporter {
    fn report_read_stats(&self, _read_stats: ReadStats) {}
    fn report_write_stats(&self, _write_stats: WriteStats) {}
}

fn rpc_poll_sample_count(keyspace_label: &str, task_type: RpcTaskMetricType) -> u64 {
    prometheus::gather()
        .into_iter()
        .find(|family| family.get_name() == RPC_WORKER_POLL_CPU_METRIC)
        .and_then(|family| {
            family.get_metric().iter().find_map(|metric| {
                let labels = metric.get_label();
                let matches = |key: &str, value: &str| {
                    labels
                        .iter()
                        .any(|label| label.get_name() == key && label.get_value() == value)
                };
                (matches("keyspace_id", keyspace_label) && matches("type", task_type.label()))
                    .then(|| metric.get_histogram().get_sample_count())
            })
        })
        .unwrap_or(0)
}

struct ReleaseRpcTaskOnDrop(Option<oneshot::Sender<()>>);

impl Drop for ReleaseRpcTaskOnDrop {
    fn drop(&mut self) {
        if let Some(tx) = self.0.take() {
            let _ = tx.send(());
        }
    }
}

#[test]
fn test_inactive_rpc_stream_metrics_are_removed_from_prometheus() {
    const RPC_KEYSPACE_ID: u32 = 71;
    let config = UnifiedReadPoolConfig {
        min_thread_count: 1,
        max_thread_count: 1,
        max_tasks_per_worker: 10,
        auto_adjust_pool_size: false,
        enable_yatp_keyspace_metrics: true,
        keyspace_fairness: FairnessConfig {
            enabled: false,
            ..Default::default()
        },
        ..Default::default()
    };
    let engine = TestEngineBuilder::new().build().unwrap();
    let pool = build_yatp_read_pool(&config, RpcMetricReporter, engine, None);
    let read_pool = pool.handle();
    let rpc_pool = RpcWorkerPoolHandle::new(read_pool.clone(), &Default::default());

    let (started_tx, started_rx) = std::sync::mpsc::channel();
    let (release_tx, release_rx) = oneshot::channel();
    let mut release = ReleaseRpcTaskOnDrop(Some(release_tx));
    let (done_tx, done_rx) = std::sync::mpsc::channel();
    rpc_pool
        .spawn(
            RPC_KEYSPACE_ID,
            RpcTaskType::StreamRecv,
            CommandPri::Normal,
            None,
            async move {
                started_tx.send(()).unwrap();
                release_rx.await.unwrap();
                done_tx.send(()).unwrap();
            },
        )
        .unwrap();
    started_rx
        .recv_timeout(Duration::from_secs(5))
        .expect("RPC worker task did not start");

    let deadline = Instant::now() + Duration::from_secs(5);
    while rpc_poll_sample_count(&RPC_KEYSPACE_ID.to_string(), RpcTaskMetricType::StreamRecv) == 0 {
        assert!(
            Instant::now() < deadline,
            "RPC poll CPU metric was not recorded before cleanup"
        );
        std::thread::sleep(Duration::from_millis(5));
    }

    // Use a value relative to the current monotonic clock so the test remains
    // deterministic on runners whose uptime is already greater than a fixed
    // timestamp.
    let future_now_secs = (tikv_util::time::Instant::now_coarse().second().max(0) as u64)
        .saturating_add(SECONDS_PER_HOUR);
    let failpoint_action = format!("return({future_now_secs})");
    let _failpoint = FailpointGuard::new().cfg("yatp_keyspace_now_secs", &failpoint_action);
    read_pool.maintain_keyspaces_if_needed();

    let deadline = Instant::now() + Duration::from_secs(5);
    while rpc_poll_sample_count(&RPC_KEYSPACE_ID.to_string(), RpcTaskMetricType::StreamRecv) != 0 {
        assert!(
            Instant::now() < deadline,
            "inactive stream keyspace metrics were not removed"
        );
        std::thread::sleep(Duration::from_millis(5));
    }

    // The stream is still alive and wakes after cleanup. The next poll
    // recreates the metrics target from the registry.
    release.0.take().unwrap().send(()).unwrap();
    done_rx
        .recv_timeout(Duration::from_secs(5))
        .expect("RPC worker task did not finish");
    let deadline = Instant::now() + Duration::from_secs(5);
    while rpc_poll_sample_count(&RPC_KEYSPACE_ID.to_string(), RpcTaskMetricType::StreamRecv) == 0 {
        assert!(
            Instant::now() < deadline,
            "RPC poll CPU metric was not recreated after the stream woke"
        );
        std::thread::sleep(Duration::from_millis(5));
    }
}
