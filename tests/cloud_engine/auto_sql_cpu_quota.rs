// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2026 PingCAP, Inc.

use std::{
    sync::{Arc, Mutex},
    time::Duration,
};

use futures::FutureExt;
use grpcio::CallOption;
use kvproto::{
    coprocessor::{KeyRange, Request as CoprocessorRequest, Response as CoprocessorResponse},
    kvrpcpb::{BatchGetRequest, BatchGetResponse, Context, GetRequest, GetResponse},
};
use protobuf::Message;
use test_cloud_server::{
    ServerClusterBuilder, TryWaiter, alloc_node_id,
    client::ClusterClient,
    copr::{build_dag, build_row_key, build_row_val, build_schema},
};
use test_coprocessor::DagChunkSpliter;
use tidb_query_datatype::{codec::Datum, expr::EvalContext};
use tikv::coprocessor::REQ_TYPE_DAG;
use tikv_util::config::ReadableDuration;
use tipb::ResourceGroupTag;
use tokio::runtime::Runtime;

const RPC_TIMEOUT: Duration = Duration::from_secs(5);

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

#[test]
fn test_grpc_auto_sql_digest_is_shared_by_batch_get_and_coprocessor() {
    const TARGET: [u8; 32] = [0x31; 32];
    const SIBLING: [u8; 32] = [0x32; 32];
    const WINDOW: Duration = Duration::from_millis(100);

    fn with_digest(mut context: Context, digest: [u8; 32]) -> Context {
        let mut tag = ResourceGroupTag::default();
        tag.set_sql_digest(digest.to_vec());
        context.set_resource_group_tag(tag.write_to_bytes().unwrap());
        context
    }

    fn batch_get(context: &Context, key: &[u8], version: u64) -> BatchGetRequest {
        let mut request = BatchGetRequest::default();
        request.set_context(context.clone());
        request.set_keys(vec![key.to_vec()].into());
        request.set_version(version);
        request
    }

    fn assert_batch_value(response: &BatchGetResponse, key: &[u8], value: &[u8]) {
        assert!(!response.has_region_error(), "{:?}", response);
        assert!(!response.has_error(), "{:?}", response);
        assert_eq!(response.get_pairs().len(), 1);
        let pair = &response.get_pairs()[0];
        assert!(!pair.has_error(), "{:?}", pair);
        assert_eq!(pair.get_key(), key);
        assert_eq!(pair.get_value(), value);
    }

    fn assert_cop_row(response: &CoprocessorResponse) {
        assert!(!response.has_region_error(), "{:?}", response);
        assert!(!response.has_locked(), "{:?}", response);
        assert!(response.get_other_error().is_empty(), "{:?}", response);
        let mut select = tipb::SelectResponse::default();
        select.merge_from_bytes(response.get_data()).unwrap();
        assert!(!select.has_error(), "{:?}", select);
        let rows = DagChunkSpliter::new(select.take_chunks().into(), 1).collect::<Vec<_>>();
        assert_eq!(rows, vec![vec![Datum::I64(1)]]);
    }

    let node_id = alloc_node_id();
    let keyspace_a = 8_500_000 + u32::from(node_id) * 2;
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
        config.storage.use_separated_scheduler_pool = true;
        config.resource_control.enabled = true;
        config.resource_control.dry_run = false;
        let cpu = &mut config.resource_control.cpu_throttle;
        cpu.enabled = true;
        cpu.enable_pd_service_limit = false;
        cpu.keyspace_cpu_quotas = format!("{keyspace_a}:100,{keyspace_b}:100");
        cpu.refill_interval = ReadableDuration::millis(10);
        cpu.burst_window = ReadableDuration::secs(60);
        cpu.auto_sql_cpu.enabled = true;
        cpu.auto_sql_cpu.window = ReadableDuration(WINDOW);
        cpu.auto_sql_cpu.min_cpu_time = ReadableDuration::millis(1);
        // Keep the selected target through the bounded RPC checks; recovery
        // below is caused by quota growth, rather than a racing cooldown.
        cpu.auto_sql_cpu.cooldown_windows = 60;
    })
    .before_run_server(move |_, server| {
        *capture.lock().unwrap() = server.get_cpu_throttle_manager();
    })
    .build();
    let manager = captured_manager.lock().unwrap().take().unwrap();
    let mut client = cluster.new_client();
    let schema = build_schema("create table t42 (c1 int, pk(c1))");
    let mut eval_context = EvalContext::default();
    let key_a = build_row_key(keyspace_a, &schema, &mut eval_context, 1);
    let key_b = build_row_key(keyspace_b, &schema, &mut eval_context, 1);
    let end_a = build_row_key(keyspace_a, &schema, &mut eval_context, 2);
    let value = build_row_val(&schema, &mut eval_context, 1);
    for (keyspace, key) in [(keyspace_a, &key_a), (keyspace_b, &key_b)] {
        client.split_keyspace(keyspace);
        client.put_kv(0..1, |_| key.clone(), |_| value.clone());
    }
    let version = client.get_ts().into_inner();
    let default_a = tagged_context(&mut client, keyspace_a, &key_a);
    let target_a = with_digest(default_a.clone(), TARGET);
    let sibling_a = with_digest(default_a.clone(), SIBLING);
    let target_b = with_digest(tagged_context(&mut client, keyspace_b, &key_b), TARGET);
    let kv_client = client.get_kv_client(default_a.get_peer().get_store_id());
    let mut cop_request = CoprocessorRequest::default();
    cop_request.set_context(target_a.clone());
    cop_request.set_tp(REQ_TYPE_DAG);
    cop_request.set_start_ts(version);
    cop_request.set_data(
        build_dag("select c1 from t42", &schema)
            .write_to_bytes()
            .unwrap(),
    );
    let mut range = KeyRange::default();
    range.set_start(key_a.clone());
    range.set_end(end_a);
    cop_request.set_ranges(vec![range].into());

    // Both RPC shapes first succeed while the tenant is cold. The upstream
    // fingerprint is identical even though their execution paths differ.
    assert!(manager.limited_sql_digest(keyspace_a).is_none());
    assert_batch_value(
        &kv_client
            .kv_batch_get_opt(
                &batch_get(&target_a, &key_a, version),
                CallOption::default().timeout(RPC_TIMEOUT),
            )
            .unwrap(),
        &key_a,
        &value,
    );
    assert_cop_row(
        &kv_client
            .coprocessor_opt(&cop_request, CallOption::default().timeout(RPC_TIMEOUT))
            .unwrap(),
    );
    assert!(manager.limited_sql_digest(keyspace_a).is_none());

    // Feed a known CPU amount at each observation boundary. This exercises
    // the real cold -> observing -> limited transitions without relying on
    // machine speed or a CPU-burning workload to cross the watermarks.
    let mut seeded_cpu = 0;
    assert!(TryWaiter::timeout(5).interval_dur(WINDOW).try_wait(|| {
        manager.maintain_auto_sql_cpu();
        if manager.limited_sql_digest(keyspace_a) == Some(TARGET) {
            return true;
        }
        manager.consume_query_cpu(keyspace_a, Some(&TARGET), 20_000);
        seeded_cpu += 20_000;
        false
    }));
    assert!(seeded_cpu < 500_000);
    assert_eq!(manager.limited_sql_digest(keyspace_a), Some(TARGET));
    assert!(manager.limited_sql_digest(keyspace_b).is_none());

    // The target's 80% child has 4.8 CPU seconds of burst capacity. Charge
    // beyond that capacity while retaining positive tenant-parent budget.
    assert!(manager.consume_query_cpu(keyspace_a, Some(&TARGET), 5_200_000));
    assert!(
        manager
            .query_cpu_retry_at(keyspace_a, Some(&TARGET))
            .is_some()
    );
    assert!(
        manager
            .query_cpu_retry_at(keyspace_a, Some(&SIBLING))
            .is_none()
    );
    let release_manager = manager.clone();
    let release = tikv_util::DeferContext::new(move || {
        release_manager.update_keyspace_quota(keyspace_a, 10_000);
    });
    let mut blocked_batch = kv_client
        .kv_batch_get_async_opt(
            &batch_get(&target_a, &key_a, version),
            CallOption::default().timeout(RPC_TIMEOUT),
        )
        .unwrap();
    let mut blocked_cop = kv_client
        .coprocessor_async_opt(&cop_request, CallOption::default().timeout(RPC_TIMEOUT))
        .unwrap();

    // A different SQL and an untagged read in the same tenant keep running;
    // the identical digest in another tenant also retains independent budget.
    for (context, key) in [
        (&sibling_a, &key_a),
        (&default_a, &key_a),
        (&target_b, &key_b),
    ] {
        let response = kv_client
            .kv_batch_get_opt(
                &batch_get(context, key, version),
                CallOption::default().timeout(RPC_TIMEOUT),
            )
            .unwrap();
        assert_batch_value(&response, key, &value);
    }
    let mut sibling_cop = cop_request.clone();
    sibling_cop.set_context(sibling_a);
    assert_cop_row(
        &kv_client
            .coprocessor_opt(&sibling_cop, CallOption::default().timeout(RPC_TIMEOUT))
            .unwrap(),
    );

    // A positive deadline response proves that a tagged Cop request reached
    // the CPU gate. The original BatchGet and Cop calls must still be pending.
    let mut probe = cop_request.clone();
    probe.mut_context().set_max_execution_duration_ms(100);
    let response = kv_client
        .coprocessor_opt(&probe, CallOption::default().timeout(RPC_TIMEOUT))
        .unwrap();
    let mut expected_error = kvproto::errorpb::Error::default();
    tikv_util::deadline::set_deadline_exceeded_busy_error(&mut expected_error);
    expected_error.set_message(tikv::coprocessor::Error::DeadlineExceeded.to_string());
    assert_eq!(
        response.get_region_error(),
        &expected_error,
        "{:?}",
        response
    );
    assert!((&mut blocked_batch).now_or_never().is_none());
    assert!((&mut blocked_cop).now_or_never().is_none());
    assert_eq!(manager.limited_sql_digest(keyspace_a), Some(TARGET));
    assert!(
        manager
            .query_cpu_retry_at(keyspace_a, Some(&TARGET))
            .is_some()
    );

    // Growing the parent's quota raises the child's refill rate without
    // discarding debt. New eligible work wakes the pool to recalculate its
    // parked retry deadline at the new rate.
    drop(release);
    assert_value(
        &kv_client
            .kv_get_opt(
                &get_request(&default_a, &key_a, version),
                CallOption::default().timeout(RPC_TIMEOUT),
            )
            .unwrap(),
        &value,
    );
    let runtime = Runtime::new().unwrap();
    let (batch_response, cop_response) = runtime.block_on(async {
        tokio::time::timeout(RPC_TIMEOUT, async {
            futures::try_join!(blocked_batch, blocked_cop).unwrap()
        })
        .await
        .expect("automatic SQL CPU quota did not release the original RPCs")
    });
    assert_batch_value(&batch_response, &key_a, &value);
    assert_cop_row(&cop_response);
    assert_eq!(manager.limited_sql_digest(keyspace_a), Some(TARGET));
    assert!(
        manager
            .query_cpu_retry_at(keyspace_a, Some(&TARGET))
            .is_none()
    );
}
