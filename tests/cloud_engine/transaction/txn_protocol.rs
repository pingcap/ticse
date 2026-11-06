// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    collections::{HashMap, HashSet},
    time::{Duration, Instant},
};

use futures::{SinkExt, StreamExt, executor::block_on};
use grpcio::{CallOption, WriteFlags};
use kvproto::{
    coprocessor::Request as CoprocessorRequest,
    errorpb,
    kvrpcpb::{
        BatchRollbackRequest, CheckSecondaryLocksRequest, CheckTxnStatusRequest, CleanupRequest,
        CommitRequest, Context, GetRequest, KeyError, KeyRange, Mutation, Op,
        PessimisticLockRequest, PessimisticRollbackRequest, PrewriteRequest, ReadIndexRequest,
        ResolveLockRequest, ScanLockRequest, TxnHeartBeatRequest, TxnInfo,
    },
    tikvpb::{
        BatchCommandsRequest, BatchCommandsRequestRequest, BatchCommandsResponseResponse,
        TikvClient,
    },
};
use test_cloud_server::{
    ServerCluster,
    client::{ClusterClient, Error, PrewriteExt, TxnMutations},
};
use tikv::{
    server::build_forward_option,
    storage::{
        txn::RESOLVE_LOCK_BATCH_SIZE,
        txn_protocol::{
            TXN_PROTOCOL_VERSION_LEGACY, TXN_PROTOCOL_VERSION_MAX, TXN_PROTOCOL_VERSION_MIN,
            TXN_PROTOCOL_VERSION_SHARED_LOCK,
        },
    },
};
use txn_types::{TimeStamp, WriteType};

use super::helper::{
    must_unlocked, must_written_with_properties, new_lock_mutation, new_shared_lock_mutation,
};
use crate::{alloc_node_id_vec, i_to_key};

fn new_single_node_cluster(
    allow_legacy_shared_lock_declaration: bool,
) -> (ServerCluster, ClusterClient) {
    let cluster = ServerCluster::new(alloc_node_id_vec(1), |_, cfg| {
        cfg.pessimistic_txn.pipelined = false;
        cfg.storage.allow_legacy_shared_lock_declaration = allow_legacy_shared_lock_declaration;
    });
    cluster.wait_region_replicated(&[], 1);
    let mut client = cluster.new_client();
    let keyspace_id = api_version::ApiV2::get_u32_keyspace_id_by_key(&i_to_key(0)).unwrap();
    client.split_keyspace(keyspace_id);
    (cluster, client)
}

fn prepare_region_ctx(
    client: &mut ClusterClient,
    key: &[u8],
    txn_protocol_version: u32,
) -> (Context, TikvClient) {
    let region_id = client.get_region_id(key);
    let mut ctx = client.new_rpc_ctx(region_id, key).unwrap();
    ctx.set_txn_protocol_version(txn_protocol_version);
    let kv_client = client.get_kv_client(ctx.get_peer().get_store_id());
    (ctx, kv_client)
}

fn assert_incompatible(
    error: &errorpb::Error,
    provided: u32,
    min_compatible: u32,
    max_compatible: u32,
) {
    assert!(error.has_incompatible_request(), "error {:?}", error);
    let incompatible = error.get_incompatible_request();
    assert_eq!(
        incompatible.get_provided_txn_protocol_version(),
        provided,
        "error {:?}",
        error
    );
    assert_eq!(
        incompatible.get_min_compatible_txn_protocol_version(),
        min_compatible,
        "error {:?}",
        error
    );
    assert_eq!(
        incompatible.get_max_compatible_txn_protocol_version(),
        max_compatible,
        "error {:?}",
        error
    );
    assert_eq!(
        incompatible.get_reason(),
        errorpb::IncompatibleRequestReason::IncompatibleRequestReasonTxnProtocolVersionOutOfRange,
        "error {:?}",
        error
    );
    assert!(!incompatible.get_message().is_empty(), "error {:?}", error);
    assert_eq!(
        error.has_server_is_busy(),
        provided == TXN_PROTOCOL_VERSION_LEGACY
    );
    if error.has_server_is_busy() {
        assert_eq!(
            error.get_server_is_busy().get_reason(),
            "txn_protocol_incompatible"
        );
    }
}

fn assert_invalid_txn_request(error: &KeyError, reason: &str) {
    assert_eq!(
        error.get_abort(),
        format!("invalid_txn_request:{reason}"),
        "error {error:?}"
    );
}

fn pessimistic_lock_request(
    ctx: Context,
    primary_lock: Vec<u8>,
    key: Vec<u8>,
    start_version: u64,
    op: Op,
) -> PessimisticLockRequest {
    let mut mutation = Mutation::default();
    mutation.set_op(op);
    mutation.set_key(key.clone());

    let mut req = PessimisticLockRequest::default();
    req.set_context(ctx);
    req.set_mutations(vec![mutation].into());
    req.set_primary_lock(primary_lock);
    req.set_start_version(start_version);
    req.set_for_update_ts(start_version);
    req.set_lock_ttl(3_000);
    req
}

fn get_request(ctx: Context, key: Vec<u8>) -> GetRequest {
    let mut req = GetRequest::default();
    req.set_context(ctx);
    req.set_key(key);
    req.set_version(u64::MAX);
    req
}

fn batch_commands_get(req: GetRequest) -> BatchCommandsRequestRequest {
    let mut command = BatchCommandsRequestRequest::default();
    command.set_get(req);
    command
}

fn take_batch_responses(
    receiver: &mut grpcio::ClientDuplexReceiver<kvproto::tikvpb::BatchCommandsResponse>,
    expected_ids: &[u64],
) -> HashMap<u64, BatchCommandsResponseResponse> {
    let expected_count = expected_ids.len();
    let expected_ids = expected_ids.iter().copied().collect::<HashSet<_>>();
    assert_eq!(
        expected_ids.len(),
        expected_count,
        "duplicate expected response IDs"
    );
    let mut responses = HashMap::new();
    while responses.len() < expected_ids.len() {
        let mut batch_response = block_on(receiver.next())
            .expect("batch commands response stream ended early")
            .unwrap();
        let request_ids = batch_response.take_request_ids();
        let commands: Vec<_> = batch_response.take_responses().into();
        assert_eq!(request_ids.len(), commands.len());
        for (request_id, command) in request_ids.into_iter().zip(commands) {
            assert!(
                expected_ids.contains(&request_id),
                "unexpected response ID {}",
                request_id
            );
            assert!(
                responses.insert(request_id, command).is_none(),
                "duplicate response ID {}",
                request_id
            );
        }
    }
    responses
}

fn acquire_pessimistic_primary(
    client: &mut ClusterClient,
    primary_lock: &[u8],
    txn_protocol_version: u32,
    start_version: u64,
) {
    let (ctx, kv_client) = prepare_region_ctx(client, primary_lock, txn_protocol_version);
    let resp = kv_client
        .kv_pessimistic_lock(&pessimistic_lock_request(
            ctx,
            primary_lock.to_vec(),
            primary_lock.to_vec(),
            start_version,
            Op::PessimisticLock,
        ))
        .unwrap();
    assert!(!resp.has_region_error(), "resp {:?}", resp);
    assert!(resp.get_errors().is_empty(), "resp {:?}", resp);
}

fn prewrite_shared_holder(client: &mut ClusterClient, primary: &[u8], key: &[u8]) -> u64 {
    client.set_txn_protocol_version(TXN_PROTOCOL_VERSION_SHARED_LOCK);
    let start_ts = client.get_ts();
    let for_update_ts = client.get_ts();
    let (_, errors) = client
        .kv_pessimistic_lock(
            primary.to_vec().into(),
            vec![primary.to_vec().into()],
            start_ts,
            3_000,
            for_update_ts,
            None,
        )
        .unwrap();
    assert!(errors.is_empty(), "errors {:?}", errors);
    let (_, errors) = client
        .kv_shared_pessimistic_lock(
            primary.to_vec().into(),
            vec![key.to_vec().into()],
            start_ts,
            3_000,
            for_update_ts,
            None,
        )
        .unwrap();
    assert!(errors.is_empty(), "errors {:?}", errors);
    let mut txn = client.begin_transaction(Some(start_ts));
    client
        .kv_prewrite_ext(
            primary.to_vec().into(),
            Some(&vec![key.to_vec().into()]),
            TxnMutations::from_normal(vec![
                new_lock_mutation(primary.to_vec()),
                new_shared_lock_mutation(key.to_vec()),
            ]),
            &mut txn,
            PrewriteExt {
                for_update_ts,
                ..Default::default()
            },
        )
        .unwrap();
    start_ts.into_inner()
}

fn assert_shared_holder(client: &mut ClusterClient, key: &[u8], start_version: u64) {
    let (ctx, kv_client) = prepare_region_ctx(client, key, TXN_PROTOCOL_VERSION_SHARED_LOCK);
    let mut req = ScanLockRequest::default();
    req.set_context(ctx);
    req.set_start_key(key.to_vec());
    req.set_end_key([key, &[0]].concat());
    req.set_max_version(u64::MAX);
    req.set_limit(10);
    let resp = kv_client.kv_scan_lock(&req).unwrap();
    assert!(!resp.has_region_error(), "resp {:?}", resp);
    assert!(
        resp.get_locks().iter().any(|lock| {
            lock.get_lock_type() == Op::SharedLock
                && lock
                    .get_shared_lock_infos()
                    .iter()
                    .any(|holder| holder.get_lock_version() == start_version)
        }),
        "resp {:?}",
        resp
    );
}

fn assert_high_level_shared_lock_rejected(
    client: &mut ClusterClient,
    txn_protocol_version: u32,
    primary_lock: Vec<u8>,
    key: Vec<u8>,
    start_version: u64,
) {
    client.set_txn_protocol_version(txn_protocol_version);
    let start = Instant::now();
    let error = client
        .kv_shared_pessimistic_lock(
            primary_lock.into(),
            vec![key.clone().into()],
            start_version.into(),
            3_000,
            start_version.into(),
            None,
        )
        .unwrap_err();
    assert!(
        start.elapsed() < Duration::from_secs(5),
        "incompatible error was retried for {:?}",
        start.elapsed()
    );
    let Error::RegionError(error) = error else {
        panic!("expected incompatible region error, got {:?}", error);
    };
    assert_incompatible(
        &error,
        txn_protocol_version,
        TXN_PROTOCOL_VERSION_SHARED_LOCK,
        TXN_PROTOCOL_VERSION_MAX,
    );
    must_unlocked(client, &key);
}

fn check_txn_status_request(
    ctx: Context,
    key: Vec<u8>,
    start_version: u64,
    current_ts: u64,
) -> CheckTxnStatusRequest {
    let mut req = CheckTxnStatusRequest::default();
    req.set_context(ctx);
    req.set_primary_key(key);
    req.set_lock_ts(start_version);
    req.set_caller_start_ts(start_version);
    req.set_current_ts(current_ts);
    req.set_verify_is_primary(true);
    req
}

#[test]
fn test_txn_protocol_global_admission_is_checked_before_execution() {
    test_util::init_log_for_test();
    let (mut cluster, mut client) = new_single_node_cluster(false);

    for (index, version) in [
        TXN_PROTOCOL_VERSION_LEGACY,
        1,
        TXN_PROTOCOL_VERSION_SHARED_LOCK,
    ]
    .iter()
    .copied()
    .enumerate()
    {
        let key = i_to_key(index + 100);
        let (ctx, kv_client) = prepare_region_ctx(&mut client, &key, version);
        let mut req = GetRequest::default();
        req.set_context(ctx);
        req.set_key(key);
        req.set_version(u64::MAX);
        let resp = kv_client.kv_get(&req).unwrap();
        assert!(
            !resp.has_region_error(),
            "version {}, resp {:?}",
            version,
            resp
        );
    }

    let rejected_lock_key = i_to_key(110);
    let (ctx, kv_client) = prepare_region_ctx(
        &mut client,
        &rejected_lock_key,
        TXN_PROTOCOL_VERSION_MAX + 1,
    );
    let resp = kv_client
        .kv_pessimistic_lock(&pessimistic_lock_request(
            ctx,
            rejected_lock_key.clone(),
            rejected_lock_key.clone(),
            110,
            Op::PessimisticLock,
        ))
        .unwrap();
    assert!(resp.has_region_error(), "resp {:?}", resp);
    assert_incompatible(
        resp.get_region_error(),
        TXN_PROTOCOL_VERSION_MAX + 1,
        TXN_PROTOCOL_VERSION_MIN,
        TXN_PROTOCOL_VERSION_MAX,
    );
    assert!(resp.get_errors().is_empty(), "resp {:?}", resp);
    assert!(resp.get_values().is_empty(), "resp {:?}", resp);
    must_unlocked(&mut client, &rejected_lock_key);

    let rejected_write_key = i_to_key(111);
    let (ctx, kv_client) = prepare_region_ctx(
        &mut client,
        &rejected_write_key,
        TXN_PROTOCOL_VERSION_MAX + 1,
    );
    let mut mutation = Mutation::default();
    mutation.set_op(Op::Put);
    mutation.set_key(rejected_write_key.clone());
    mutation.set_value(b"must-not-be-written".to_vec());
    let mut req = PrewriteRequest::default();
    req.set_context(ctx);
    req.set_mutations(vec![mutation].into());
    req.set_primary_lock(rejected_write_key.clone());
    req.set_start_version(111);
    req.set_for_update_ts(111);
    req.set_lock_ttl(3_000);
    req.set_min_commit_ts(112);
    let resp = kv_client.kv_prewrite(&req).unwrap();
    assert!(resp.has_region_error(), "resp {:?}", resp);
    assert_incompatible(
        resp.get_region_error(),
        TXN_PROTOCOL_VERSION_MAX + 1,
        TXN_PROTOCOL_VERSION_MIN,
        TXN_PROTOCOL_VERSION_MAX,
    );
    assert!(resp.get_errors().is_empty(), "resp {:?}", resp);
    must_unlocked(&mut client, &rejected_write_key);

    cluster.stop();
}

#[test]
fn test_txn_protocol_rejects_invalid_transaction_requests() {
    test_util::init_log_for_test();
    let (mut cluster, mut client) = new_single_node_cluster(false);
    let key = i_to_key(170);
    let (ctx, kv_client) = prepare_region_ctx(&mut client, &key, TXN_PROTOCOL_VERSION_SHARED_LOCK);

    let mut req = PrewriteRequest::default();
    req.set_context(ctx.clone());
    let resp = kv_client.kv_prewrite(&req).unwrap();
    assert_invalid_txn_request(resp.get_errors().first().unwrap(), "zero_start_version");

    let resp = kv_client
        .kv_pessimistic_lock(&pessimistic_lock_request(
            ctx.clone(),
            key.clone(),
            key.clone(),
            0,
            Op::PessimisticLock,
        ))
        .unwrap();
    assert_invalid_txn_request(resp.get_errors().first().unwrap(), "zero_start_version");

    let mut req = PessimisticRollbackRequest::default();
    req.set_context(ctx.clone());
    req.set_keys(vec![key.clone()].into());
    let resp = kv_client.kv_pessimistic_rollback(&req).unwrap();
    assert_invalid_txn_request(resp.get_errors().first().unwrap(), "zero_start_version");

    let mut req = BatchRollbackRequest::default();
    req.set_context(ctx.clone());
    req.set_keys(vec![key.clone()].into());
    let resp = kv_client.kv_batch_rollback(&req).unwrap();
    assert_invalid_txn_request(resp.get_error(), "zero_start_version");

    let mut req = CommitRequest::default();
    req.set_context(ctx.clone());
    req.set_keys(vec![key.clone()].into());
    let resp = kv_client.kv_commit(&req).unwrap();
    assert_invalid_txn_request(resp.get_error(), "zero_start_version");

    let mut req = CleanupRequest::default();
    req.set_context(ctx.clone());
    req.set_key(key.clone());
    let resp = kv_client.kv_cleanup(&req).unwrap();
    assert_invalid_txn_request(resp.get_error(), "zero_start_version");

    let mut req = TxnHeartBeatRequest::default();
    req.set_context(ctx.clone());
    req.set_primary_lock(key.clone());
    let resp = kv_client.kv_txn_heart_beat(&req).unwrap();
    assert_invalid_txn_request(resp.get_error(), "zero_start_version");

    let mut req = CheckTxnStatusRequest::default();
    req.set_context(ctx.clone());
    req.set_primary_key(key.clone());
    let resp = kv_client.kv_check_txn_status(&req).unwrap();
    assert_invalid_txn_request(resp.get_error(), "zero_lock_ts");

    let mut req = CheckSecondaryLocksRequest::default();
    req.set_context(ctx.clone());
    req.set_keys(vec![key.clone()].into());
    let resp = kv_client.kv_check_secondary_locks(&req).unwrap();
    assert_invalid_txn_request(resp.get_error(), "zero_start_version");

    let mut req = ResolveLockRequest::default();
    req.set_context(ctx.clone());
    let resp = kv_client.kv_resolve_lock(&req).unwrap();
    assert!(!resp.has_region_error(), "resp {:?}", resp);
    assert!(!resp.has_error(), "resp {:?}", resp);

    let mut req = ResolveLockRequest::default();
    req.set_context(ctx.clone());
    req.set_keys(vec![key.clone()].into());
    let resp = kv_client.kv_resolve_lock(&req).unwrap();
    assert_invalid_txn_request(resp.get_error(), "zero_start_version");

    let mut txn_info = TxnInfo::default();
    txn_info.set_txn(0);
    let mut req = ResolveLockRequest::default();
    req.set_context(ctx);
    req.set_txn_infos(vec![txn_info].into());
    let resp = kv_client.kv_resolve_lock(&req).unwrap();
    assert_invalid_txn_request(resp.get_error(), "zero_txn_info");

    let mut txn_info = TxnInfo::default();
    txn_info.set_txn(1);
    txn_info.set_status(0);
    let mut req = ResolveLockRequest::default();
    req.set_context(prepare_region_ctx(&mut client, &key, TXN_PROTOCOL_VERSION_SHARED_LOCK).0);
    req.set_txn_infos(vec![txn_info].into());
    let resp = kv_client.kv_resolve_lock(&req).unwrap();
    assert!(!resp.has_region_error(), "resp {:?}", resp);
    assert!(!resp.has_error(), "resp {:?}", resp);

    let mut txn_info = TxnInfo::default();
    txn_info.set_txn(0);
    let mut req = ResolveLockRequest::default();
    req.set_context(prepare_region_ctx(&mut client, &key, TXN_PROTOCOL_VERSION_SHARED_LOCK).0);
    req.set_is_txn_file(true);
    req.set_txn_infos(vec![txn_info].into());
    let resp = kv_client.kv_resolve_lock(&req).unwrap();
    assert_invalid_txn_request(resp.get_error(), "zero_txn_info");

    must_unlocked(&mut client, &key);
    cluster.stop();
}

#[test]
fn test_txn_protocol_shared_wrapper_responses_require_declaration() {
    test_util::init_log_for_test();
    let (mut strict_cluster, mut strict_client) = new_single_node_cluster(false);

    let primary = i_to_key(220);
    let shared_key = i_to_key(221);
    let start_version = prewrite_shared_holder(&mut strict_client, &primary, &shared_key);
    for version in [TXN_PROTOCOL_VERSION_LEGACY, 1] {
        let (ctx, kv_client) = prepare_region_ctx(&mut strict_client, &shared_key, version);
        let resp = kv_client
            .kv_check_txn_status(&check_txn_status_request(
                ctx,
                shared_key.clone(),
                start_version,
                strict_client.get_ts().into_inner(),
            ))
            .unwrap();
        assert_incompatible(
            resp.get_region_error(),
            version,
            TXN_PROTOCOL_VERSION_SHARED_LOCK,
            TXN_PROTOCOL_VERSION_MAX,
        );
    }
    let (ctx, kv_client) = prepare_region_ctx(
        &mut strict_client,
        &shared_key,
        TXN_PROTOCOL_VERSION_SHARED_LOCK,
    );
    let resp = kv_client
        .kv_check_txn_status(&check_txn_status_request(
            ctx,
            shared_key.clone(),
            start_version,
            strict_client.get_ts().into_inner(),
        ))
        .unwrap();
    assert!(!resp.has_region_error(), "resp {:?}", resp);
    assert!(resp.get_error().has_primary_mismatch(), "resp {:?}", resp);

    let primary = i_to_key(222);
    let shared_key = i_to_key(223);
    let start_version = prewrite_shared_holder(&mut strict_client, &primary, &shared_key);
    let (ctx, kv_client) =
        prepare_region_ctx(&mut strict_client, &shared_key, TXN_PROTOCOL_VERSION_LEGACY);
    let mut req = TxnHeartBeatRequest::default();
    req.set_context(ctx);
    req.set_primary_lock(shared_key.clone());
    req.set_start_version(start_version);
    req.set_advise_lock_ttl(5_000);
    let resp = kv_client.kv_txn_heart_beat(&req).unwrap();
    assert_incompatible(
        resp.get_region_error(),
        TXN_PROTOCOL_VERSION_LEGACY,
        TXN_PROTOCOL_VERSION_SHARED_LOCK,
        TXN_PROTOCOL_VERSION_MAX,
    );

    let primary = i_to_key(224);
    let shared_key = i_to_key(225);
    let start_version = prewrite_shared_holder(&mut strict_client, &primary, &shared_key);
    let (ctx, kv_client) =
        prepare_region_ctx(&mut strict_client, &shared_key, TXN_PROTOCOL_VERSION_LEGACY);
    let mut req = CleanupRequest::default();
    req.set_context(ctx);
    req.set_key(shared_key.clone());
    req.set_start_version(start_version);
    req.set_current_ts(strict_client.get_ts().into_inner());
    let resp = kv_client.kv_cleanup(&req).unwrap();
    assert_incompatible(
        resp.get_region_error(),
        TXN_PROTOCOL_VERSION_LEGACY,
        TXN_PROTOCOL_VERSION_SHARED_LOCK,
        TXN_PROTOCOL_VERSION_MAX,
    );

    let primary = i_to_key(226);
    let shared_key = i_to_key(227);
    let start_version = prewrite_shared_holder(&mut strict_client, &primary, &shared_key);
    let (ctx, kv_client) =
        prepare_region_ctx(&mut strict_client, &shared_key, TXN_PROTOCOL_VERSION_LEGACY);
    let mut req = CheckSecondaryLocksRequest::default();
    req.set_context(ctx);
    req.set_keys(vec![shared_key.clone()].into());
    req.set_start_version(start_version);
    let resp = kv_client.kv_check_secondary_locks(&req).unwrap();
    assert_incompatible(
        resp.get_region_error(),
        TXN_PROTOCOL_VERSION_LEGACY,
        TXN_PROTOCOL_VERSION_SHARED_LOCK,
        TXN_PROTOCOL_VERSION_MAX,
    );

    let primary = i_to_key(228);
    let shared_key = i_to_key(229);
    let start_version = prewrite_shared_holder(&mut strict_client, &primary, &shared_key);
    let (ctx, kv_client) =
        prepare_region_ctx(&mut strict_client, &shared_key, TXN_PROTOCOL_VERSION_LEGACY);
    let mut req = ResolveLockRequest::default();
    req.set_context(ctx);
    req.set_keys(vec![shared_key].into());
    req.set_start_version(start_version);
    // A keyed ResolveLock request is converted to ResolveLockLite. Keep this
    // assertion here so the lite path cannot accidentally lose the request
    // declaration while reconstructing its reader.
    let resp = kv_client.kv_resolve_lock(&req).unwrap();
    assert_incompatible(
        resp.get_region_error(),
        TXN_PROTOCOL_VERSION_LEGACY,
        TXN_PROTOCOL_VERSION_SHARED_LOCK,
        TXN_PROTOCOL_VERSION_MAX,
    );
    strict_cluster.stop();

    let (mut exempt_cluster, mut exempt_client) = new_single_node_cluster(true);
    let primary = i_to_key(230);
    let shared_key = i_to_key(231);
    let start_version = prewrite_shared_holder(&mut exempt_client, &primary, &shared_key);
    let (ctx, kv_client) =
        prepare_region_ctx(&mut exempt_client, &shared_key, TXN_PROTOCOL_VERSION_LEGACY);
    let resp = kv_client
        .kv_check_txn_status(&check_txn_status_request(
            ctx,
            shared_key,
            start_version,
            exempt_client.get_ts().into_inner(),
        ))
        .unwrap();
    assert!(!resp.has_region_error(), "resp {:?}", resp);
    assert!(resp.get_error().has_primary_mismatch(), "resp {:?}", resp);
    exempt_cluster.stop();
}

#[test]
fn test_txn_protocol_region_resolve_lock_keeps_declaration_in_read_phase() {
    test_util::init_log_for_test();
    let (mut cluster, mut client) = new_single_node_cluster(false);
    let primary = i_to_key(240);
    let shared_key = i_to_key(241);
    let start_version = prewrite_shared_holder(&mut client, &primary, &shared_key);

    for version in [TXN_PROTOCOL_VERSION_LEGACY, 1] {
        let (ctx, kv_client) = prepare_region_ctx(&mut client, &shared_key, version);
        let mut txn_info = TxnInfo::default();
        txn_info.set_txn(start_version);
        let mut req = ResolveLockRequest::default();
        req.set_context(ctx);
        req.set_txn_infos(vec![txn_info].into());
        let resp = kv_client.kv_resolve_lock(&req).unwrap();
        assert!(resp.has_region_error(), "response {:?}", resp);
        assert_incompatible(
            resp.get_region_error(),
            version,
            TXN_PROTOCOL_VERSION_SHARED_LOCK,
            TXN_PROTOCOL_VERSION_MAX,
        );
        assert!(!resp.has_error(), "response {:?}", resp);
        assert_shared_holder(&mut client, &shared_key, start_version);
    }

    let (ctx, kv_client) =
        prepare_region_ctx(&mut client, &shared_key, TXN_PROTOCOL_VERSION_SHARED_LOCK);
    let mut txn_info = TxnInfo::default();
    txn_info.set_txn(start_version);
    let mut req = ResolveLockRequest::default();
    req.set_context(ctx);
    req.set_txn_infos(vec![txn_info].into());
    let resp = kv_client.kv_resolve_lock(&req).unwrap();
    assert!(
        !resp.has_region_error() && !resp.has_error(),
        "response {:?}",
        resp
    );
    must_unlocked(&mut client, &primary);
    must_unlocked(&mut client, &shared_key);
    cluster.stop();
}

#[test]
fn test_txn_protocol_region_resolve_lock_keeps_declaration_across_next_command() {
    test_util::init_log_for_test();
    let (mut cluster, mut client) = new_single_node_cluster(false);
    let primary = i_to_key(260);
    let normal_keys: Vec<_> = (0..RESOLVE_LOCK_BATCH_SIZE)
        .map(|offset| i_to_key(261 + offset))
        .collect();
    let shared_key = i_to_key(261 + RESOLVE_LOCK_BATCH_SIZE);

    client.set_txn_protocol_version(TXN_PROTOCOL_VERSION_SHARED_LOCK);
    let start_ts = client.get_ts();
    let for_update_ts = client.get_ts();
    let (_, errors) = client
        .kv_pessimistic_lock(
            primary.clone().into(),
            normal_keys.iter().cloned().map(Into::into).collect(),
            start_ts,
            3_000,
            for_update_ts,
            None,
        )
        .unwrap();
    assert!(errors.is_empty(), "errors {:?}", errors);
    let (_, errors) = client
        .kv_shared_pessimistic_lock(
            primary.clone().into(),
            vec![shared_key.clone().into()],
            start_ts,
            3_000,
            for_update_ts,
            None,
        )
        .unwrap();
    assert!(errors.is_empty(), "errors {:?}", errors);

    let mut mutations: Vec<_> = normal_keys.into_iter().map(new_lock_mutation).collect();
    mutations.push(new_shared_lock_mutation(shared_key.clone()));
    let mut txn = client.begin_transaction(Some(start_ts));
    client
        .kv_prewrite_ext(
            primary.clone().into(),
            None,
            TxnMutations::from_normal(mutations),
            &mut txn,
            PrewriteExt {
                for_update_ts,
                ..Default::default()
            },
        )
        .unwrap();

    // The first scan batch contains only ordinary locks. Resolving it produces
    // a NextCommand, whose next read must retain the legacy declaration before
    // it reaches the shared holder in the following batch.
    let (ctx, kv_client) = prepare_region_ctx(&mut client, &primary, TXN_PROTOCOL_VERSION_LEGACY);
    let mut txn_info = TxnInfo::default();
    txn_info.set_txn(start_ts.into_inner());
    let mut req = ResolveLockRequest::default();
    req.set_context(ctx);
    req.set_txn_infos(vec![txn_info].into());
    let resp = kv_client.kv_resolve_lock(&req).unwrap();
    assert!(resp.has_region_error(), "response {:?}", resp);
    assert_incompatible(
        resp.get_region_error(),
        TXN_PROTOCOL_VERSION_LEGACY,
        TXN_PROTOCOL_VERSION_SHARED_LOCK,
        TXN_PROTOCOL_VERSION_MAX,
    );
    must_unlocked(&mut client, &primary);
    assert_shared_holder(&mut client, &shared_key, start_ts.into_inner());

    let (ctx, kv_client) =
        prepare_region_ctx(&mut client, &shared_key, TXN_PROTOCOL_VERSION_SHARED_LOCK);
    let mut txn_info = TxnInfo::default();
    txn_info.set_txn(start_ts.into_inner());
    let mut req = ResolveLockRequest::default();
    req.set_context(ctx);
    req.set_txn_infos(vec![txn_info].into());
    let resp = kv_client.kv_resolve_lock(&req).unwrap();
    assert!(
        !resp.has_region_error() && !resp.has_error(),
        "response {:?}",
        resp
    );
    must_unlocked(&mut client, &shared_key);
    cluster.stop();
}

#[test]
fn test_txn_protocol_check_secondary_locks_keeps_nonmatching_shared_lock_lifecycle() {
    test_util::init_log_for_test();
    let (mut cluster, mut client) = new_single_node_cluster(false);
    let primary = i_to_key(530);
    let shared_key = i_to_key(531);
    let shared_start_ts = prewrite_shared_holder(&mut client, &primary, &shared_key);
    let checked_start_ts = client.get_ts();

    // The shared holder belongs to another transaction. CheckSecondaryLocks
    // must retain its protected-rollback behavior even for a legacy caller;
    // its shared-wrapper declaration gate only applies to a matching holder.
    let (ctx, kv_client) =
        prepare_region_ctx(&mut client, &shared_key, TXN_PROTOCOL_VERSION_LEGACY);
    let mut req = CheckSecondaryLocksRequest::default();
    req.set_context(ctx);
    req.set_keys(vec![shared_key.clone()].into());
    req.set_start_version(checked_start_ts.into_inner());
    let resp = kv_client.kv_check_secondary_locks(&req).unwrap();
    assert!(
        !resp.has_region_error() && !resp.has_error(),
        "response {:?}",
        resp
    );
    assert!(resp.get_locks().is_empty(), "response {:?}", resp);
    assert_eq!(resp.get_commit_ts(), 0, "response {:?}", resp);
    must_written_with_properties(
        &mut client,
        &shared_key,
        checked_start_ts,
        checked_start_ts,
        WriteType::Rollback,
    );
    assert_shared_holder(&mut client, &shared_key, shared_start_ts);

    // Once the unrelated holder is removed, the protected rollback must still
    // prevent a stale replay from committing the checked transaction.
    let (ctx, kv_client) =
        prepare_region_ctx(&mut client, &shared_key, TXN_PROTOCOL_VERSION_SHARED_LOCK);
    let mut resolve_req = ResolveLockRequest::default();
    resolve_req.set_context(ctx);
    resolve_req.set_keys(vec![shared_key.clone()].into());
    resolve_req.set_start_version(shared_start_ts);
    let resolve_resp = kv_client.kv_resolve_lock(&resolve_req).unwrap();
    assert!(
        !resolve_resp.has_region_error() && !resolve_resp.has_error(),
        "response {:?}",
        resolve_resp
    );
    must_unlocked(&mut client, &shared_key);

    let (ctx, kv_client) =
        prepare_region_ctx(&mut client, &shared_key, TXN_PROTOCOL_VERSION_SHARED_LOCK);
    let mut commit_req = CommitRequest::default();
    commit_req.set_context(ctx);
    commit_req.set_keys(vec![shared_key.clone()].into());
    commit_req.set_start_version(checked_start_ts.into_inner());
    commit_req.set_commit_version(checked_start_ts.into_inner() + 1);
    let commit_resp = kv_client.kv_commit(&commit_req).unwrap();
    assert!(
        !commit_resp.get_error().get_retryable().is_empty(),
        "response {:?}",
        commit_resp
    );
    must_written_with_properties(
        &mut client,
        &shared_key,
        checked_start_ts,
        checked_start_ts,
        WriteType::Rollback,
    );
    cluster.stop();
}

#[test]
fn test_txn_protocol_cleanup_and_batch_rollback_keep_shared_lock_lifecycle() {
    test_util::init_log_for_test();
    let (mut cluster, mut client) = new_single_node_cluster(false);

    for (offset, version) in [
        TXN_PROTOCOL_VERSION_LEGACY,
        1,
        TXN_PROTOCOL_VERSION_SHARED_LOCK,
    ]
    .iter()
    .enumerate()
    {
        let primary = i_to_key(540 + offset * 2);
        let shared_key = i_to_key(541 + offset * 2);
        let start_ts = prewrite_shared_holder(&mut client, &primary, &shared_key);
        let (ctx, kv_client) = prepare_region_ctx(&mut client, &primary, *version);
        let mut req = BatchRollbackRequest::default();
        req.set_context(ctx);
        req.set_keys(vec![primary.clone(), shared_key.clone()].into());
        req.set_start_version(start_ts);
        let resp = kv_client.kv_batch_rollback(&req).unwrap();
        assert!(
            !resp.has_region_error() && !resp.has_error(),
            "version {version}, response {:?}",
            resp
        );
        must_unlocked(&mut client, &primary);
        must_unlocked(&mut client, &shared_key);
    }

    for (offset, version) in [
        TXN_PROTOCOL_VERSION_LEGACY,
        1,
        TXN_PROTOCOL_VERSION_SHARED_LOCK,
    ]
    .iter()
    .enumerate()
    {
        let primary = i_to_key(550 + offset * 2);
        let shared_key = i_to_key(551 + offset * 2);
        let start_ts = prewrite_shared_holder(&mut client, &primary, &shared_key);
        let expired_ts = TimeStamp::compose(TimeStamp::new(start_ts).physical() + 3_001, 0);
        let (ctx, kv_client) = prepare_region_ctx(&mut client, &shared_key, *version);
        let mut req = CleanupRequest::default();
        req.set_context(ctx);
        req.set_key(shared_key.clone());
        req.set_start_version(start_ts);
        req.set_current_ts(expired_ts.into_inner());
        let resp = kv_client.kv_cleanup(&req).unwrap();
        assert!(
            !resp.has_region_error() && !resp.has_error(),
            "version {version}, response {:?}",
            resp
        );
        must_unlocked(&mut client, &shared_key);
    }
    cluster.stop();
}

#[test]
fn test_txn_protocol_read_index_does_not_expose_shared_lock_wrapper() {
    test_util::init_log_for_test();
    let (mut cluster, mut client) = new_single_node_cluster(false);
    let primary = i_to_key(560);
    let shared_key = i_to_key(561);
    let _start_ts = prewrite_shared_holder(&mut client, &primary, &shared_key);
    let read_ts = client.get_ts();
    let (ctx, kv_client) =
        prepare_region_ctx(&mut client, &shared_key, TXN_PROTOCOL_VERSION_LEGACY);
    let mut range = KeyRange::default();
    range.set_start_key(shared_key.clone());
    range.set_end_key([shared_key.as_slice(), &[0]].concat());
    let mut req = ReadIndexRequest::default();
    req.set_context(ctx);
    req.set_start_ts(read_ts.into_inner());
    req.set_ranges(vec![range].into());
    let resp = kv_client.read_index(&req).unwrap();
    assert!(
        !resp.has_region_error() && !resp.has_locked(),
        "response {:?}",
        resp
    );
    assert!(resp.get_read_index() > 0, "response {:?}", resp);
    cluster.stop();
}

#[test]
fn test_txn_protocol_forwarding_uses_execution_node_policy() {
    test_util::init_log_for_test();
    // Match PD's default three voters and preserve quorum during the restart.
    let node_ids = alloc_node_id_vec(3);
    let mut cluster = ServerCluster::new(node_ids.clone(), |_, cfg| {
        cfg.pessimistic_txn.pipelined = false;
    });
    cluster.wait_region_replicated(&[], 3);
    let mut client = cluster.new_client();
    let keyspace_id = api_version::ApiV2::get_u32_keyspace_id_by_key(&i_to_key(0)).unwrap();
    client.split_keyspace(keyspace_id);
    let primary = i_to_key(570);
    let shared_key = i_to_key(571);

    let region = client.get_region_by_key(&shared_key);
    let (_, leader) = block_on(client.pd_client().get_region_leader_by_id(region.id))
        .unwrap()
        .unwrap();
    let leader_node = cluster.get_server_node_id(leader.get_store_id()).unwrap();
    let forward_node = *node_ids
        .iter()
        .find(|node_id| **node_id != leader_node)
        .unwrap();
    // Only the forwarding node enables the legacy exemption. The target leader
    // remains strict, so it must apply its own policy to the forwarded request.
    cluster.restart_node(forward_node, Duration::ZERO, false, |_, cfg| {
        cfg.storage.allow_legacy_shared_lock_declaration = true;
    });
    cluster.wait_region_replicated(&[], 3);

    let start_version = prewrite_shared_holder(&mut client, &primary, &shared_key);
    let (ctx, _) = prepare_region_ctx(&mut client, &shared_key, TXN_PROTOCOL_VERSION_LEGACY);
    let forward_client = client.get_kv_client(cluster.get_store_id(forward_node));
    let target_addr = format!("127.0.0.1:{}", 21_000 + leader_node);
    let resp = forward_client
        .kv_check_txn_status_opt(
            &check_txn_status_request(ctx, shared_key, start_version, client.get_ts().into_inner()),
            build_forward_option(&target_addr),
        )
        .unwrap();
    assert_incompatible(
        resp.get_region_error(),
        TXN_PROTOCOL_VERSION_LEGACY,
        TXN_PROTOCOL_VERSION_SHARED_LOCK,
        TXN_PROTOCOL_VERSION_MAX,
    );
    cluster.stop();
}

#[test]
fn test_txn_protocol_batch_commands_rejects_only_incompatible_gets() {
    test_util::init_log_for_test();
    let (mut cluster, mut client) = new_single_node_cluster(false);
    let key = i_to_key(190);

    let (legacy_ctx, kv_client) =
        prepare_region_ctx(&mut client, &key, TXN_PROTOCOL_VERSION_LEGACY);
    let (supported_ctx, _) =
        prepare_region_ctx(&mut client, &key, TXN_PROTOCOL_VERSION_SHARED_LOCK);
    let (incompatible_ctx, _) = prepare_region_ctx(&mut client, &key, TXN_PROTOCOL_VERSION_MAX + 1);

    let (mut sender, mut receiver) = kv_client
        .batch_commands_opt(CallOption::default().timeout(Duration::from_secs(10)))
        .unwrap();
    let mut request = BatchCommandsRequest::default();
    request.set_request_ids(vec![1, 2, 3]);
    request.set_requests(
        vec![
            batch_commands_get(get_request(legacy_ctx, key.clone())),
            batch_commands_get(get_request(incompatible_ctx, key.clone())),
            batch_commands_get(get_request(supported_ctx, key.clone())),
        ]
        .into(),
    );
    block_on(sender.send((request, WriteFlags::default()))).unwrap();

    let mut responses = take_batch_responses(&mut receiver, &[1, 2, 3]);
    for id in [1, 3] {
        let response = responses.remove(&id).unwrap();
        assert!(response.has_get(), "response {:?}", response);
        assert!(
            !response.get_get().has_region_error(),
            "response {:?}",
            response
        );
    }
    let response = responses.remove(&2).unwrap();
    assert!(response.has_get(), "response {:?}", response);
    assert_incompatible(
        response.get_get().get_region_error(),
        TXN_PROTOCOL_VERSION_MAX + 1,
        TXN_PROTOCOL_VERSION_MIN,
        TXN_PROTOCOL_VERSION_MAX,
    );

    let (next_ctx, _) = prepare_region_ctx(&mut client, &key, TXN_PROTOCOL_VERSION_SHARED_LOCK);
    let mut next_request = BatchCommandsRequest::default();
    next_request.set_request_ids(vec![4]);
    next_request.set_requests(vec![batch_commands_get(get_request(next_ctx, key))].into());
    block_on(sender.send((next_request, WriteFlags::default()))).unwrap();
    let mut responses = take_batch_responses(&mut receiver, &[4]);
    let response = responses.remove(&4).unwrap();
    assert!(response.has_get(), "response {:?}", response);
    assert!(
        !response.get_get().has_region_error(),
        "response {:?}",
        response
    );
    block_on(sender.close()).unwrap();

    cluster.stop();
}

#[test]
fn test_txn_protocol_scan_lock_rejects_shared_wrapper_after_ordinary_lock() {
    test_util::init_log_for_test();
    let (mut strict_cluster, mut strict_client) = new_single_node_cluster(false);
    let primary = i_to_key(200);
    let shared_key = i_to_key(201);
    let start_ts = prewrite_shared_holder(&mut strict_client, &primary, &shared_key);
    let end_key = i_to_key(202);

    let (ctx, kv_client) =
        prepare_region_ctx(&mut strict_client, &primary, TXN_PROTOCOL_VERSION_LEGACY);
    let mut req = ScanLockRequest::default();
    req.set_context(ctx);
    req.set_start_key(primary.clone());
    req.set_end_key(end_key.clone());
    req.set_max_version(u64::MAX);
    req.set_limit(10);
    let resp = kv_client.kv_scan_lock(&req).unwrap();
    assert!(resp.has_region_error(), "resp {:?}", resp);
    assert_incompatible(
        resp.get_region_error(),
        TXN_PROTOCOL_VERSION_LEGACY,
        TXN_PROTOCOL_VERSION_SHARED_LOCK,
        TXN_PROTOCOL_VERSION_MAX,
    );
    assert!(resp.get_locks().is_empty(), "resp {:?}", resp);

    let (ctx, kv_client) = prepare_region_ctx(
        &mut strict_client,
        &primary,
        TXN_PROTOCOL_VERSION_SHARED_LOCK,
    );
    let mut req = ScanLockRequest::default();
    req.set_context(ctx);
    req.set_start_key(primary.clone());
    req.set_end_key(end_key.clone());
    req.set_max_version(u64::MAX);
    req.set_limit(10);
    let resp = kv_client.kv_scan_lock(&req).unwrap();
    assert!(!resp.has_region_error(), "resp {:?}", resp);
    assert!(
        resp.get_locks()
            .iter()
            .any(|lock| lock.get_lock_type() == Op::SharedLock),
        "resp {:?}",
        resp
    );

    let (ctx, kv_client) =
        prepare_region_ctx(&mut strict_client, &primary, TXN_PROTOCOL_VERSION_LEGACY);
    let mut req = ScanLockRequest::default();
    req.set_context(ctx);
    req.set_start_key(primary.clone());
    req.set_end_key(end_key.clone());
    req.set_max_version(start_ts - 1);
    req.set_limit(10);
    let resp = kv_client.kv_scan_lock(&req).unwrap();
    assert!(!resp.has_region_error(), "resp {:?}", resp);
    assert!(resp.get_locks().is_empty(), "resp {:?}", resp);
    strict_cluster.stop();

    let (mut exempt_cluster, mut exempt_client) = new_single_node_cluster(true);
    let primary = i_to_key(210);
    let shared_key = i_to_key(211);
    prewrite_shared_holder(&mut exempt_client, &primary, &shared_key);
    let (ctx, kv_client) =
        prepare_region_ctx(&mut exempt_client, &primary, TXN_PROTOCOL_VERSION_LEGACY);
    let mut req = ScanLockRequest::default();
    req.set_context(ctx);
    req.set_start_key(primary);
    req.set_end_key(i_to_key(212));
    req.set_max_version(u64::MAX);
    req.set_limit(10);
    let resp = kv_client.kv_scan_lock(&req).unwrap();
    assert!(!resp.has_region_error(), "resp {:?}", resp);
    assert!(
        resp.get_locks()
            .iter()
            .any(|lock| lock.get_lock_type() == Op::SharedLock),
        "resp {:?}",
        resp
    );
    exempt_cluster.stop();
}

#[test]
fn test_txn_protocol_shared_lock_requires_declaration_or_legacy_exemption() {
    test_util::init_log_for_test();
    let (mut strict_cluster, mut strict_client) = new_single_node_cluster(false);

    assert_high_level_shared_lock_rejected(
        &mut strict_client,
        TXN_PROTOCOL_VERSION_LEGACY,
        i_to_key(118),
        i_to_key(119),
        118,
    );
    assert_high_level_shared_lock_rejected(
        &mut strict_client,
        1,
        i_to_key(120),
        i_to_key(121),
        120,
    );

    for (index, version) in [TXN_PROTOCOL_VERSION_LEGACY, 1].iter().copied().enumerate() {
        let key = i_to_key(index + 120);
        let primary_lock = i_to_key(index + 140);
        let (ctx, kv_client) = prepare_region_ctx(&mut strict_client, &key, version);
        let resp = kv_client
            .kv_pessimistic_lock(&pessimistic_lock_request(
                ctx,
                primary_lock,
                key.clone(),
                120 + index as u64,
                Op::SharedPessimisticLock,
            ))
            .unwrap();
        assert!(
            resp.has_region_error(),
            "version {}, resp {:?}",
            version,
            resp
        );
        assert_incompatible(
            resp.get_region_error(),
            version,
            TXN_PROTOCOL_VERSION_SHARED_LOCK,
            TXN_PROTOCOL_VERSION_MAX,
        );
        assert!(resp.get_errors().is_empty(), "resp {:?}", resp);
        assert!(resp.get_values().is_empty(), "resp {:?}", resp);
        must_unlocked(&mut strict_client, &key);
    }

    let supported_key = i_to_key(122);
    let supported_primary_lock = i_to_key(142);
    acquire_pessimistic_primary(
        &mut strict_client,
        &supported_primary_lock,
        TXN_PROTOCOL_VERSION_SHARED_LOCK,
        122,
    );
    let (ctx, kv_client) = prepare_region_ctx(
        &mut strict_client,
        &supported_key,
        TXN_PROTOCOL_VERSION_SHARED_LOCK,
    );
    let resp = kv_client
        .kv_pessimistic_lock(&pessimistic_lock_request(
            ctx,
            supported_primary_lock.clone(),
            supported_key.clone(),
            122,
            Op::SharedPessimisticLock,
        ))
        .unwrap();
    assert!(!resp.has_region_error(), "resp {:?}", resp);
    assert!(resp.get_errors().is_empty(), "resp {:?}", resp);
    strict_cluster.stop();

    let (mut exempt_cluster, mut exempt_client) = new_single_node_cluster(true);
    let legacy_key = i_to_key(130);
    let legacy_primary_lock = i_to_key(150);
    acquire_pessimistic_primary(
        &mut exempt_client,
        &legacy_primary_lock,
        TXN_PROTOCOL_VERSION_LEGACY,
        130,
    );
    let (ctx, kv_client) =
        prepare_region_ctx(&mut exempt_client, &legacy_key, TXN_PROTOCOL_VERSION_LEGACY);
    let resp = kv_client
        .kv_pessimistic_lock(&pessimistic_lock_request(
            ctx,
            legacy_primary_lock.clone(),
            legacy_key.clone(),
            130,
            Op::SharedPessimisticLock,
        ))
        .unwrap();
    assert!(!resp.has_region_error(), "resp {:?}", resp);
    assert!(resp.get_errors().is_empty(), "resp {:?}", resp);
    let version_one_key = i_to_key(131);
    let (ctx, kv_client) = prepare_region_ctx(&mut exempt_client, &version_one_key, 1);
    let resp = kv_client
        .kv_pessimistic_lock(&pessimistic_lock_request(
            ctx,
            i_to_key(151),
            version_one_key.clone(),
            131,
            Op::SharedPessimisticLock,
        ))
        .unwrap();
    assert!(resp.has_region_error(), "resp {:?}", resp);
    assert_incompatible(
        resp.get_region_error(),
        1,
        TXN_PROTOCOL_VERSION_SHARED_LOCK,
        TXN_PROTOCOL_VERSION_MAX,
    );
    must_unlocked(&mut exempt_client, &version_one_key);

    exempt_cluster.stop();
}

#[test]
fn test_txn_protocol_rejection_has_no_partial_side_effects() {
    test_util::init_log_for_test();
    let (mut cluster, mut client) = new_single_node_cluster(false);

    let primary = i_to_key(160);
    let shared_key = i_to_key(161);
    let (ctx, kv_client) = prepare_region_ctx(&mut client, &primary, TXN_PROTOCOL_VERSION_LEGACY);
    let mut normal_mutation = Mutation::default();
    normal_mutation.set_op(Op::PessimisticLock);
    normal_mutation.set_key(primary.clone());
    let mut shared_mutation = Mutation::default();
    shared_mutation.set_op(Op::SharedPessimisticLock);
    shared_mutation.set_key(shared_key.clone());
    let mut req = PessimisticLockRequest::default();
    req.set_context(ctx);
    req.set_primary_lock(primary.clone());
    req.set_mutations(vec![normal_mutation, shared_mutation].into());
    req.set_start_version(160);
    req.set_for_update_ts(160);
    req.set_lock_ttl(3_000);
    let resp = kv_client.kv_pessimistic_lock(&req).unwrap();
    assert_incompatible(
        resp.get_region_error(),
        TXN_PROTOCOL_VERSION_LEGACY,
        TXN_PROTOCOL_VERSION_SHARED_LOCK,
        TXN_PROTOCOL_VERSION_MAX,
    );
    assert!(resp.get_errors().is_empty(), "resp {:?}", resp);
    assert!(resp.get_values().is_empty(), "resp {:?}", resp);
    must_unlocked(&mut client, &primary);
    must_unlocked(&mut client, &shared_key);

    let primary = i_to_key(162);
    let shared_key = i_to_key(163);
    let (ctx, kv_client) = prepare_region_ctx(&mut client, &primary, TXN_PROTOCOL_VERSION_LEGACY);
    let mut normal_mutation = Mutation::default();
    normal_mutation.set_op(Op::Lock);
    normal_mutation.set_key(primary.clone());
    let mut shared_mutation = Mutation::default();
    shared_mutation.set_op(Op::SharedLock);
    shared_mutation.set_key(shared_key.clone());
    let mut req = PrewriteRequest::default();
    req.set_context(ctx);
    req.set_primary_lock(primary.clone());
    req.set_mutations(vec![normal_mutation, shared_mutation].into());
    req.set_start_version(162);
    req.set_lock_ttl(3_000);
    req.set_min_commit_ts(163);
    let resp = kv_client.kv_prewrite(&req).unwrap();
    assert_incompatible(
        resp.get_region_error(),
        TXN_PROTOCOL_VERSION_LEGACY,
        TXN_PROTOCOL_VERSION_SHARED_LOCK,
        TXN_PROTOCOL_VERSION_MAX,
    );
    assert!(resp.get_errors().is_empty(), "resp {:?}", resp);
    must_unlocked(&mut client, &primary);
    must_unlocked(&mut client, &shared_key);

    // These requests contain only ordinary mutations. The second key reaches
    // the shared-lock declaration gate only after the first key has been
    // processed into the in-memory transaction buffer.
    let first_key = i_to_key(164);
    let held_key = i_to_key(165);
    let holder_start_ts = prewrite_shared_holder(&mut client, &i_to_key(166), &held_key);
    let request_start_ts = client.get_ts().into_inner();
    let (ctx, kv_client) = prepare_region_ctx(&mut client, &first_key, TXN_PROTOCOL_VERSION_LEGACY);
    let mut first_mutation = Mutation::default();
    first_mutation.set_op(Op::PessimisticLock);
    first_mutation.set_key(first_key.clone());
    let mut held_mutation = Mutation::default();
    held_mutation.set_op(Op::PessimisticLock);
    held_mutation.set_key(held_key.clone());
    let mut req = PessimisticLockRequest::default();
    req.set_context(ctx);
    req.set_primary_lock(first_key.clone());
    req.set_mutations(vec![first_mutation, held_mutation].into());
    req.set_start_version(request_start_ts);
    req.set_for_update_ts(request_start_ts);
    req.set_lock_ttl(3_000);
    let resp = kv_client.kv_pessimistic_lock(&req).unwrap();
    assert_incompatible(
        resp.get_region_error(),
        TXN_PROTOCOL_VERSION_LEGACY,
        TXN_PROTOCOL_VERSION_SHARED_LOCK,
        TXN_PROTOCOL_VERSION_MAX,
    );
    assert!(resp.get_errors().is_empty(), "resp {:?}", resp);
    assert!(resp.get_values().is_empty(), "resp {:?}", resp);
    must_unlocked(&mut client, &first_key);
    assert_shared_holder(&mut client, &held_key, holder_start_ts);

    let first_key = i_to_key(167);
    let held_key = i_to_key(168);
    let holder_start_ts = prewrite_shared_holder(&mut client, &i_to_key(169), &held_key);
    let request_start_ts = client.get_ts().into_inner();
    let min_commit_ts = client.get_ts().into_inner();
    let (ctx, kv_client) = prepare_region_ctx(&mut client, &first_key, TXN_PROTOCOL_VERSION_LEGACY);
    let mut first_mutation = Mutation::default();
    first_mutation.set_op(Op::Lock);
    first_mutation.set_key(first_key.clone());
    let mut held_mutation = Mutation::default();
    held_mutation.set_op(Op::Lock);
    held_mutation.set_key(held_key.clone());
    let mut req = PrewriteRequest::default();
    req.set_context(ctx);
    req.set_primary_lock(first_key.clone());
    req.set_mutations(vec![first_mutation, held_mutation].into());
    req.set_start_version(request_start_ts);
    req.set_lock_ttl(3_000);
    req.set_min_commit_ts(min_commit_ts);
    let resp = kv_client.kv_prewrite(&req).unwrap();
    assert_incompatible(
        resp.get_region_error(),
        TXN_PROTOCOL_VERSION_LEGACY,
        TXN_PROTOCOL_VERSION_SHARED_LOCK,
        TXN_PROTOCOL_VERSION_MAX,
    );
    assert!(resp.get_errors().is_empty(), "resp {:?}", resp);
    must_unlocked(&mut client, &first_key);
    assert_shared_holder(&mut client, &held_key, holder_start_ts);

    cluster.stop();
}

#[test]
fn test_empty_region_resolve_lock_is_a_noop() {
    test_util::init_log_for_test();
    let (mut cluster, mut client) = new_single_node_cluster(false);
    let key = i_to_key(580);
    let (ctx, kv_client) = prepare_region_ctx(&mut client, &key, TXN_PROTOCOL_VERSION_SHARED_LOCK);

    let mut request = ResolveLockRequest::default();
    request.set_context(ctx);
    let response = kv_client.kv_resolve_lock(&request).unwrap();
    assert!(!response.has_region_error(), "response {:?}", response);
    assert!(!response.has_error(), "response {:?}", response);

    cluster.stop();
}

#[test]
fn test_coprocessor_rejects_unsupported_txn_protocol_version() {
    test_util::init_log_for_test();
    let (mut cluster, mut client) = new_single_node_cluster(false);
    let key = i_to_key(581);
    let (ctx, kv_client) = prepare_region_ctx(&mut client, &key, TXN_PROTOCOL_VERSION_MAX + 1);

    let mut request = CoprocessorRequest::default();
    request.set_context(ctx);
    let response = kv_client.coprocessor(&request).unwrap();
    assert_incompatible(
        response.get_region_error(),
        TXN_PROTOCOL_VERSION_MAX + 1,
        TXN_PROTOCOL_VERSION_MIN,
        TXN_PROTOCOL_VERSION_MAX,
    );

    cluster.stop();
}
