// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2026 PingCAP, Inc.

//! Controlled failures through the real RestoreRegion gRPC service. The HTTP
//! endpoint replaces only Worker construction; Region routing and Apply are
//! real.

use std::net::TcpListener;

use futures::executor::block_on;
use grpcio::{CallOption, RpcStatusCode};
use hyper::{Body, Response, StatusCode};
use kvproto::{
    import_sstpb::{ImportSstClient, IngestResponse, RestoreRegionRequest, RestoreRegionSource},
    kvrpcpb::{ApiVersion, Context},
};
use test_cloud_server::{ServerCluster, ServerClusterBuilder, alloc_node_id_vec, must_wait};
use tikv::config::TikvConfig;

use super::classic_restore_retry_util::{ControlledWorker, WAIT_TIMEOUT};

fn request(context: Context) -> RestoreRegionRequest {
    let mut request = RestoreRegionRequest::default();
    request.set_context(context);
    request
        .mut_storage_backend()
        .mut_s3()
        .set_bucket("restore-errors".to_owned());
    let mut source = RestoreRegionSource::default();
    source.set_name("write.sst".to_owned());
    source.set_length(1);
    source.set_cf("write".to_owned());
    request.mut_sources().push(source);
    request
}

fn rpc_options() -> CallOption {
    CallOption::default().timeout(WAIT_TIMEOUT)
}

fn assert_rpc_error(result: grpcio::Result<IngestResponse>, expected: RpcStatusCode) {
    match result {
        Err(grpcio::Error::RpcFailure(status)) => assert_eq!(status.code(), expected, "{status:?}"),
        other => panic!("expected gRPC {:?}, got {:?}", expected, other),
    }
}

fn restore_context(cluster: &ServerCluster) -> (ImportSstClient, Context) {
    let mut client = cluster.new_client();
    let region_id = client.get_region_id(b"");
    let mut context = client.new_rpc_ctx(region_id, b"").unwrap();
    // RestoreRegion uses the target Store API, unlike a point-read context
    // whose API version the test client infers from its probe key.
    context.set_api_version(ApiVersion::V2);
    let channel = client.get_client_channel(context.get_peer().get_store_id());
    (ImportSstClient::new(channel), context)
}

#[test]
fn test_restore_region_rejects_follower_and_stale_epoch() {
    let nodes = alloc_node_id_vec(3);
    let mut cluster = ServerClusterBuilder::new(nodes.clone(), |_, _: &mut TikvConfig| {}).build();
    cluster.wait_region_replicated(&[], 3);
    let mut worker = ControlledWorker::new();
    for node in nodes {
        cluster
            .get_kvengine(node)
            .comp_client
            .add_remote_compactor(worker.address.clone());
    }
    let (leader_client, context) = restore_context(&cluster);

    // Malformed task identities fail before consulting Region state or Worker.
    for length in [1, 31, 33] {
        let mut invalid = request(context.clone());
        invalid.set_restore_task_id(vec![42; length]);
        assert_rpc_error(
            leader_client.restore_region_opt(&invalid, rpc_options()),
            RpcStatusCode::INVALID_ARGUMENT,
        );
    }

    // The follower must reject the request before any remote construction.
    let mut client = cluster.new_client();
    let region = client.get_region_by_id(context.get_region_id());
    let follower = region
        .peers
        .iter()
        .find(|peer| peer.get_store_id() != context.get_peer().get_store_id())
        .unwrap();
    let follower_client = ImportSstClient::new(client.get_client_channel(follower.get_store_id()));
    let mut follower_context = context.clone();
    follower_context.set_peer(follower.clone());
    let response = follower_client
        .restore_region_opt(&request(follower_context), rpc_options())
        .unwrap();
    assert!(response.get_error().has_not_leader(), "{:?}", response);

    // Preserve the caller's Region version instead of silently refreshing it.
    let mut stale_context = context;
    let stale_version = stale_context.get_region_epoch().get_version() - 1;
    stale_context.mut_region_epoch().set_version(stale_version);
    let mut stale_request = request(stale_context);
    stale_request.set_restore_task_id(vec![42; 32]);
    let response = leader_client
        .restore_region_opt(&stale_request, rpc_options())
        .unwrap();
    assert!(response.get_error().has_epoch_not_match(), "{:?}", response);
    worker.assert_request_count(0);
    cluster.stop();
}

#[test]
fn test_restore_region_reports_missing_and_unreachable_worker() {
    let nodes = alloc_node_id_vec(1);
    let mut cluster = ServerClusterBuilder::new(nodes.clone(), |_, _: &mut TikvConfig| {}).build();
    cluster.wait_region_replicated(&[], 1);
    let (client, context) = restore_context(&cluster);
    let request = request(context);
    assert_rpc_error(
        client.restore_region_opt(&request, rpc_options()),
        RpcStatusCode::UNAVAILABLE,
    );

    // Reserve an ephemeral address, then close it to produce a connection error.
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = format!("http://{}/compact", listener.local_addr().unwrap());
    drop(listener);
    cluster
        .get_kvengine(nodes[0])
        .comp_client
        .add_remote_compactor(address);
    assert_rpc_error(
        client.restore_region_opt(&request, rpc_options()),
        RpcStatusCode::UNAVAILABLE,
    );
    cluster.stop();
}

#[test]
fn test_restore_region_rejects_busy_and_releases_permit_after_worker_failure() {
    let nodes = alloc_node_id_vec(1);
    let mut cluster = ServerClusterBuilder::new(nodes.clone(), |_, config: &mut TikvConfig| {
        config.server.classic_restore_concurrency = 1;
    })
    .build();
    cluster.wait_region_replicated(&[], 1);
    let (client, context) = restore_context(&cluster);
    let region_id = context.get_region_id();
    let engine = cluster.get_kvengine(nodes[0]);
    must_wait(
        || {
            engine
                .get_shard_stat_opt(region_id)
                .is_some_and(|stat| stat.flushed)
        },
        30,
        || format!("Region {region_id} did not complete its initial flush"),
    );
    let mut worker = ControlledWorker::new();
    engine
        .comp_client
        .add_remote_compactor(worker.address.clone());
    let request = request(context);

    // Keep the first request inside Worker until the second RPC is rejected.
    let mut first = client
        .restore_region_async_opt(&request, rpc_options())
        .unwrap();
    let first_reply = worker.next_request(&mut first);
    let busy = client.restore_region_opt(&request, rpc_options()).unwrap();
    assert!(busy.get_error().has_server_is_busy(), "{:?}", busy);
    worker.assert_request_count(1);

    // Failure must reach the caller without retrying Worker or retaining a slot.
    first_reply
        .send(
            Response::builder()
                .status(StatusCode::INTERNAL_SERVER_ERROR)
                .body(Body::from("injected failure"))
                .unwrap(),
        )
        .unwrap();
    assert_rpc_error(block_on(first), RpcStatusCode::FAILED_PRECONDITION);
    worker.assert_request_count(1);

    // The next request obtains the released slot and succeeds with no output.
    let mut next = client
        .restore_region_async_opt(&request, rpc_options())
        .unwrap();
    worker
        .next_request(&mut next)
        .send(Response::new(Body::from(r#"{"outputs":[],"max_ts":0}"#)))
        .unwrap();
    let response = block_on(next).unwrap();
    assert!(!response.has_error(), "{:?}", response);
    worker.assert_request_count(2);
    cluster.stop();
}

#[test]
fn test_restore_region_rejects_epoch_changed_while_worker_is_pending() {
    let nodes = alloc_node_id_vec(1);
    let mut cluster = ServerClusterBuilder::new(nodes.clone(), |_, _: &mut TikvConfig| {}).build();
    cluster.wait_region_replicated(&[], 1);
    let (client, context) = restore_context(&cluster);
    let region_id = context.get_region_id();
    let original_version = context.get_region_epoch().get_version();
    let engine = cluster.get_kvengine(nodes[0]);
    must_wait(
        || {
            engine
                .get_shard_stat_opt(region_id)
                .is_some_and(|stat| stat.flushed)
        },
        30,
        || format!("Region {region_id} did not complete its initial flush"),
    );
    let mut worker = ControlledWorker::new();
    engine
        .comp_client
        .add_remote_compactor(worker.address.clone());

    // Worker admission proves that the initial snapshot accepted this epoch.
    let mut restore = client
        .restore_region_async_opt(&request(context), rpc_options())
        .unwrap();
    let reply = worker.next_request(&mut restore);
    let mut cluster_client = cluster.new_client();
    cluster_client
        .try_split(b"x\0\0\0restore-split", 30)
        .unwrap();
    // try_split refreshes this cache from the successful SplitRegion response.
    let changed_region = cluster_client.get_region_by_id(region_id);
    let changed_version = changed_region.epoch.get_version();
    assert!(changed_version > original_version);
    // Splitting creates a new shard version whose initial flush precedes epoch
    // validation at the ingest entry. Wait for that distinct precondition.
    must_wait(
        || {
            engine
                .get_shard_stat_opt(region_id)
                .is_some_and(|stat| stat.ver == changed_version && stat.flushed)
        },
        30,
        || {
            format!(
                "Region {region_id} version {changed_version} did not complete its initial flush"
            )
        },
    );

    // Returning a valid result must not replace the original request version
    // with the newer Region version before proposing nonempty output.
    reply
        .send(Response::new(Body::from(
            r#"{"outputs":[{"file_id":1,"smallest":"YQ==","biggest":"Yg==","meta_offset":4096}],"max_ts":20}"#,
        )))
        .unwrap();
    let response = block_on(restore).unwrap();
    assert!(response.get_error().has_epoch_not_match(), "{:?}", response);
    worker.assert_request_count(1);
    cluster.stop();
}

#[test]
fn test_restore_region_keeps_permit_after_client_cancellation() {
    let nodes = alloc_node_id_vec(1);
    let mut cluster = ServerClusterBuilder::new(nodes.clone(), |_, config: &mut TikvConfig| {
        config.server.classic_restore_concurrency = 1;
    })
    .build();
    cluster.wait_region_replicated(&[], 1);
    let (client, context) = restore_context(&cluster);
    let region_id = context.get_region_id();
    let engine = cluster.get_kvengine(nodes[0]);
    must_wait(
        || {
            engine
                .get_shard_stat_opt(region_id)
                .is_some_and(|stat| stat.flushed)
        },
        30,
        || format!("Region {region_id} did not complete its initial flush"),
    );
    let mut worker = ControlledWorker::new();
    engine
        .comp_client
        .add_remote_compactor(worker.address.clone());
    let request = request(context);

    // Cancel only after TiKV has started the remote work. The caller is gone,
    // but the actual importer task must continue to own the only Store slot.
    let mut first = client
        .restore_region_async_opt(&request, rpc_options())
        .unwrap();
    let first_reply = worker.next_request(&mut first);
    first.cancel();
    assert_rpc_error(block_on(first), RpcStatusCode::CANCELLED);
    let busy = client.restore_region_opt(&request, rpc_options()).unwrap();
    assert!(busy.get_error().has_server_is_busy(), "{:?}", busy);
    worker.assert_request_count(1);

    first_reply
        .send(
            Response::builder()
                .status(StatusCode::INTERNAL_SERVER_ERROR)
                .body(Body::from("injected failure after client cancellation"))
                .unwrap(),
        )
        .unwrap();

    // A rejected API-version probe observes slot release without starting more
    // Worker work or relying on a sleep to guess when the detached task ends.
    let mut probe = request.clone();
    probe.mut_context().set_api_version(ApiVersion::V1);
    must_wait(
        || match client.restore_region_opt(&probe, rpc_options()) {
            Err(grpcio::Error::RpcFailure(status)) => {
                assert_eq!(status.code(), RpcStatusCode::INVALID_ARGUMENT, "{status:?}");
                true
            }
            Ok(response) => {
                assert!(response.get_error().has_server_is_busy(), "{:?}", response);
                false
            }
            other => panic!("unexpected slot-release probe result: {:?}", other),
        },
        30,
        || "cancelled RestoreRegion retained its slot after Worker finished".to_owned(),
    );
    worker.assert_request_count(1);

    let mut next = client
        .restore_region_async_opt(&request, rpc_options())
        .unwrap();
    worker
        .next_request(&mut next)
        .send(Response::new(Body::from(r#"{"outputs":[],"max_ts":0}"#)))
        .unwrap();
    let response = block_on(next).unwrap();
    assert!(!response.has_error(), "{:?}", response);
    worker.assert_request_count(2);
    cluster.stop();
}

fn worker_failure(
    reason: rfstore::store::classic_restore::worker_protocol::ErrorReason,
) -> Response<Body> {
    use rfstore::store::classic_restore::worker_protocol::{ErrorResponse, encode_error_response};
    let error = ErrorResponse::from_safe_message("injected failure")
        .unwrap()
        .with_reason(reason);
    Response::builder()
        .status(reason.http_status())
        .body(Body::from(encode_error_response(&error).unwrap()))
        .unwrap()
}

#[test]
fn test_restore_region_rotates_workers_and_bounds_prepare_retries() {
    use rfstore::store::classic_restore::worker_protocol::ErrorReason;
    let nodes = alloc_node_id_vec(1);
    let mut cluster = ServerClusterBuilder::new(nodes.clone(), |_, _: &mut TikvConfig| {}).build();
    cluster.wait_region_replicated(&[], 1);
    let engine = cluster.get_kvengine(nodes[0]);
    let mut first = ControlledWorker::new();
    let mut second = ControlledWorker::new();
    engine
        .comp_client
        .add_remote_compactor(first.address.clone());
    let (client, context) = restore_context(&cluster);
    let mode = client
        .get_mode(&kvproto::import_sstpb::GetModeRequest::default())
        .unwrap();
    assert!(mode.get_supports_restore_region_retry());
    let mut rpc = client
        .restore_region_async_opt(&request(context), rpc_options())
        .unwrap();
    let reply = first.next_request(&mut rpc);
    engine
        .comp_client
        .add_remote_compactor(second.address.clone());
    reply
        .send(worker_failure(ErrorReason::AdmissionFull))
        .unwrap();
    for attempt in 2..=6 {
        let worker = if attempt % 2 == 0 {
            &mut second
        } else {
            &mut first
        };
        worker
            .next_request(&mut rpc)
            .send(worker_failure(ErrorReason::DependencyUnavailable))
            .unwrap();
    }
    assert_rpc_error(block_on(rpc), RpcStatusCode::UNAVAILABLE);
    first.assert_request_count(3);
    second.assert_request_count(3);
    cluster.stop();
}

#[test]
fn test_restore_region_limits_internal_retry_and_stops_on_permanent_error() {
    use rfstore::store::classic_restore::worker_protocol::ErrorReason;
    let nodes = alloc_node_id_vec(1);
    let mut cluster = ServerClusterBuilder::new(nodes.clone(), |_, _: &mut TikvConfig| {}).build();
    cluster.wait_region_replicated(&[], 1);
    let mut worker = ControlledWorker::new();
    cluster
        .get_kvengine(nodes[0])
        .comp_client
        .add_remote_compactor(worker.address.clone());
    let (client, context) = restore_context(&cluster);
    let request = request(context);
    let mut rpc = client
        .restore_region_async_opt(&request, rpc_options())
        .unwrap();
    for reason in [
        ErrorReason::Internal,
        ErrorReason::AdmissionFull,
        ErrorReason::Internal,
    ] {
        worker
            .next_request(&mut rpc)
            .send(worker_failure(reason))
            .unwrap();
    }
    assert_rpc_error(block_on(rpc), RpcStatusCode::INTERNAL);
    worker.assert_request_count(3);
    let mut rpc = client
        .restore_region_async_opt(&request, rpc_options())
        .unwrap();
    worker
        .next_request(&mut rpc)
        .send(worker_failure(ErrorReason::Corruption))
        .unwrap();
    assert_rpc_error(block_on(rpc), RpcStatusCode::DATA_LOSS);
    worker.assert_request_count(4);
    cluster.stop();
}
