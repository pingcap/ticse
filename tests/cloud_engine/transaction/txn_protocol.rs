// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use kvproto::{coprocessor::Request as CoprocessorRequest, kvrpcpb::ResolveLockRequest};
use test_cloud_server::ServerCluster;
use tikv::storage::txn_protocol::TXN_PROTOCOL_VERSION_MAX;

use crate::{alloc_node_id, i_to_key};

#[test]
fn test_empty_region_resolve_lock_is_a_noop() {
    let node_id = alloc_node_id();
    let mut cluster = ServerCluster::new(vec![node_id], |_, _| {});
    let mut client = cluster.new_client();
    let key = b"empty-region-resolve-lock";
    // Serving a read confirms the leader has applied its current term.
    // Keep the region empty and leave the ResolveLock RPC under test single-shot.
    let ts = client.get_ts().into_inner();
    assert_eq!(client.get_key_version(&i_to_key(0), ts).unwrap(), None);
    let region = client.get_region_by_key(key);
    let ctx = client.new_rpc_ctx(region.id, key).unwrap();
    let store_id = ctx.get_peer().get_store_id();

    let mut request = ResolveLockRequest::default();
    request.set_context(ctx);
    let response = client
        .get_kv_client(store_id)
        .kv_resolve_lock(&request)
        .unwrap();
    assert!(!response.has_region_error(), "{:?}", response);
    assert!(!response.has_error(), "{:?}", response);
    cluster.stop();
}

#[test]
fn test_coprocessor_rejects_unsupported_txn_protocol_version() {
    let node_id = alloc_node_id();
    let mut cluster = ServerCluster::new(vec![node_id], |_, _| {});
    let mut client = cluster.new_client();
    let key = b"coprocessor-txn-protocol-version";
    let region = client.get_region_by_key(key);
    let mut ctx = client.new_rpc_ctx(region.id, key).unwrap();
    ctx.set_txn_protocol_version(TXN_PROTOCOL_VERSION_MAX + 1);
    let store_id = ctx.get_peer().get_store_id();

    let mut request = CoprocessorRequest::default();
    request.set_context(ctx);
    let response = client
        .get_kv_client(store_id)
        .coprocessor(&request)
        .unwrap();
    assert!(response.has_region_error(), "{:?}", response);
    assert!(response.get_region_error().has_incompatible_request());
    cluster.stop();
}
