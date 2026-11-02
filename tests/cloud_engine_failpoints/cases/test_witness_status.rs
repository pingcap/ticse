// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2026 PingCAP, Inc.

use std::{
    sync::Arc,
    time::{Duration, Instant},
};

use futures::executor::block_on;
use hyper::{Body, Client, Request, StatusCode};
use kvproto::metapb::Region;
use pd_client::PdClient;
use protobuf::Message;
use rfstore::store::StoreCapability;
use security::SecurityConfig;
use serde_json::Value;
use test_cloud_server::{ServerClusterBuilder, alloc_node_id_vec, cluster::ServerClusterExt};
use test_pd_client::{PdWrapper, TestPdClient};
use tikv_util::{
    codec::bytes::encode_bytes,
    config::{AbsoluteOrPercentSize, ReadableDuration},
    store::{new_peer, new_witness_peer},
};

use super::FailpointGuard;

struct StatusFixture {
    cluster: ServerClusterExt,
    pd: Arc<TestPdClient>,
    region: Region,
    leader_node: u16,
    log_node: u16,
}

fn status_fixture(full_follower: bool) -> StatusFixture {
    let nodes = alloc_node_id_vec(3);
    let log_node = nodes[2];
    let wrapper = PdWrapper::new_test(0, &SecurityConfig::default(), None);
    let pd = wrapper.test_client().unwrap();
    pd.disable_default_operator();
    let cluster = ServerClusterBuilder::new(nodes.clone(), |node, config| {
        config.raft_store.store_capability = if node == log_node {
            StoreCapability::LogOnly
        } else {
            StoreCapability::Full
        };
        config.storage.low_space_threshold = AbsoluteOrPercentSize::Percent(0.0);
        config.raft_store.split_region_check_tick_interval = ReadableDuration::secs(600);
    })
    .pd(wrapper)
    .build_ext();
    let mut data = cluster.new_client();
    data.put_kv(0..2, super::i_to_key, super::i_to_val);
    let region = pd.get_region(&encode_bytes(&super::i_to_key(0))).unwrap();
    if full_follower {
        pd.must_add_peer(
            region.get_id(),
            new_peer(cluster.get_store_id(nodes[1]), pd.alloc_id().unwrap()),
        );
    }
    pd.must_add_peer(
        region.get_id(),
        new_witness_peer(cluster.get_store_id(log_node), pd.alloc_id().unwrap()),
    );
    let (region, leader) = block_on(pd.get_region_leader_by_id(region.get_id()))
        .unwrap()
        .unwrap();
    let leader_node = cluster.get_server_node_id(leader.get_store_id()).unwrap();
    StatusFixture {
        cluster,
        pd,
        region,
        leader_node,
        log_node,
    }
}

#[test]
fn test_witness_http_diagnostics_distinguish_data_control_without_pd() {
    let mut fixture = status_fixture(true);
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    fixture.pd.set_available(false);
    block_on(
        fixture
            .pd
            .get_store_async(fixture.cluster.get_store_id(fixture.log_node)),
    )
    .unwrap_err();

    for (node, witness) in [(fixture.leader_node, false), (fixture.log_node, true)] {
        let request = Request::get(format!(
            "http://{}/debug/witness-e2e/regions/{}",
            fixture.cluster.status_addr(node),
            fixture.region.get_id(),
        ))
        .body(Body::empty())
        .unwrap();
        let response = runtime.block_on(Client::new().request(request)).unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let body = runtime
            .block_on(hyper::body::to_bytes(response.into_body()))
            .unwrap();
        let state: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(state["schema_version"], 1);
        assert_eq!(state["store_id"], fixture.cluster.get_store_id(node));
        assert_eq!(state["region_id"], fixture.region.get_id());
        assert_eq!(state["is_witness"], witness);
        assert_eq!(state["has_data_shard"], !witness);
        assert!(state["term"].as_u64().is_some());
        assert!(state["persisted_index"].as_u64().is_some());
        assert!(state["truncated_index"].as_u64().is_some());
        assert_eq!(
            state["region_epoch"]["version"],
            fixture.region.get_region_epoch().get_version()
        );
        assert_eq!(state["applied_index"].is_null(), witness);
        assert_eq!(state["control_applied_index"].is_null(), !witness);
        assert_eq!(
            state["raft_role"],
            if witness { "Follower" } else { "Leader" }
        );
    }

    // Malformed identifiers and absent peers must not invent a state record.
    for (suffix, expected) in [
        ("bad", StatusCode::BAD_REQUEST),
        ("0", StatusCode::BAD_REQUEST),
        ("18446744073709551615", StatusCode::NOT_FOUND),
    ] {
        let request = Request::get(format!(
            "http://{}/debug/witness-e2e/regions/{suffix}",
            fixture.cluster.status_addr(fixture.log_node)
        ))
        .body(Body::empty())
        .unwrap();
        let response = runtime.block_on(Client::new().request(request)).unwrap();
        assert_eq!(response.status(), expected);
    }
    fixture.pd.set_available(true);
    fixture.cluster.stop();
}

#[test]
fn test_ingest_http_excludes_log_store_from_data_space_admission() {
    // A 1F1W fixture isolates the filter boundary: only W is remote. Adding a
    // Full follower must retain the existing Full data-capacity requirement.
    for full_follower in [false, true] {
        let mut fixture = status_fixture(full_follower);
        let guard = FailpointGuard::new().cfg("mock_zero_follower_store_stats", "return");
        let mut change = kvenginepb::ChangeSet::default();
        change.set_shard_id(fixture.region.get_id());
        change.set_shard_ver(fixture.region.get_region_epoch().get_version());
        change.mut_ingest_files().set_max_ts(1);
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let deadline = Instant::now() + Duration::from_secs(15);
        loop {
            let request = Request::post(format!(
                "http://{}/ingest_files?cluster_id={}",
                fixture.cluster.status_addr(fixture.leader_node),
                fixture.pd.get_cluster_id().unwrap(),
            ))
            .body(Body::from(change.write_to_bytes().unwrap()))
            .unwrap();
            let response = runtime.block_on(Client::new().request(request)).unwrap();
            let status = response.status();
            let body = runtime
                .block_on(hyper::body::to_bytes(response.into_body()))
                .unwrap();
            let mut error = kvproto::errorpb::Error::default();
            if status != StatusCode::OK {
                error
                    .merge_from_bytes(&body)
                    .unwrap_or_else(|decode_error| {
                        panic!(
                            "ingest HTTP {} returned invalid error body {:?}: {:?}",
                            status, body, decode_error
                        )
                    });
            }
            if full_follower {
                assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR, "{:?}", error);
                assert!(error.has_not_leader(), "{:?}", error);
                assert!(
                    error.get_message().contains("stats not ready"),
                    "{:?}",
                    error
                );
                break;
            }
            if status == StatusCode::OK {
                break;
            }
            assert!(
                error.has_server_is_busy()
                    && error.get_server_is_busy().get_reason() == "witness retained-log pressure",
                "unexpected ingest HTTP {} error {:?}",
                status,
                error
            );
            assert!(
                Instant::now() < deadline,
                "ingest pressure did not clear: {:?}",
                error
            );
            std::thread::sleep(Duration::from_millis(10));
        }
        drop(guard);
        fixture.cluster.stop();
    }
}
