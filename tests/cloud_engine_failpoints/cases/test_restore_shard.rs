// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::{thread, time::Duration};

use http::StatusCode;
use hyper::{body::to_bytes, Body, Request};
use kvenginepb::ChangeSet;
use pd_client::PdClient;
use protobuf::Message;
use test_cloud_server::{alloc_node_id_vec, ServerCluster, TryWaiter};
use test_rfstore::load_region_local_state;
use tikv::config::TikvConfig;
use tokio::runtime::Runtime;

use crate::cases::{i_to_key, i_to_val};

fn build_restore_shard_request(
    cluster: &ServerCluster,
    leader_node_id: u16,
    region_id: u64,
) -> ChangeSet {
    let kvengine = cluster.get_kvengine(leader_node_id);
    let shard = kvengine.get_shard(region_id).unwrap();
    let snap = kvengine.get_snap_access(region_id).unwrap();
    let (_, snapshot_bytes) = snap.marshal(
        &[(
            shard.range.outer_start.clone(),
            shard.range.outer_end.clone(),
        )],
        false,
        false,
    );

    let mut cs = ChangeSet::default();
    cs.merge_from_bytes(&snapshot_bytes).unwrap();
    let snapshot = cs.take_snapshot();
    cs.set_restore_shard(snapshot);
    cs
}

async fn post_restore_shard(status_addr: String, body: Vec<u8>) -> (StatusCode, bytes::Bytes) {
    let request = Request::post(format!("http://{status_addr}/restore-shard"))
        .body(Body::from(body))
        .unwrap();
    let response = hyper::Client::new().request(request).await.unwrap();
    let status = response.status();
    let body = to_bytes(response.into_body()).await.unwrap();
    (status, body)
}

#[test]
fn test_restore_shard_waits_for_leader_persist() {
    test_util::init_log_for_test();

    let runtime = Runtime::new().unwrap();
    let mut cluster = ServerCluster::new(alloc_node_id_vec(3), |_, conf: &mut TikvConfig| {
        conf.raft_store.cmd_batch_concurrent_ready_max_count = 0;
        conf.raft_store.store_io_pool_size = 1;
        conf.raft_store.max_apply_unpersisted_log_limit = 10_000;
    });
    cluster.wait_region_replicated(&[], 3);

    let pd_client = cluster.get_pd_client();
    pd_client.disable_default_operator();

    let mut client = cluster.new_client();
    client.put_kv(0..20, i_to_key, i_to_val);
    client.verify_data_with_ref_store();
    client.split(&i_to_key(10));
    cluster.wait_pd_region_count(2);

    let region = pd_client.get_region(&i_to_key(0)).unwrap();
    let old_version = region.get_region_epoch().get_version();
    let leader_peer = cluster.leader_of_region(region.get_id()).unwrap();
    let leader_store_id = leader_peer.get_store_id();
    let leader_node_id = cluster.get_server_node_id(leader_store_id).unwrap();

    TryWaiter::timeout(10).must_wait(
        || {
            cluster
                .leader_of_region(region.get_id())
                .is_some_and(|leader| leader.get_id() == leader_peer.get_id())
                && cluster
                    .get_kvengine(leader_node_id)
                    .get_shard(region.get_id())
                    .is_some_and(|shard| shard.is_active() && shard.get_initial_flushed())
        },
        || format!("region {} is not ready on leader store", region.get_id()),
    );

    let store = pd_client.get_store(leader_store_id).unwrap();
    let request = build_restore_shard_request(&cluster, leader_node_id, region.get_id())
        .write_to_bytes()
        .unwrap();

    let rfstore_before_save_fp = "rfstore_before_save_on_store";
    fail::cfg(
        rfstore_before_save_fp,
        &format!("return({leader_store_id})"),
    )
    .unwrap();

    let restore_task = runtime.spawn(post_restore_shard(store.status_address.clone(), request));

    thread::sleep(Duration::from_secs(1));
    if restore_task.is_finished() {
        let (status, body) = runtime.block_on(restore_task).unwrap();
        panic!(
            "restore-shard finished before leader persist: status {status}, body {}",
            String::from_utf8_lossy(&body)
        );
    }

    let persisted_state =
        load_region_local_state(&cluster.get_rfengine(leader_node_id), leader_peer.get_id())
            .unwrap();
    assert_eq!(
        persisted_state
            .get_region()
            .get_region_epoch()
            .get_version(),
        old_version,
        "restore-shard should not update persisted region state before leader persist"
    );

    fail::remove(rfstore_before_save_fp);

    let (status, body) = runtime.block_on(restore_task).unwrap();
    assert_eq!(
        status,
        StatusCode::OK,
        "restore-shard should succeed after leader persist: {}",
        String::from_utf8_lossy(&body)
    );

    TryWaiter::timeout(10).must_wait(
        || {
            load_region_local_state(&cluster.get_rfengine(leader_node_id), leader_peer.get_id())
                .is_some_and(|state| {
                    state.get_region().get_region_epoch().get_version() == old_version + 1
                })
        },
        || {
            format!(
                "persisted region state on leader store does not advance to version {}",
                old_version + 1
            )
        },
    );

    cluster.stop();
}
