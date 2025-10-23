// Copyright 2025 TiKV Project Authors. Licensed under Apache-2.0.

use std::sync::Arc;

use api_version::{api_v2, ApiV2};
use rfstore::store::reset_bootstrap_keyspace_id;
use test_pd_client::sleep_ms;
use test_rfstore::*;
use tikv_util::{
    store::{new_learner_peer, new_peer},
    time::{Duration, Instant},
};

fn test_node_bootstrap_with_keyspace(keyspace_id: u32) {
    let keyspace_name = if keyspace_id == api_v2::DEFAULT_KEYSPACE_ID {
        None
    } else {
        Some(ApiV2::get_keyspace_prefix_by_id(keyspace_id))
    };
    let mut cluster = new_node_cluster_with_keyspace(0, 3, keyspace_name);
    let pd_client = Arc::clone(&cluster.pd_client);
    pd_client.disable_default_operator();
    // assume that there is a node  bootstrap the cluster and add region in pd
    // successfully
    cluster.add_first_region().unwrap();
    // now at same time start the another node, and will receive `cluster is not
    // bootstrap` it will try to bootstrap with a new region, but will failed
    // the region number still 1
    cluster.start().unwrap();
    cluster.check_regions_number(1);
    cluster.shutdown();
    sleep_ms(500);
    cluster.start().unwrap();
    cluster.check_regions_number(1);
}

#[test]
fn test_bootstrap() {
    for keyspace in [api_v2::DEFAULT_KEYSPACE_ID, api_v2::SYSTEM_KEYSPACE_ID] {
        reset_bootstrap_keyspace_id(keyspace);
        test_node_bootstrap_with_keyspace(keyspace);
    }
}

fn test_bootstrap_and_put_kvs(keyspace_id: u32) {
    let keyspace_name = if keyspace_id == api_v2::DEFAULT_KEYSPACE_ID {
        None
    } else {
        Some(ApiV2::get_keyspace_prefix_by_id(keyspace_id))
    };
    let mut cluster = new_node_cluster_with_keyspace(0, 3, keyspace_name);
    let pd_client = Arc::clone(&cluster.pd_client);
    pd_client.disable_default_operator();
    let r1 = cluster.run_conf_change();
    cluster.must_put(b"k1", b"v1");
    let timer = Instant::now();
    // If conf change relies on heartbeat, it will take more than 5 seconds to
    // finish, hence it must timeout.
    pd_client.must_add_peer(r1, new_learner_peer(2, 2));
    pd_client.must_add_peer(r1, new_peer(2, 2));
    must_get_equal(&cluster.get_engine(2), r1, b"k1", b"v1");
    assert!(timer.saturating_elapsed() < Duration::from_secs(5));
}

#[test]
fn test_bootstrap_with_kvs() {
    for keyspace in [api_v2::DEFAULT_KEYSPACE_ID, api_v2::SYSTEM_KEYSPACE_ID] {
        reset_bootstrap_keyspace_id(keyspace);
        test_bootstrap_and_put_kvs(keyspace);
    }
}
