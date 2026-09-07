// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use kvengine::{STORAGE_CLASS_KEY, new_change_set};
use rfstore::store::{Callback, StoreMsg};
use schema::schema::{StorageClass, StorageClassSpec};
use test_cloud_server::{ServerCluster, alloc_node_id_vec, must_wait};
use tikv_util::{config::ReadableDuration, defer};

use super::{i_to_key, i_to_val};

#[test]
fn test_storage_class_status_waits_for_follower_apply() {
    let nodes = alloc_node_id_vec(3);
    let mut cluster = ServerCluster::new(nodes.clone(), |_, cfg| {
        // Submit explicit conversions below without schema reconciliation.
        cfg.raft_store.split_region_check_tick_interval = ReadableDuration::secs(3600);
    });
    let mut client = cluster.new_client();
    client.put_kv(0..10, i_to_key, i_to_val);
    let region_id = client.get_region_id(&i_to_key(0));
    cluster.wait_region_replicated(&i_to_key(0), nodes.len());
    cluster.get_pd_client().disable_default_operator();
    let leader = cluster.leader_of_region(region_id).unwrap();
    let leader_node = cluster.get_server_node_id(leader.get_store_id()).unwrap();
    let followers = nodes
        .iter()
        .copied()
        .filter(|node| *node != leader_node)
        .collect::<Vec<_>>();
    let engine = cluster.get_kvengine(leader_node);
    let shard = engine.get_shard(region_id).unwrap();
    let collect = |node| {
        cluster.get_kvengine(node).collect_storage_class_status(
            shard.keyspace_id,
            42,
            StorageClass::Standard,
            vec![region_id],
        )
    };
    for node in &nodes {
        let status = collect(*node);
        assert_eq!((status.ready, status.total), (1, 1));
    }

    let propose = |spec: StorageClassSpec| {
        let mut cs = new_change_set(region_id, shard.ver);
        cs.set_property_key(STORAGE_CLASS_KEY.to_owned());
        cs.set_property_value(spec.marshal());
        cluster.send_store_msg(
            leader_node,
            StoreMsg::GenerateEngineChangeSet(cs, Callback::None),
        );
    };
    let failpoint = "before_prepare_storage_class_on_follower";
    fail::cfg(failpoint, "pause").unwrap();
    defer! { fail::remove(failpoint) }

    // Followers retain the original STANDARD state while IA work is queued.
    propose(StorageClass::Ia.into());
    must_wait(
        || shard.get_storage_class_spec().default_tier == StorageClass::Ia,
        10,
        || "leader did not apply IA".to_owned(),
    );
    must_wait(
        || followers.iter().all(|node| collect(*node).ready == 0),
        10,
        || "followers reported the old STANDARD tier while IA was pending".to_owned(),
    );
    for node in &followers {
        assert_eq!(
            cluster
                .get_kvengine(*node)
                .get_shard(region_id)
                .unwrap()
                .get_storage_class_spec(),
            StorageClassSpec::default(),
        );
    }

    // The leader can finish both conversions before either follower applies IA.
    propose(StorageClassSpec::default());
    must_wait(
        || collect(leader_node).ready == 1,
        10,
        || "leader did not return to STANDARD".to_owned(),
    );
    for node in &followers {
        let status = collect(*node);
        assert_eq!((status.ready, status.total), (0, 1));
    }

    // Applying both queued conversions makes every replica ready again.
    fail::remove(failpoint);
    must_wait(
        || nodes.iter().all(|node| collect(*node).ready == 1),
        10,
        || "replicas did not finish queued storage-class conversions".to_owned(),
    );
    client.verify_data_with_ref_store();
    cluster.stop();
}
