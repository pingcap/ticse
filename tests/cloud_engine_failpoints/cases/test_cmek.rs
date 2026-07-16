// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::time::Duration;

use api_version::ApiV2;
use cloud_encryption::KeyspaceEncryptionConfig;
use kvengine::ENCRYPTION_META_KEY;
use pd_client::PdClient;
use test_cloud_server::{ServerCluster, ServerClusterBuilder, try_wait};
use tikv::config::TikvConfig;
use txn_types::Key;

use super::{
    FailpointGuard, alloc_node_id, i_to_key, i_to_keyspace_key, i_to_val, new_security_config,
};

const KEYSPACE_ID: u32 = 42;
const UNAVAILABLE_STARTUP_SHARD_MASTER_KEY: &str = "unavailable-startup-shard-master-key";

fn get_region_id_for_keyspace(cluster: &ServerCluster, keyspace_id: u32) -> u64 {
    let keyspace_start = ApiV2::get_keyspace_prefix_by_id(keyspace_id);
    let encoded_key = Key::from_raw(&keyspace_start).into_encoded();
    cluster
        .get_pd_client()
        .get_region(&encoded_key)
        .unwrap()
        .get_id()
}

fn wait_shard_has_encryption_meta(cluster: &ServerCluster, node_id: u16, region_id: u64) {
    let ok = try_wait(
        || {
            cluster
                .get_kvengine(node_id)
                .get_shard(region_id)
                .is_some_and(|shard| shard.get_property(ENCRYPTION_META_KEY).is_some())
        },
        30,
    );
    assert!(ok, "shard {} should have encryption meta", region_id);
}

#[test]
fn test_cmek_unavailable_does_not_fail_tikv_startup() {
    test_util::init_log_for_test();

    let node_id = alloc_node_id();
    let mut cluster = ServerClusterBuilder::new(vec![node_id], |_, conf: &mut TikvConfig| {
        conf.security = new_security_config();
    })
    .pd_server_cnt(1)
    .build();
    cluster.wait_region_replicated(&[], 1);

    // Create and flush a keyspace shard whose persisted metadata references a
    // CMEK master key.
    cluster
        .get_pd_client()
        .set_keyspace_encryption(
            KEYSPACE_ID,
            KeyspaceEncryptionConfig {
                enabled: true,
                cmek_id: Some(UNAVAILABLE_STARTUP_SHARD_MASTER_KEY.to_owned()),
                vendor: Some("test".to_owned()),
                ..Default::default()
            },
        )
        .unwrap();

    let mut client = cluster.new_client();
    client.split_keyspace(KEYSPACE_ID);
    cluster.wait_pd_region_count(3);

    let region_id = get_region_id_for_keyspace(&cluster, KEYSPACE_ID);
    wait_shard_has_encryption_meta(&cluster, node_id, region_id);

    let key_for_keyspace = i_to_keyspace_key(KEYSPACE_ID);
    client.put_kv(0..16, &key_for_keyspace, i_to_val);
    cluster.flush_memtable(region_id).unwrap();
    assert!(
        cluster.wait_for_memtable_flushed(region_id, Duration::from_secs(10)),
        "keyspace shard memtable should be flushed before restart"
    );

    // Restart with the shard master key unavailable. Startup should keep the
    // shard metadata pending instead of aborting the TiKV process.
    cluster.stop_node(node_id);
    let _guard = FailpointGuard::new().cfg("cmek_test_master_key_decrypt_unavailable", "return");

    cluster.start_node(node_id, |_, conf: &mut TikvConfig| {
        conf.security = new_security_config();
    });
    wait_shard_has_encryption_meta(&cluster, node_id, region_id);

    // A healthy keyspace should remain writable after the restart.
    let mut client = cluster.new_client();
    client.put_kv(0..1, i_to_key, i_to_val);
}
