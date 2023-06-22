// Copyright 2023 TiKV Project Authors. Licensed under Apache-2.0.

use api_version::ApiV2;
use kvengine::{table::blobtable::builder::BlobTableBuilderOptions, KvEnginePerKeyspaceConfig};
use test_cloud_server::ServerCluster;
use tikv_util::info;

use super::{alloc_node_id, i_to_val, keyspace_and_i_to_key};
use crate::{get_keyspace_prefix, is_region_belongs_to_keyspace};
#[test]
fn test_per_keyspace_config() {
    test_util::init_log_for_test();
    let node_ids = vec![alloc_node_id(), alloc_node_id(), alloc_node_id()];
    let mut cluster = ServerCluster::new(node_ids.clone(), |_, conf| {
        conf.kvengine.per_keyspace_configs = vec![KvEnginePerKeyspaceConfig {
            keyspace: 111,
            enable_blob_store: true,
        }];
        conf.kvengine.blob_table_builder_options = BlobTableBuilderOptions {
            min_blob_size: 100,
            ..Default::default()
        }
    });

    let mut client = cluster.new_client();
    let keyspace1_id_array = api_version::ApiV2::get_keyspace_id("x111".as_bytes());
    let keyspace1_u32 = api_version::ApiV2::get_u32_keyspace_id(keyspace1_id_array);
    let keyspace2_id_array = api_version::ApiV2::get_keyspace_id("x112".as_bytes());
    let keyspace2_u32 = api_version::ApiV2::get_u32_keyspace_id(keyspace2_id_array);
    client.put_kv(
        100..500,
        |i| keyspace_and_i_to_key(keyspace1_u32, i),
        i_to_val,
    );
    client.put_kv(
        100..500,
        |i| keyspace_and_i_to_key(keyspace2_u32, i),
        i_to_val,
    );
    client.split_keyspace(keyspace1_u32);
    // client.split_keyspace(keyspace2_u32);

    let pd_client = cluster.get_pd_client();
    let mut regions = pd_client.get_all_regions();
    regions.sort_by(|a, b| a.get_start_key().cmp(b.get_start_key()));

    info!("--1111111111111111111111asdf==============");
    let k1_start = get_keyspace_prefix(keyspace1_u32);
    let k1_end = get_keyspace_prefix(keyspace2_u32);
    for region in &regions {
        let keyspace_id_str = ApiV2::get_keyspace_id_str(region.start_key.as_slice());
        info!(
            "--1111111111111111111111asdf=============={}, {}, {:?}, {:?}, {:?}, {:?}",
            keyspace_id_str,
            keyspace1_u32.to_string(),
            region.get_start_key(),
            region.get_end_key(),
            k1_start,
            k1_end
        );

        if region.get_start_key().starts_with(&k1_start)
            && region.get_end_key().starts_with(&k1_end)
        {
            info!("belongs to region outside");
        }
        if is_region_belongs_to_keyspace(region, keyspace1_u32) {
            info!("-------------------------------------------------------asdf==============");

            for node_id in &node_ids {
                let kv_engine = cluster.get_kvengine(*node_id);
                let region_id = region.get_id();
                let stats = kv_engine.get_shard_stat(region_id);
                assert_ne!(stats.blob_table_count, 0);
            }
        } else {
            for node_id in &node_ids {
                let kv_engine = cluster.get_kvengine(*node_id);
                let region_id = region.get_id();
                let stats = kv_engine.get_shard_stat(region_id);
                assert_eq!(stats.blob_table_count, 0);
            }
        }
    }

    cluster.stop();
}
