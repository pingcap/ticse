// Copyright 2025 TiKV Project Authors. Licensed under Apache-2.0.

use std::time::Duration;

use futures::executor::block_on;
use kvengine::ia::util::IaConfig;
use rand::prelude::*;
use schema::schema::StorageClass;
use test_cloud_server::{
    alloc_node_id_vec,
    keyspace::{make_row_key, CreateKeyspaceOptions},
    must_wait, MajorCompactionTarget, ServerClusterBuilder, ServerClusterExt,
};
use test_util::init_log_for_test;
use tikv_util::{config::ReadableSize, info};

use crate::random_value;

#[test]
fn test_get_put() {
    let (cluster, keyspace_id, table_id) = prepare_cluster();
}

fn prepare_cluster() -> (
    ServerClusterExt,
    u32, // keyspace_id
    i64, // table_id
) {
    init_log_for_test();
    let node_ids = alloc_node_id_vec(3);
    let cluster = ServerClusterBuilder::new(node_ids, |_, conf| {
        conf.enable_inner_key_offset = true;
        conf.rocksdb.writecf.write_buffer_size = ReadableSize(1024);
        conf.rocksdb.writecf.block_size = ReadableSize(256);
        conf.rocksdb.writecf.target_file_size_base = ReadableSize(2048);
        conf.kvengine.ia = IaConfig {
            mem_cap: (64 * 1024).into(),
            disk_cap: (1024 * 1024).into(),
            segment_size: 1024,
            ..Default::default()
        }
    })
    .build_ext();

    let keyspace_id = block_on(cluster.create_keyspace(
        &CreateKeyspaceOptions {
            table_count: 1,
            storage_class_fn: Box::new(|_| StorageClass::Ia),
            ..Default::default()
        },
        Duration::from_secs(10),
    ));

    let ks_meta = cluster
        .keyspace_manager()
        .get_keyspace_meta(keyspace_id)
        .unwrap();
    let table_id = ks_meta.get_all_available_tables()[0];
    drop(ks_meta);
    let table_key = make_row_key(keyspace_id, table_id, &[]);
    cluster.wait_region_replicated(&table_key, 3);

    // Put base data to generate IA tables.
    let mut client = cluster.new_client();
    client.put_kv(0..400, i_to_key(keyspace_id, table_id), i_to_value(64));
    cluster.request_major_compaction(
        MajorCompactionTarget::Table {
            keyspace_id,
            table_id,
        },
        true,
        Duration::from_secs(10),
    );
    must_wait(
        || {
            let Some(snap) = cluster.get_active_snap(&table_key) else {
                return false;
            };
            !snap.is_sync()
        },
        10,
        || {
            let snap = cluster
                .get_active_snap(&table_key)
                .map(|snap| snap.display());
            format!("wait for async timeout: {:?}", snap)
        },
    );

    // Make mem-tables & L0 data.
    client.put_kv(300..500, i_to_key(keyspace_id, table_id), i_to_value(32));

    client.verify_data_with_ref_store();
    info!(
        "shard: {:?}",
        cluster.get_active_snap(&table_key).unwrap().display()
    );
    (cluster, keyspace_id, table_id)
}

fn i_to_key(keyspace_id: u32, table_id: i64) -> impl Fn(usize) -> Vec<u8> {
    move |i| make_row_key(keyspace_id, table_id, format!("k{i}").as_bytes())
}

fn i_to_value(value_len: usize) -> impl Fn(usize) -> Vec<u8> {
    move |_| random_value(value_len)
}
