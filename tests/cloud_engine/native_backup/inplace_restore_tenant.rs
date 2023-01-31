// Copyright 2023 TiKV Project Authors. Licensed under Apache-2.0.

use std::iter::FromIterator;

use cse_ctl::{backup, restore, restore_tenant};
use kvengine::{dfs::DFSConfig, WRITE_CF};
use rand::Rng;
use test_cloud_server::{try_wait, ServerCluster};
use tikv::config::TiKvConfig;
use tikv_util::{config::ReadableSize, info, warn};

use crate::alloc_node_id;

const NODES_SIZE: u16 = 3;

// TODO: make the test independent to S3/Minio.
// TODO: test on more conditions (e.g. split and merge).

#[test]
fn test_inplace_restore_tenant() {
    test_util::init_log_for_test();

    let cases = vec![
        // data size, split regions, shuffle regions
        // (1, false),
        // (1000, false),
        (1000, true),
    ];

    for _i in 0..1000 {
        for (case_idx, (data_size, shuffle_regions)) in cases.iter().enumerate() {
            test_inplace_restore_tenant_impl(case_idx, *data_size, *shuffle_regions);
        }
    }
}

fn test_inplace_restore_tenant_impl(case_idx: usize, data_size: usize, shuffle_regions: bool) {
    info!("case: {}", case_idx);

    let mut dfs_config = DFSConfig::default();
    dfs_config.override_from_env();
    if dfs_config.s3_endpoint.is_empty() {
        warn!("Environment variable DFS_S3_ENDPOINT is not set. Test case ignored.");
        return;
    }

    let backup_name = format!("backup_{}", rand::thread_rng().gen::<u16>());

    // let nodes = Vec::from_iter((0..NODES_SIZE).into_iter().map(|_| alloc_node_id()));
    let nodes: Vec<u16> = (100..100 + NODES_SIZE).collect();
    let mut cluster = ServerCluster::new(nodes, |_, conf: &mut TiKvConfig| {
        conf.dfs = dfs_config.clone();
        // Set small mem-table size to make data reach L1 and generate over bound shards.
        conf.rocksdb.writecf.write_buffer_size = ReadableSize::kb(1);
        // conf.rocksdb.writecf.block_size = ReadableSize::kb(1);
        // conf.rocksdb.writecf.target_file_size_base = ReadableSize::kb(2);
        conf.coprocessor.region_split_size = ReadableSize::kb(64); // kv_opts.base_size = 4kb
    });
    cluster.wait_region_replicated(&[], 3);
    let mut client = cluster.new_client();

    // Split to 3 keyspaces.
    client.split(&get_keyspace_prefix(0));
    client.split(&get_keyspace_prefix(1));
    client.split(&get_keyspace_prefix(2));
    client.split(&get_keyspace_prefix(3));
    cluster.wait_pd_region_count(5);

    // Import data.
    for keyspace_id in 0..=2 {
        client.put_kv(0..data_size, gen_keyspace_key(keyspace_id), i_to_val_a);
    }

    let keyspace_prefix = get_keyspace_prefix(1);
    let keyspace_prefix_str = format!("{:?}", keyspace_prefix);
    let check_cfs = || {
        let cluster_stats = cluster.get_data_stats();
        // info!("before stats: {:?}", stats);

        let mut has_data_in_cfs = false;
        cluster_stats.iter_shard_stats(|_, shard| -> bool {
            let kv_size = shard.cfs[WRITE_CF]
                .levels
                .iter()
                .filter(|l| l.level >= 1)
                .map(|l| l.kv_size)
                .sum::<u64>();
            info!(
                "{}, {:?}, {}, {:?}",
                shard.active, shard.start, kv_size, keyspace_prefix_str
            );
            if shard.active
            /*&& shard.start.starts_with(&keyspace_prefix_str)*/
            {
                has_data_in_cfs = kv_size > 0;
            }
            has_data_in_cfs
        });

        if !has_data_in_cfs {
            let idx: u8 = rand::thread_rng().gen();
            client.put_kv(
                idx as usize..idx as usize + 100,
                gen_keyspace_key(1),
                i_to_val_a,
            );
        }

        has_data_in_cfs
    };

    if shuffle_regions {
        let ok = try_wait(check_cfs, 10);
        assert!(ok, "cluster_stats: {:?}", cluster.get_data_stats());

        // Shuffle after import to make over bound shards.
        // let i_to_key = gen_keyspace_key(1);
        // client.split(&i_to_key(data_size * 3 / 10));
        // client.split(&i_to_key(data_size * 5 / 10));
        // client.split(&i_to_key(data_size * 7 / 10));
        // client.split(&i_to_key(data_size * 9 / 10));
        // cluster.wait_pd_region_count(9);
    }

    let stats = cluster.get_data_stats();
    info!("after stats: {:?}", stats);

    let origin_ref_store = client.dump_ref_store();
    // Execute backup.
    let backup_config = backup::BackupConfig {
        dfs: dfs_config.clone(),
        ..Default::default()
    };
    let backup_meta = backup::backup_cluster(
        backup_config,
        false, /* incremental */
        false, /* backup_pd */
        backup_name.clone(),
        cluster.get_pd_client().as_ref(),
        None,
    )
    .expect("backup::backup_cluster");
    info!("backup_cluster result: {:?}", backup_meta);
    client.verify_data_with_ref_store();

    // Put another data to keyspace 1.
    client.put_kv(0..data_size, gen_keyspace_key(1), i_to_val_b);
    client.verify_data_with_ref_store();
    assert!(
        client
            .verify_data_with_given_ref_store(&origin_ref_store)
            .is_err(),
        "case: {}",
        case_idx,
    );

    // Restore tenant.
    let config = restore::RestoreConfig {
        dfs: dfs_config,
        ..Default::default()
    };
    restore_tenant::restore_keyspace(1, &backup_name, None, &config, cluster.get_pd_client())
        .unwrap();

    // Verify restored data.
    // Retry as shard restore is asynchronously applied.
    let ok = try_wait(
        || {
            client
                .verify_data_with_given_ref_store(&origin_ref_store)
                .is_ok()
        },
        10,
    );
    if !ok {
        client
            .verify_data_with_given_ref_store(&origin_ref_store)
            .unwrap();
    }

    // Write more data to verify the sequences.
    for keyspace_id in 0..=2 {
        client.put_kv(0..data_size, gen_keyspace_key(keyspace_id), i_to_val_c);
    }
    client.verify_data_with_ref_store();

    cluster.stop();
}

fn i_to_key(i: usize) -> Vec<u8> {
    format!("key_{:08}", i).into_bytes()
}

fn random_val() -> Vec<u8> {
    let mut bytes = [0u8; 1024];
    rand::thread_rng().fill(&mut bytes);
    bytes.to_vec()
}

fn i_to_val_a(i: usize) -> Vec<u8> {
    let mut val = format!("A_{:08}", i).into_bytes();
    val.append(&mut random_val());
    val
}

fn i_to_val_b(i: usize) -> Vec<u8> {
    let mut val = format!("B_{:010}", i).into_bytes();
    val.append(&mut random_val());
    val
}

fn i_to_val_c(i: usize) -> Vec<u8> {
    let mut val = format!("C_{:012}", i).into_bytes();
    val.append(&mut random_val());
    val
}

fn get_keyspace_prefix(keyspace_id: u32) -> Vec<u8> {
    let mut prefix = keyspace_id.to_be_bytes();
    prefix[0] = b'x';
    prefix.to_vec()
}

fn gen_keyspace_key(keyspace_id: u32) -> impl Fn(usize) -> Vec<u8> {
    move |i: usize| -> Vec<u8> {
        let mut key = get_keyspace_prefix(keyspace_id);
        key.extend(i_to_key(i));
        key
    }
}
