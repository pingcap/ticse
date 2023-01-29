// Copyright 2023 TiKV Project Authors. Licensed under Apache-2.0.

use std::iter::FromIterator;

use cse_ctl::{backup, restore, restore_tenant};
use kvengine::dfs::DFSConfig;
use rand::Rng;
use test_cloud_server::{try_wait, ServerCluster};
use tikv::config::TiKvConfig;
use tikv_util::{info, warn};

use crate::alloc_node_id;

const NODES_SIZE: usize = 3;
const DATA_SIZE: usize = 1;

// TODO: make the test independent to S3/Minio.
// TODO: test on more conditions (e.g. split and merge).

#[test]
fn test_inplace_restore_tenant() {
    test_util::init_log_for_test();

    let mut dfs_config = DFSConfig::default();
    dfs_config.override_from_env();
    if dfs_config.s3_endpoint.is_empty() {
        warn!("Environment variable DFS_S3_ENDPOINT is not set. Test case ignored.");
        return;
    }

    let backup_name = format!("backup_{}", rand::thread_rng().gen::<u16>());

    let nodes = Vec::from_iter((0..NODES_SIZE).into_iter().map(|_| alloc_node_id()));
    let mut cluster = ServerCluster::new(nodes, |_, conf: &mut TiKvConfig| {
        conf.dfs = dfs_config.clone();
    });
    cluster.wait_region_replicated(&[], 3);
    let mut client = cluster.new_client();

    {
        // Split to 3 keyspaces.
        client.split(&get_keyspace_prefix(0));
        client.split(&get_keyspace_prefix(1));
        client.split(&get_keyspace_prefix(2));
        client.split(&get_keyspace_prefix(3));
        cluster.wait_pd_region_count(5);

        // Import data.
        for keyspace_id in 0..=2 {
            client.put_kv(0..DATA_SIZE, gen_keyspace_key(keyspace_id), i_to_val_a);
        }
    }
    let origin_ref_store = client.dump_ref_store();

    {
        // Execute backup.
        let backup_config = backup::BackupConfig {
            dfs: dfs_config.clone(),
            ..Default::default()
        };
        let backup_meta = backup::backup_cluster(
            backup_config,
            false,
            backup_name.clone(),
            cluster.get_pd_client().as_ref(),
            None,
        )
        .expect("backup::backup_cluster");
        info!("backup_cluster result: {:?}", backup_meta);

        client.verify_data_with_ref_store();
    }

    {
        // Put another data to keyspace 1.
        client.put_kv(0..DATA_SIZE, gen_keyspace_key(1), i_to_val_b);
        client.verify_data_with_ref_store();
        assert!(
            client
                .verify_data_with_given_ref_store(&origin_ref_store)
                .is_err()
        );

        let config = restore::RestoreConfig {
            dfs: dfs_config,
            ..Default::default()
        };
        restore_tenant::restore_keyspace(1, &backup_name, None, &config, cluster.get_pd_client())
            .unwrap();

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
    }

    cluster.stop();
}

fn i_to_key(i: usize) -> Vec<u8> {
    format!("key_{:08}", i).into_bytes()
}

fn i_to_val_a(i: usize) -> Vec<u8> {
    format!("A_{:08}", i).into_bytes()
}

fn i_to_val_b(i: usize) -> Vec<u8> {
    format!("B_{:016}", i).into_bytes()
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
