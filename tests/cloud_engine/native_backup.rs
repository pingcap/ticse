// Copyright 2023 TiKV Project Authors. Licensed under Apache-2.0.

use kvengine::dfs::DFSConfig;
use test_cloud_server::ServerCluster;
use tikv::config::TiKvConfig;
use tikv_util::{info, warn};

use crate::alloc_node_id;

#[test]
fn test_native_full_backup() {
    test_util::init_log_for_test();

    let mut dfs_config = DFSConfig::default();
    dfs_config.override_from_env();
    if dfs_config.s3_endpoint.is_empty() {
        warn!("Environment variable DFS_S3_ENDPOINT is not set. Test case ignored.");
        return;
    }

    let nodes = vec![alloc_node_id(), alloc_node_id(), alloc_node_id()];
    let mut cluster = ServerCluster::new(nodes.clone(), |_, conf: &mut TiKvConfig| {
        conf.dfs = dfs_config.clone();
    });
    let mut client = cluster.new_client();

    // preload some key-value pairs.
    let max_key_idx = 2000;
    client.put_kv(0..max_key_idx, i_to_key, i_to_val);

    // execute backup
    let backup_config = cse_ctl::BackupConfig {
        dfs: dfs_config.clone(),
        ..Default::default()
    };
    let res = cse_ctl::backup_cluster(
        backup_config,
        false,
        "backup1".to_string(),
        cluster.get_pd_client().as_ref(),
        None,
    );
    info!("res: {:?}", res);

    client.verify_data_with_ref_store();
    cluster.stop();
}

fn i_to_key(i: usize) -> Vec<u8> {
    format!("key_{:08}", i).into_bytes()
}

fn i_to_val(i: usize) -> Vec<u8> {
    format!("val_{:08}", i).into_bytes().repeat(100)
}
