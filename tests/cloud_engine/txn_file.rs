// Copyright 2024 TiKV Project Authors. Licensed under Apache-2.0.

use security::SecurityConfig;
use test_cloud_server::{oss::prepare_dfs, ServerCluster};
use test_pd_client::PdWrapper;

use crate::alloc_node_id_vec;

const NODES_COUNT: usize = 3;
// const DATA_COUNT: usize = 100;

#[test]
fn test_txn_file() {
    test_util::init_log_for_test();

    impl_test_txn_file(true);
}

fn impl_test_txn_file(enable_inner_key_off: bool) {
    test_util::init_log_for_test();

    let (_temp_dir, mut oss, dfs_config) = prepare_dfs("test");

    let node_ids = alloc_node_id_vec(NODES_COUNT);
    let pd_wrapper = PdWrapper::new_test(1, &SecurityConfig::default());
    let mut cluster = ServerCluster::new_opt(
        node_ids,
        |_, conf| {
            conf.dfs = dfs_config.clone();
            conf.enable_inner_key_offset = enable_inner_key_off;
        },
        pd_wrapper,
    );
    cluster.start_tikv_workers(1, 2, false);

    // let rt = Runtime::new().unwrap();

    cluster.stop();
    oss.shutdown();
}
