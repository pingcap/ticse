// Copyright 2024 TiKV Project Authors. Licensed under Apache-2.0.

use std::{sync::Arc, time::Duration};

use cloud_worker::CloudWorker;
use kvengine::table::OP_PUT;
use security::{RestfulClient, SecurityConfig, SecurityManager};
use test_cloud_server::{oss::prepare_dfs, try_wait, txn_file::TxnFileHelper, ServerCluster};
use test_pd_client::PdWrapper;
use tikv_client::IntoOwnedRange;
use tikv_util::config::ReadableDuration;
use tokio::runtime::Runtime;

use crate::{alloc_node_id_vec, i_to_key, i_to_val};

const NODES_COUNT: usize = 3;
const DATA_COUNT: usize = 100;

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
        node_ids.clone(),
        |_, conf| {
            conf.dfs = dfs_config.clone();
            conf.enable_inner_key_offset = enable_inner_key_off;
        },
        pd_wrapper,
    );

    let tikv_api_addr = "127.0.0.1:19000".to_string();
    let tikv_api_conf = cloud_worker::Config {
        addr: tikv_api_addr.clone(),
        pd: pd_client::Config::new(cluster.pd_endpoints().to_vec()),
        dfs: dfs_config,
        register: false,
        ..Default::default()
    };
    let mut tikv_api = CloudWorker::new(tikv_api_conf, None, 4, cluster.get_pure_pd_client());
    tikv_api.start();

    let rt = Runtime::new().unwrap();

    let security_mgr = Arc::new(SecurityManager::new(&SecurityConfig::default()).unwrap());
    rt.block_on(async {
        let mut txn_client = cluster.new_txn_client().await;
        let txn_file_cli = TxnFileHelper::new(vec![tikv_api_addr], security_mgr).unwrap();

        let mut entries = Vec::with_capacity(DATA_COUNT);
        for i in 0..DATA_COUNT {
            let entry = TxnChunkEntry {
                key: i_to_key(i),
                op: OP_PUT,
                val: i_to_val(i),
            };
        }
        let chunk_id = txn_file_cli.create_txn_chunk(entries).await.unwrap();
    });

    cluster.stop();
    tikv_api.shutdown();
    oss.shutdown();
}
