// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use builtin_dfs::BuiltinDfs;
use bytes::Bytes;
use kvengine::dfs::{Dfs, FileType, Options};
use pd_client::PdClient;
use test_cloud_server::{ServerClusterBuilder, alloc_node_id};
use tikv::config::TikvConfig;
use tokio::runtime::Runtime;

#[test]
fn test_single_store_create_propagates_write_failure() {
    let node_id = alloc_node_id();
    let mut cluster = ServerClusterBuilder::new(vec![node_id], |_, cfg: &mut TikvConfig| {
        cfg.dfs.s3_endpoint = "local".to_string();
    })
    .pd_server_cnt(1)
    .build();
    cluster.wait_region_replicated(&[], 1);

    let pd_client = cluster.get_pd_client();
    let region = pd_client.get_region(b"").unwrap();
    let opts = Options::default()
        .with_shard(region.id, region.get_region_epoch().version)
        .with_type(FileType::Sst);
    let dfs = BuiltinDfs::new(pd_client);
    let runtime = Runtime::new().unwrap();
    let file_id = 0xdead_beef;
    let data = Bytes::from_static(b"builtin DFS create failure");

    fail::cfg("builtin_dfs_file_create_error", "1*return").unwrap();
    let result = runtime.block_on(dfs.create(file_id, data.clone(), opts));
    fail::remove("builtin_dfs_file_create_error");

    result.expect_err("a failed write to the only store must not be reported as successful");
    cluster
        .get_kvengine(node_id)
        .read_local_file(file_id, FileType::Sst, 0, None, true)
        .expect_err("the injected write failure must not leave a local file");

    runtime
        .block_on(dfs.create(file_id, data.clone(), opts))
        .unwrap();
    let persisted = cluster
        .get_kvengine(node_id)
        .read_local_file(file_id, FileType::Sst, 0, None, false)
        .unwrap();
    assert_eq!(persisted, data);

    cluster.stop();
}
