// Copyright 2024 TiKV Project Authors. Licensed under Apache-2.0.

use std::sync::Arc;

use kvengine::dfs::{DFSConfig, S3Fs};
use merged_engine::{MergedEngine, MergedEngineConfig, MergedEngineContext};
use native_br::{backup, backup::BackupType};
use test_cloud_server::{oss::ObjectStorageService, ServerCluster};
use tikv::config::TikvConfig;
use tikv_util::config::{ReadableDuration, ReadableSize};

use crate::alloc_node_id_vec;

#[test]
fn test_merged_engine() {
    test_util::init_log_for_test();
    let base_dir = tempfile::Builder::new()
        .prefix("test_merged_engine")
        .tempdir()
        .unwrap();

    let oss_dir = base_dir.path().join("oss");
    let mut oss = ObjectStorageService::new(oss_dir);
    oss.start_server();
    let dfs_conf = DFSConfig {
        prefix: "merged_engine".to_string(),
        s3_endpoint: format!("http://127.0.0.1:{}", oss.port()),
        s3_key_id: "admin".to_string(),
        s3_secret_key: "admin".to_string(),
        s3_bucket: "merged_engine".to_string(),
        s3_region: "local".to_string(),
        zstd_compression_level: "3".to_string(),
        ..Default::default()
    };
    let node_ids = alloc_node_id_vec(3);
    let cluster = ServerCluster::new(node_ids.clone(), |_, conf: &mut TikvConfig| {
        conf.dfs = dfs_conf.clone();
        conf.rfengine.lightweight_backup = true;
        conf.enable_inner_key_offset = true;
    });
    cluster.wait_region_replicated(&[], 3);
    let pd_client = cluster.get_pd_client();
    let mut client = cluster.new_client();
    for i in 0..10 {
        client.put_kv(i * 100..i * 100 + 50, crate::i_to_key, crate::i_to_val);
    }
    let backup_config = backup::BackupConfig {
        dfs: dfs_conf.clone(),
        tolerate_err: 1,
        skip_keyspace_meta: true,
        ..Default::default()
    };
    let (_backup_key, backup_meta) = backup::backup_cluster(
        backup_config.clone(),
        BackupType::Lightweight,
        "merged_engine".to_string(),
        pd_client.as_ref(),
        None,
    )
    .unwrap();
    let s3fs = Arc::new(S3Fs::new_from_config(dfs_conf));
    let ctx = MergedEngineContext {
        pd: pd_client.clone(),
        fs: s3fs,
        local_dir: base_dir.path().join("merged_engine"),
        master_key: cluster.get_kvengine(node_ids[0]).get_master_key(),
        config: MergedEngineConfig {
            block_cache_size: ReadableSize::mb(1),
            timeout_fetch_wal: ReadableDuration::secs(10),
            merged_store_id: 1024,
        },
        security_config: Arc::new(cluster.get_node_config(node_ids[0]).security.clone()),
    };
    let merged_engine = MergedEngine::new(ctx.clone(), backup_meta);
    let merged_kv = merged_engine.get_kv();

}
