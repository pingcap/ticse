// // Copyright 2025 TiKV Project Authors. Licensed under Apache-2.0.

// use std::{
//     iter::FromIterator,
//     path::{Path, PathBuf},
//     sync::Arc,
//     time::Duration,
// };

// use bytes::Bytes;
// use cloud_server::status_server::SstMeta;
// use kvengine::{
//     dfs::{Dfs, DFSConfig, Options, S3Fs}, // Import S3Fs
//     table::{sstable::Builder, ChecksumType, InnerKey, Value, ZSTD_COMPRESSION},
//     UserMeta,
// };
// use rand::Rng;
// use security::SecurityConfig;
// use serde_json::json;
// use test_cloud_server::{client::ClusterClient, oss::ObjectStorageService, ServerClusterBuilder};
// use test_pd_client::PdWrapper;
// use tikv::config::TikvConfig;
// use tikv_util::{config::ReadableSize, info, time::Instant};

// use crate::alloc_node_id; // Assuming alloc_node_id is available in the crate root or common module

// const CLUSTER_ID: u64 = 10001; // Use a different ID to avoid conflicts
// const NODES_SIZE: usize = 1; // Start with one node for simplicity
// const DATA_SIZE: usize = 100;
// const WAL_TARGET_SIZE: ReadableSize = ReadableSize::mb(1);

// fn i_to_key(i: usize) -> Vec<u8> {
//     format!("skey_{:08}", i).into_bytes()
// }

// fn i_to_val(i: usize) -> Vec<u8> {
//     format!("sval_{:08}", i).into_bytes()
// }

// #[tokio::test]
// async fn test_ingest_s3() {
//     test_util::init_log_for_test();

//     let base_dir = tempfile::Builder::new()
//         .prefix("test_ingest_s3")
//         .tempdir()
//         .unwrap();

//     // 1. Start mock S3 service
//     let oss_dir = base_dir.path().join("oss");
//     let mut oss = ObjectStorageService::new(oss_dir.clone());
//     oss.start_server();

//     let dfs_config = DFSConfig {
//         prefix: "test_ingest_s3".to_string(),
//         s3_endpoint: format!("http://127.0.0.1:{}", oss.port()),
//         s3_key_id: "admin".to_string(),
//         s3_secret_key: "admin".to_string(),
//         s3_bucket: "test_ingest_s3".to_string(),
//         s3_region: "local".to_string(),
//         zstd_compression_level: "3".to_string(),
//         ..Default::default()
//     };

//     // 2. Start TiKV cluster
//     let nodes = Vec::from_iter((0..NODES_SIZE).map(|_| alloc_node_id()));
//     let pd = PdWrapper::new_test(0, &SecurityConfig::default(), Some(CLUSTER_ID));
//     let mut cluster = ServerClusterBuilder::new(nodes.clone(), |_, conf: &mut TikvConfig| {
//         conf.dfs = dfs_config.clone();
//         conf.rfengine.target_file_size = WAL_TARGET_SIZE;
//     })
//     .pd(pd)
//     .build();
//     cluster.wait_region_replicated(&[], NODES_SIZE);
//     let mut tikv_client = cluster.new_client();

//     // Get region info for ingestion
//     let region = tikv_client.pd_client.get_region(&i_to_key(0)).unwrap();
//     let region_id = region.get_id();
//     let epoch = region.get_region_epoch().clone();

//     // 3. Generate data
//     let kvs: Vec<_> = (0..DATA_SIZE).map(|i| (i_to_key(i), i_to_val(i))).collect();

//     // 4. Build SST file
//     let file_id = rand::thread_rng().gen::<u64>();
//     let commit_ts = tikv_client.get_ts().into_inner();
//     let um = UserMeta::new(commit_ts, commit_ts);
//     let mut val_buf = Value::encode_buf(0, &um.to_array(), commit_ts, &[]);
//     let base_val_len = val_buf.len();

//     let mut builder = Builder::new(
//         file_id,
//         64 * 1024, // block_size
//         ZSTD_COMPRESSION,
//         3,  // compression_lvl
//         ChecksumType::Crc32c,
//         None, // encryption_key
//     );

//     for (key, val) in &kvs {
//         val_buf.resize(base_val_len, 0);
//         val_buf.extend_from_slice(val);
//         let inner_key = InnerKey::from_outer_key(key); // Assuming keys don't have prefix
//         builder.add(inner_key, &Value::decode(&val_buf), None);
//     }

//     let mut sst_data_buf = vec![];
//     let build_res = builder.finish(0, &mut sst_data_buf);
//     let sst_bytes: Bytes = sst_data_buf.into();

//     // 5. Upload SST to mock S3
//     let s3_client = Arc::new(S3Fs::new( // Use S3Fs directly
//         dfs_config.prefix.clone(),
//         dfs_config.s3_endpoint.clone(),
//         dfs_config.s3_key_id.clone(),
//         dfs_config.s3_secret_key.clone(),
//         dfs_config.s3_region.clone(),
//         dfs_config.s3_bucket.clone(),
//     ));
//     s3_client
//         .create(file_id, sst_bytes.clone(), Options::default())
//         .await
//         .expect("Failed to upload SST to mock S3");
//     info!("Uploaded SST file {} to mock S3", file_id);

//     // 6. Construct SstMeta
//     let sst_meta = SstMeta {
//         id: file_id,
//         smallest: builder.get_smallest().to_vec(),
//         biggest: builder.get_biggest().to_vec(),
//         meta_offset: build_res.meta_offset,
//         commit_ts,
//     };

//     // 7. Send /ingest_s3 request
//     let node_id = nodes[0];
//     let status_addr = cluster.status_addr(node_id); // Use status_addr method
//     let ingest_url = format!(
//         "http://{}/ingest_s3?region_id={}&epoch_version={}",
//         status_addr,
//         region_id,
//         epoch.get_version()
//         // Add other necessary parameters like epoch.conf_ver if needed
//     );

//     let http_client = reqwest::Client::new();
//     let req_body = json!(sst_meta).to_string();
//     info!("Sending ingest request to {}: {}", ingest_url, req_body);

//     let resp = http_client
//         .post(&ingest_url)
//         .header("Content-Type", "application/json")
//         .body(req_body)
//         .send()
//         .await
//         .expect("Failed to send ingest request");

//     info!("Ingest request response status: {}", resp.status());
//     assert!(
//         resp.status().is_success(),
//         "Ingest request failed: {:?}",
//         resp.text().await
//     );

//     // 8. Verify data in TiKV
//     // Wait a bit for ingestion to potentially complete
//     tokio::time::sleep(Duration::from_secs(2)).await;

//     for (key, expected_val) in &kvs {
//         let val = tikv_client.get(key).expect("Failed to get key");
//         assert_eq!(
//             val_opt.as_deref(), // Compare Option<Vec<u8>> with Option<&[u8]>
//             Some(expected_val.as_slice()),
//             "Value mismatch for key {:?}",
//             String::from_utf8_lossy(key)
//         );
//     }
//     info!("Data verification successful.");

//     // Cleanup
//     cluster.stop();
//     oss.shutdown();
// }
