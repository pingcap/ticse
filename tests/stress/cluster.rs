// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    fs,
    path::Path,
    sync::{Arc, Mutex},
    time::Duration,
};

use anyhow::{Context, Result};
use api_version::{api_v2::DEFAULT_KEYSPACE_ID, ApiV2};
use cloud_server::status_server::SstMeta;
use futures::executor::block_on;
use kvengine::{config::PerKeyspaceConfig, dfs::DFSConfig};
use pd_client::{Config as PdConfig, PdClient};
use rfengine::RfEngine;
use serde::Serialize;
use security::SecurityConfig;
use test_cloud_server::{
    alloc_node_id_vec,
    client::{ClusterClient, ClusterTxnClient},
    keyspace::CreateKeyspaceOptions,
    oss::ObjectStorageService,
    ServerCluster, ServerClusterBuilder, TikvWorkerOptions,
};
use test_pd_client::PdWrapper;
use tikv::config::TikvConfig;
use tikv_util::{codec::bytes::encode_bytes, config::ReadableDuration, config::ReadableSize};

use crate::{config::StressConfig, ingest_helper};

/// Default timeout for async operations.
const DEFAULT_TIMEOUT: Duration = Duration::from_secs(30);

const NODE_ID: u16 = 1;
// Use fewer workers to reduce memory pressure for stress test.
const TIKV_WORKER_CNT: usize = 2;
// Stable bucket/prefix so DFS data survives restarts.
const DFS_PREFIX: &str = "t";

#[derive(Serialize)]
#[serde(rename_all = "kebab-case")]
struct DfsGcConfigToml {
    data_dir: String,
    pd: PdConfig,
    security: SecurityConfig,
    dfs: kvengine::dfs::DFSConfig,
}

/// Wrapper around ServerCluster for stress testing.
///
/// Provides simplified API for crash/restart operations.
pub struct StressCluster {
    inner: Arc<Mutex<Option<ServerCluster>>>,
    oss: Arc<Mutex<Option<ObjectStorageService>>>,
    config: StressConfig,
}

impl Clone for StressCluster {
    fn clone(&self) -> Self {
        Self {
            inner: self.inner.clone(),
            oss: self.oss.clone(),
            config: self.config.clone(),
        }
    }
}

// Safety: All access to ServerCluster is serialized behind the inner Mutex.
// This lets worker threads share a single test cluster handle without
// introducing concurrent access to non-thread-safe components.
unsafe impl Send for StressCluster {}
unsafe impl Sync for StressCluster {}

impl StressCluster {
    fn ensure_default_keyspace(cluster: &ServerCluster) {
        let keyspace_manager = cluster.keyspace_manager();
        if keyspace_manager
            .get_keyspace_meta(DEFAULT_KEYSPACE_ID)
            .is_none()
        {
            keyspace_manager.create_keyspaces(
                &[DEFAULT_KEYSPACE_ID],
                vec!["default".to_string()],
                &CreateKeyspaceOptions::default(),
                None,
            );
            info!(
                "Default keyspace created for stress test";
                "keyspace_id" => DEFAULT_KEYSPACE_ID
            );
        }
    }

    /// Start a local object store with a stable on-disk backing directory.
    fn start_object_store(&self) -> Result<(ObjectStorageService, DFSConfig)> {
        let oss_dir = self.config.data_dir.join("oss");
        fs::create_dir_all(&oss_dir).context("failed to create oss directory")?;

        let mut oss = ObjectStorageService::new(oss_dir);
        oss.start_server();

        let dfs_config = DFSConfig {
            prefix: DFS_PREFIX.to_string(),
            s3_endpoint: format!("http://127.0.0.1:{}", oss.port()),
            s3_key_id: "admin".to_string(),
            s3_secret_key: "admin".to_string(),
            s3_bucket: DFS_PREFIX.to_string(),
            s3_region: "local".to_string(),
            zstd_compression_level: "3".to_string(),
            ..Default::default()
        };

        Ok((oss, dfs_config))
    }

    /// Create a new cluster, cleaning any existing data.
    /// Use this only for initial setup in control process.
    pub fn new_clean(config: &StressConfig) -> Result<Self> {
        if config.data_dir.exists() {
            std::fs::remove_dir_all(&config.data_dir).context("failed to clean data directory")?;
        }
        std::fs::create_dir_all(&config.data_dir).context("failed to create data directory")?;

        Ok(Self {
            inner: Arc::new(Mutex::new(None)),
            oss: Arc::new(Mutex::new(None)),
            config: config.clone(),
        })
    }

    /// Create cluster without cleaning data.
    /// Use this for worker subprocess and verification.
    pub fn new(config: &StressConfig) -> Result<Self> {
        std::fs::create_dir_all(&config.data_dir).context("failed to create data directory")?;

        Ok(Self {
            inner: Arc::new(Mutex::new(None)),
            oss: Arc::new(Mutex::new(None)),
            config: config.clone(),
        })
    }

    pub fn start(&mut self) -> Result<()> {
        let security_conf = SecurityConfig::default();
        // Use fixed cluster_id=1 to ensure consistency across restarts
        let pd_wrapper = PdWrapper::new_test(1, &security_conf, Some(1));

        let (oss, dfs_config) = self.start_object_store()?;
        let data_dir = self.config.data_dir.clone();
        let tikv_log = data_dir.join("tikv.log");
        let enable_blob = self.config.enable_blob;
        let local_file_gc_interval = self.config.local_file_gc_interval;
        let local_file_gc_timeout = self.config.local_file_gc_timeout;
        let mut cluster = ServerClusterBuilder::new(vec![NODE_ID], move |_node_id, conf: &mut TikvConfig| {
                let data_dir_str = data_dir.to_string_lossy().to_string();
                // Configure for stress testing - use consistent paths across restarts
                conf.storage.data_dir = data_dir_str.clone();
                conf.rfengine.wal_sync_dir = format!("{}/wal", data_dir_str);
                conf.rfengine.wal_secondary_dir = format!("{}/wal2", data_dir_str);
                // Use larger values for higher throughput
                conf.rocksdb.writecf.write_buffer_size = ReadableSize::mb(128);
                conf.rocksdb.writecf.target_file_size_base = ReadableSize::mb(64);
                conf.kvengine.per_keyspace_configs = vec![PerKeyspaceConfig {
                    keyspace: DEFAULT_KEYSPACE_ID,
                    split_size_factor: 1.0,
                    enable_blob,
                }];
                conf.raft_store.local_file_gc_tick_interval =
                    ReadableDuration::secs(local_file_gc_interval.as_secs());
                conf.raft_store.local_file_gc_timeout =
                    ReadableDuration::secs(local_file_gc_timeout.as_secs());
                conf.dfs = dfs_config.clone();
                // Disable region buckets to avoid PD report_buckets in test PD mock.
                conf.coprocessor.enable_region_bucket = false;
                // Configure TiKV to write logs to tikv.log for Log Validation
                conf.log.file.filename = tikv_log.to_string_lossy().to_string();
            })
            .pd(pd_wrapper)
            .build();

        if TIKV_WORKER_CNT > 0 {
            cluster.start_tikv_workers(
                alloc_node_id_vec(TIKV_WORKER_CNT),
                TikvWorkerOptions::default(),
            );
        }

        // Wait for cluster to be ready
        cluster.wait_pd_region_count(1);

        // Additional wait for region leader to be fully ready
        std::thread::sleep(std::time::Duration::from_millis(500));

        // Verify cluster is operational by doing a simple get_ts
        let client = cluster.new_client();
        let _ts = client.get_ts();
        info!("Cluster ready"; "ts_obtained" => true);
        Self::ensure_default_keyspace(&cluster);

        *self.oss.lock().unwrap() = Some(oss);
        *self.inner.lock().unwrap() = Some(cluster);
        Ok(())
    }

    /// Graceful stop.
    pub fn stop(&mut self) {
        let mut guard = self.inner.lock().unwrap();
        if let Some(mut cluster) = guard.take() {
            cluster.stop();
        }
        let mut oss_guard = self.oss.lock().unwrap();
        if let Some(mut oss) = oss_guard.take() {
            oss.shutdown();
        }
    }

    /// Start cluster for restart with existing data.
    ///
    /// Marks PD as bootstrapped so TiKV skips bootstrap and recovers regions
    /// from local storage, reporting them via heartbeat.
    pub fn start_for_restart(&mut self) -> Result<()> {
        let security_conf = SecurityConfig::default();
        // Use fixed cluster_id=1 to ensure consistency across restarts
        let pd_wrapper = PdWrapper::new_test(1, &security_conf, Some(1));

        // Mark PD as bootstrapped - TiKV will skip bootstrap and recover regions
        if let Some(test_client) = pd_wrapper.test_client() {
            test_client.set_bootstrap(true);
        }

        let (oss, dfs_config) = self.start_object_store()?;
        let data_dir = self.config.data_dir.clone();
        let tikv_log = data_dir.join("tikv.log");
        let enable_blob = self.config.enable_blob;
        let local_file_gc_interval = self.config.local_file_gc_interval;
        let local_file_gc_timeout = self.config.local_file_gc_timeout;
        let mut cluster = ServerClusterBuilder::new(vec![NODE_ID], move |_node_id, conf: &mut TikvConfig| {
                let data_dir_str = data_dir.to_string_lossy().to_string();
                conf.storage.data_dir = data_dir_str.clone();
                conf.rfengine.wal_sync_dir = format!("{}/wal", data_dir_str);
                conf.rfengine.wal_secondary_dir = format!("{}/wal2", data_dir_str);
                conf.rocksdb.writecf.write_buffer_size = ReadableSize::kb(64);
                conf.rocksdb.writecf.target_file_size_base = ReadableSize::kb(64);
                conf.kvengine.per_keyspace_configs = vec![PerKeyspaceConfig {
                    keyspace: DEFAULT_KEYSPACE_ID,
                    split_size_factor: 1.0,
                    enable_blob,
                }];
                conf.raft_store.local_file_gc_tick_interval =
                    ReadableDuration::secs(local_file_gc_interval.as_secs());
                conf.raft_store.local_file_gc_timeout =
                    ReadableDuration::secs(local_file_gc_timeout.as_secs());
                conf.dfs = dfs_config.clone();
                // Disable region buckets to avoid PD report_buckets in test PD mock.
                conf.coprocessor.enable_region_bucket = false;
                // Configure TiKV to write logs to tikv.log for Log Validation
                conf.log.file.filename = tikv_log.to_string_lossy().to_string();
            })
            .pd(pd_wrapper)
            .build();

        if TIKV_WORKER_CNT > 0 {
            cluster.start_tikv_workers(
                alloc_node_id_vec(TIKV_WORKER_CNT),
                TikvWorkerOptions::default(),
            );
        }

        // Wait for TiKV to recover regions and report via heartbeat
        // Longer wait for restart scenarios with heavy DeleteRange operations
        std::thread::sleep(std::time::Duration::from_secs(2));

        cluster.wait_pd_region_min_count(1);

        // Additional wait for region leader to be fully ready
        std::thread::sleep(std::time::Duration::from_millis(1000));

        info!("Cluster restarted"; "regions_recovered" => true);
        Self::ensure_default_keyspace(&cluster);

        *self.oss.lock().unwrap() = Some(oss);
        *self.inner.lock().unwrap() = Some(cluster);
        Ok(())
    }

    /// Get a new client for operations.
    pub fn new_client(&self) -> Result<ClusterClient> {
        let guard = self.inner.lock().unwrap();
        let cluster_ext = guard.as_ref().context("cluster not started")?;
        Ok(cluster_ext.new_client())
    }

    /// Get a new transaction client for advanced operations.
    ///
    /// ClusterTxnClient provides async methods like kv_unsafe_destroy_range
    /// and kv_scan that are not available on ClusterClient.
    pub async fn new_txn_client(&self) -> Result<ClusterTxnClient> {
        let guard = self.inner.lock().unwrap();
        let cluster_ext = guard.as_ref().context("cluster not started")?;
        // ServerCluster::new_txn_client() is async
        Ok(cluster_ext.new_txn_client().await)
    }

    /// Get the path to the TiKV log file.
    ///
    /// This file contains TiKV runtime logs from the worker process.
    /// Used by Log Validation to check for unexpected errors.
    pub fn tikv_log_path(&self) -> std::path::PathBuf {
        self.config.data_dir.join("tikv.log")
    }

    /// Get the kvengine for state validation.
    ///
    /// Used by state_validator to inspect LSM structure.
    pub fn get_kvengine(&self) -> Result<kvengine::Engine> {
        let guard = self.inner.lock().unwrap();
        let cluster_ext = guard.as_ref().context("cluster not started")?;
        Ok(cluster_ext.get_kvengine(NODE_ID))
    }

    /// Get the rfengine for state validation.
    pub fn get_rfengine(&self) -> Result<RfEngine> {
        let guard = self.inner.lock().unwrap();
        let cluster_ext = guard.as_ref().context("cluster not started")?;
        Ok(cluster_ext.get_rfengine(NODE_ID))
    }

    /// Write dfsgc config for cse-ctl.
    pub fn write_dfsgc_config(&self, path: &Path) -> Result<()> {
        let guard = self.inner.lock().unwrap();
        let cluster_ext = guard.as_ref().context("cluster not started")?;
        let tikv_config = cluster_ext.get_node_config(NODE_ID).clone();
        let mut pd_config = PdConfig::default();
        pd_config.endpoints = cluster_ext.pd_endpoints().to_vec();

        let config = DfsGcConfigToml {
            data_dir: self.config.data_dir.to_string_lossy().to_string(),
            pd: pd_config,
            security: tikv_config.security.clone(),
            dfs: tikv_config.dfs.clone(),
        };
        let content = toml::to_string_pretty(&config)?;
        fs::write(path, content)?;
        Ok(())
    }

    /// Put a key-value pair using transactions.
    pub fn put(&self, key: &[u8], value: &[u8]) -> Result<()> {
        use test_cloud_server::client::MutateOptions;
        let mut client = self.new_client()?;
        let key = key.to_vec();
        let value = value.to_vec();
        client
            .try_put_kv(
                0..1,
                |_| key.clone(),
                |_| value.clone(),
                MutateOptions::default(),
            )
            .context("put_kv failed")?;
        Ok(())
    }

    /// Get a value by key.
    pub fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>> {
        let mut client = self.new_client()?;
        let ts = client.get_ts();
        let result = client.kv_get(key, ts.into_inner());
        match result {
            Ok(value) => Ok(value),
            Err(e) => {
                // Key not found is not an error
                if e.to_string().contains("not found") {
                    Ok(None)
                } else {
                    Err(anyhow::anyhow!("get failed: {}", e))
                }
            }
        }
    }

    /// Delete a key.
    #[allow(dead_code)]
    pub fn delete(&self, key: &[u8]) -> Result<()> {
        let mut client = self.new_client()?;
        let key = key.to_vec();
        client.del_kv(0..1, |_| key.clone());
        Ok(())
    }

    /// Scan a range of keys (forward or reverse).
    pub fn scan(
        &self,
        start_key: &[u8],
        end_key: &[u8],
        limit: usize,
        reverse: bool,
    ) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
        let runtime =
            tokio::runtime::Runtime::new().map_err(|e| anyhow::anyhow!("runtime error: {}", e))?;

        runtime.block_on(async {
            let txn_client = self.new_txn_client().await?;
            let kvs = if reverse {
                txn_client
                    .kv_scan_reverse(Some((start_key, end_key)), limit, DEFAULT_TIMEOUT)
                    .await
                    .map_err(|e| anyhow::anyhow!("scan_reverse failed: {:?}", e))?
                    .collect::<Vec<_>>()
            } else {
                txn_client
                    .kv_scan(Some((start_key, end_key)), limit, DEFAULT_TIMEOUT)
                    .await
                    .map_err(|e| anyhow::anyhow!("scan failed: {:?}", e))?
                    .collect::<Vec<_>>()
            };

            // Normalize keys by adding keyspace prefix if missing
            let mut normalized = Vec::with_capacity(kvs.len());
            for kv in kvs {
                let mut key: Vec<u8> = kv.0.into();
                if ApiV2::get_keyspace_prefix(&key).is_none() {
                    let mut prefixed = ApiV2::get_txn_keyspace_prefix(DEFAULT_KEYSPACE_ID);
                    prefixed.extend_from_slice(&key);
                    key = prefixed;
                }
                normalized.push((key, kv.1));
            }

            Ok(normalized)
        })
    }

    /// Write SST via tikv_worker.
    pub fn write_sst(&self, keys: &[Vec<u8>], values: &[Vec<u8>]) -> Result<SstMeta> {
        let guard = self.inner.lock().unwrap();
        let cluster_ext = guard.as_ref().context("cluster not started")?;
        ingest_helper::write_sst(cluster_ext, keys, values)
    }

    /// Ingest SST into kvengine.
    pub fn ingest_sst(&self, sst_meta: &SstMeta, target_key: &[u8]) -> Result<()> {
        let guard = self.inner.lock().unwrap();
        let cluster_ext = guard.as_ref().context("cluster not started")?;
        ingest_helper::ingest_sst(cluster_ext, sst_meta, target_key)
    }

    /// Flush memtable for a specific region.
    pub fn flush(&self, region_id: u64) -> Result<()> {
        let guard = self.inner.lock().unwrap();
        let cluster_ext = guard.as_ref().context("cluster not started")?;
        cluster_ext
            .flush_memtable(region_id)
            .map_err(|e| anyhow::anyhow!("flush failed: {:?}", e))
    }

    /// Trigger major compaction for region.
    pub fn compact(&self, region_id: u64) -> Result<()> {
        use test_cloud_server::MajorCompactionTarget;

        let guard = self.inner.lock().unwrap();
        let cluster_ext = guard.as_ref().context("cluster not started")?;
        cluster_ext.request_major_compaction(
            MajorCompactionTarget::Region(region_id),
            false,
            DEFAULT_TIMEOUT,
        );
        Ok(())
    }

    /// Get all region IDs from PD.
    pub fn get_region_ids(&self) -> Result<Vec<u64>> {
        let guard = self.inner.lock().unwrap();
        let cluster_ext = guard.as_ref().context("cluster not started")?;
        let pd_client = cluster_ext.get_pd_client();

        // Query all regions from PD
        let mut region_ids = Vec::new();
        let mut start_key = vec![];

        loop {
            let region = pd_client
                .get_region(&start_key)
                .map_err(|e| anyhow::anyhow!("get_region failed: {:?}", e))?;

            region_ids.push(region.get_id());

            // Check if we've reached the end
            let end_key = region.get_end_key();
            if end_key.is_empty() {
                break;
            }

            start_key = end_key.to_vec();
        }

        Ok(region_ids)
    }

    /// Split a region at the given key.
    pub fn split_region(&self, split_key: &[u8]) -> Result<()> {
        let guard = self.inner.lock().unwrap();
        let cluster_ext = guard.as_ref().context("cluster not started")?;

        let mut client = cluster_ext.new_client();

        // Use try_split with timeout
        client
            .try_split(split_key, 30)
            .map_err(|e| anyhow::anyhow!("split failed: {:?}", e))?;

        info!("Split completed"; "split_key" => ?String::from_utf8_lossy(split_key));
        Ok(())
    }

    /// Batch split regions using multiple split keys.
    pub fn batch_split_regions(&self, split_keys: &[Vec<u8>]) -> Result<()> {
        if split_keys.is_empty() {
            return Ok(());
        }

        let guard = self.inner.lock().unwrap();
        let cluster_ext = guard.as_ref().context("cluster not started")?;
        let pd_client = cluster_ext.get_pd_client();

        // Encode, sort and deduplicate split keys
        let mut keys: Vec<Vec<u8>> = split_keys.iter().map(|k| encode_bytes(k)).collect();
        keys.sort();
        keys.dedup();

        let runtime =
            tokio::runtime::Runtime::new().map_err(|e| anyhow::anyhow!("runtime error: {}", e))?;

        runtime
            .block_on(pd_client.split_regions_with_retry(keys, Duration::from_secs(60)))
            .map(|_| ()) // Discard the returned region IDs
            .map_err(|e| anyhow::anyhow!("batch split failed: {:?}", e))
    }

    /// Merge two regions identified by their keys.
    ///
    /// The regions containing source_key and target_key will be merged
    /// if they are adjacent (left.end_key == right.start_key).
    pub fn merge_regions(&self, source_key: &[u8], target_key: &[u8]) -> Result<()> {
        let guard = self.inner.lock().unwrap();
        let cluster_ext = guard.as_ref().context("cluster not started")?;

        let mut client = cluster_ext.new_client();

        // Use try_merge_and_wait with timeout
        let merged = client.try_merge_and_wait(source_key, target_key, 30);

        if merged {
            info!("Merge completed";
                  "source_key" => ?String::from_utf8_lossy(source_key),
                  "target_key" => ?String::from_utf8_lossy(target_key));
            Ok(())
        } else {
            // Merge not performed (regions not adjacent or other reason)
            debug!("Merge not performed (regions not adjacent or merge condition not met)");
            Ok(())
        }
    }

    /// Trigger garbage collection for all regions.
    ///
    /// This includes MVCC GC (removing old versions) and DFS GC (removing
    /// unreferenced files).
    ///
    /// Note: Current implementation is simplified for stress testing.
    /// In production, GC is triggered automatically by TiKV's GC worker.
    pub fn trigger_gc(&self) -> Result<()> {
        let guard = self.inner.lock().unwrap();
        let cluster_ext = guard.as_ref().context("cluster not started")?;
        let pd_client = cluster_ext.get_pd_client();
        let keyspace_id = DEFAULT_KEYSPACE_ID;

        info!("GC trigger requested"; "keyspace_id" => keyspace_id);
        let (txn_safe_point, gc_safe_point) = block_on(async {
            let target = pd_client.get_tso().await?;
            let (_, new_txn) = pd_client.advance_txn_safe_point(keyspace_id, target).await?;
            let (_, new_gc) = pd_client.advance_gc_safe_point(keyspace_id, new_txn).await?;
            cluster_ext
                .update_gc_states_immediately()
                .await
                .map_err(|e| anyhow::anyhow!("update_gc_states_immediately failed: {:?}", e))?;
            Ok::<_, anyhow::Error>((new_txn, new_gc))
        })?;

        info!(
            "GC triggered";
            "keyspace_id" => keyspace_id,
            "txn_safe_point" => ?txn_safe_point,
            "gc_safe_point" => ?gc_safe_point
        );
        Ok(())
    }
}
