// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    fs,
    sync::{Arc, Mutex},
    time::Duration,
};

use anyhow::{Context, Result};
use api_version::{api_v2::DEFAULT_KEYSPACE_ID, ApiV2};
use kvengine::{config::PerKeyspaceConfig, dfs::DFSConfig};
use security::SecurityConfig;
use test_cloud_server::{
    alloc_node_id_vec,
    client::{ApiV2NoPrefixCodec, ClusterClient, ClusterTxnClient},
    keyspace::CreateKeyspaceOptions,
    oss::ObjectStorageService,
    txn::lock_resolver::LockResolver,
    ServerCluster, ServerClusterBuilder, TikvWorkerOptions,
};
use test_pd_client::PdWrapper;
use tikv::config::TikvConfig;
use tikv_util::config::{ReadableDuration, ReadableSize};

use crate::config::StressConfig;

/// Default timeout for async operations.
const DEFAULT_TIMEOUT: Duration = Duration::from_secs(30);

const NODE_ID: u16 = 1;
// Use fewer workers to reduce memory pressure for stress test.
const TIKV_WORKER_CNT: usize = 2;
// Stable bucket/prefix so DFS data survives restarts.
const DFS_PREFIX: &str = "t";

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
unsafe impl Send for StressCluster {}
unsafe impl Sync for StressCluster {}

impl StressCluster {
    fn build_cluster(&self, pd_wrapper: PdWrapper, dfs_config: DFSConfig) -> ServerCluster {
        let cluster_dir = self.config.cluster_dir();
        let tikv_log = self.config.base_dir.join("tikv.log");
        let enable_blob = self.config.enable_blob;
        let local_file_gc_interval = self.config.local_file_gc_interval;
        let local_file_gc_timeout = self.config.local_file_gc_timeout;

        ServerClusterBuilder::new(vec![NODE_ID], move |_node_id, conf: &mut TikvConfig| {
            let cluster_dir_str = cluster_dir.to_string_lossy().to_string();
            conf.storage.data_dir = cluster_dir_str.clone();
            conf.rfengine.wal_sync_dir = format!("{}/wal", cluster_dir_str);
            conf.rfengine.wal_secondary_dir = format!("{}/wal2", cluster_dir_str);
            conf.rocksdb.writecf.write_buffer_size = ReadableSize::mb(128);
            conf.rocksdb.writecf.target_file_size_base = ReadableSize::mb(64);
            conf.rocksdb.max_open_files = 8192;
            conf.raftdb.max_open_files = 8192;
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
            conf.coprocessor.enable_region_bucket = false;
            conf.log.file.filename = tikv_log.to_string_lossy().to_string();
        })
        .pd(pd_wrapper)
        .build()
    }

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
        let oss_dir = self.config.cluster_dir().join("oss");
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

    /// Create cluster without cleaning data.
    pub fn new(config: &StressConfig) -> Result<Self> {
        std::fs::create_dir_all(config.cluster_dir())
            .context("failed to create cluster directory")?;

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
        let mut cluster = self.build_cluster(pd_wrapper, dfs_config);

        if TIKV_WORKER_CNT > 0 {
            cluster.start_tikv_workers(
                alloc_node_id_vec(TIKV_WORKER_CNT),
                TikvWorkerOptions::default(),
            );
        }

        cluster.wait_pd_region_count(1);
        std::thread::sleep(std::time::Duration::from_millis(500));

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
    pub fn start_for_restart(&mut self) -> Result<()> {
        let security_conf = SecurityConfig::default();
        let pd_wrapper = PdWrapper::new_test(1, &security_conf, Some(1));

        if let Some(test_client) = pd_wrapper.test_client() {
            test_client.set_bootstrap(true);
        }

        let (oss, dfs_config) = self.start_object_store()?;
        let mut cluster = self.build_cluster(pd_wrapper, dfs_config);

        if TIKV_WORKER_CNT > 0 {
            cluster.start_tikv_workers(
                alloc_node_id_vec(TIKV_WORKER_CNT),
                TikvWorkerOptions::default(),
            );
        }

        std::thread::sleep(std::time::Duration::from_secs(2));
        cluster.wait_pd_region_min_count(1);
        std::thread::sleep(std::time::Duration::from_secs(2));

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

    /// Get a lock resolver for resolving leftover locks during validation.
    pub fn new_lock_resolver(&self) -> Result<LockResolver> {
        let guard = self.inner.lock().unwrap();
        let cluster_ext = guard.as_ref().context("cluster not started")?;
        Ok(cluster_ext.new_lock_resolver())
    }

    /// Get a new transaction client for scan operations.
    pub async fn new_txn_client(&self) -> Result<ClusterTxnClient> {
        let (pd_endpoints, pd_client, cluster_client) = {
            let guard = self.inner.lock().unwrap();
            let cluster_ext = guard.as_ref().context("cluster not started")?;
            (
                cluster_ext.pd_endpoints().to_vec(),
                cluster_ext.get_pure_pd_client(),
                cluster_ext.new_client(),
            )
        };

        let client = tikv_client::TransactionClient::new_with_codec(
            pd_endpoints,
            tikv_client::Config::default(),
            ApiV2NoPrefixCodec::default(),
        )
        .await
        .map_err(|e| anyhow::anyhow!("failed to create txn client: {:?}", e))?;

        Ok(ClusterTxnClient::new(client, pd_client, cluster_client))
    }

    /// Scan a range of keys (forward or reverse).
    pub fn scan(
        &self,
        start_key: &[u8],
        end_key: &[u8],
        limit: usize,
    ) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
        let runtime =
            tokio::runtime::Runtime::new().map_err(|e| anyhow::anyhow!("runtime error: {}", e))?;

        runtime.block_on(async {
            let txn_client = self.new_txn_client().await?;
            let kvs = txn_client
                .kv_scan(Some((start_key, end_key)), limit, DEFAULT_TIMEOUT)
                .await
                .map_err(|e| anyhow::anyhow!("scan failed: {:?}", e))?
                .collect::<Vec<_>>();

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
}
