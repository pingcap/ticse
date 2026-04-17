// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    fs,
    path::Path,
    sync::{Arc, Mutex},
};

use anyhow::{Context, Result};
use api_version::api_v2::DEFAULT_KEYSPACE_ID;
use kvengine::{config::PerKeyspaceConfig, dfs::DFSConfig};
use pd_client::Config as PdConfig;
use security::SecurityConfig;
use serde::Serialize;
use test_cloud_server::{
    client::{ApiV2NoPrefixCodec, ClusterClient, ClusterTxnClient},
    keyspace::CreateKeyspaceOptions,
    oss::ObjectStorageService,
    ServerCluster, ServerClusterBuilder,
};
use test_pd_client::PdWrapper;
use tikv::config::TikvConfig;
use tikv_util::config::{ReadableDuration, ReadableSize};

use crate::config::StressConfig;

const NODE_ID: u16 = 1;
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

// Why: The GC background thread needs to own a StressCluster (Send) and
// worker threads share &StressCluster via Arc (Sync). ServerCluster is
// !Send/!Sync only because Box<dyn Stop> and Box<dyn FnMut> lack `+ Send`
// bounds. Adding bounds requires changing test_cloud_server, which is out
// of scope for stress tests.
//
// Safety:
// - Send: `before_run_server` is always None; `Stop` impls are worker handles.
//   No Rc, thread-local, or thread-affine state.
// - Sync: all cross-thread access goes through Arc<Mutex<..>>, so
//   &StressCluster never gives unsynchronized access to ServerCluster.
unsafe impl Send for StressCluster {}
unsafe impl Sync for StressCluster {}

impl StressCluster {
    fn build_cluster(&self, pd_wrapper: PdWrapper, dfs_config: DFSConfig) -> ServerCluster {
        let cluster_dir = self.config.cluster_dir();
        let tikv_log = self.config.base_dir.join("tikv.log");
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
                enable_blob: false,
            }];
            conf.raft_store.local_file_gc_tick_interval =
                ReadableDuration::secs(local_file_gc_interval.as_secs());
            conf.raft_store.local_file_gc_timeout =
                ReadableDuration::secs(local_file_gc_timeout.as_secs());
            // Disable apply-before-persist optimization to ensure raft WAL
            // durability matches kv_mutate acknowledgement. Without this, the
            // pending protocol assumes kv_mutate success means data is durable,
            // but entries applied before WAL sync are lost on SIGKILL.
            conf.raft_store.max_apply_unpersisted_log_limit = 0;
            conf.dfs = dfs_config.clone();
            conf.coprocessor.enable_region_bucket = false;
            // Disable region split to avoid out-of-range commit routing after split,
            // which causes recovery panic when initial_flush drops inherited locks.
            conf.coprocessor.region_split_size = ReadableSize::gb(10);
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

    /// Check if the cluster directory already has raft data from a previous
    /// run.
    pub fn has_existing_data(&self) -> bool {
        let raft_dir = self.config.cluster_dir().join("raft");
        raft_dir.exists()
            && fs::read_dir(&raft_dir)
                .map(|mut d| d.next().is_some())
                .unwrap_or(false)
    }

    pub fn start(&mut self) -> Result<()> {
        let security_conf = SecurityConfig::default();
        // Use fixed cluster_id=1 to ensure consistency across restarts
        let pd_wrapper = PdWrapper::new_test(1, &security_conf, Some(1));

        let (oss, dfs_config) = self.start_object_store()?;
        let cluster = self.build_cluster(pd_wrapper, dfs_config);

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
        let cluster = self.build_cluster(pd_wrapper, dfs_config);

        // Wait for recovered regions to heartbeat to PD.
        // After a region split, there may be multiple regions. Wait until the
        // PD region count stabilizes so the validation scan can discover all
        // regions.
        let mut last_count = 0;
        let mut stable_ticks = 0;
        for _ in 0..50 {
            let count = cluster.get_pd_client_ext().get_regions_number();
            if count >= 1 && count == last_count {
                stable_ticks += 1;
                if stable_ticks >= 5 {
                    break;
                }
            } else {
                stable_ticks = 0;
                last_count = count;
            }
            std::thread::sleep(std::time::Duration::from_millis(100));
        }

        info!("Cluster restarted";
            "regions_recovered" => true,
            "pd_region_count" => last_count);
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

    /// Write dfsgc config for dfs-gc runs.
    pub fn write_dfsgc_config(&self, path: &Path) -> Result<()> {
        let guard = self.inner.lock().unwrap();
        let cluster_ext = guard.as_ref().context("cluster not started")?;
        let tikv_config = cluster_ext.get_node_config(NODE_ID).clone();
        let pd_config = PdConfig {
            endpoints: cluster_ext.pd_endpoints().to_vec(),
            ..Default::default()
        };

        let config = DfsGcConfigToml {
            data_dir: self.config.cluster_dir().to_string_lossy().to_string(),
            pd: pd_config,
            security: tikv_config.security.clone(),
            dfs: tikv_config.dfs.clone(),
        };
        let content = toml::to_string_pretty(&config)?;
        fs::write(path, content)?;
        Ok(())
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

    // NOTE: scan helpers live in validator.rs where lock handling is required.
}
