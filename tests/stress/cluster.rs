// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::sync::{Arc, Mutex};

use anyhow::{Context, Result};
use security::SecurityConfig;
use test_cloud_server::{client::ClusterClient, ServerCluster, ServerClusterBuilder};
use test_pd_client::PdWrapper;
use tikv::config::TikvConfig;
use tikv_util::config::ReadableSize;

use crate::config::StressConfig;

const NODE_ID: u16 = 1;

/// Wrapper around ServerCluster for stress testing.
///
/// Provides simplified API for crash/restart operations.
pub struct StressCluster {
    inner: Arc<Mutex<Option<ServerCluster>>>,
    config: StressConfig,
}

impl Clone for StressCluster {
    fn clone(&self) -> Self {
        Self {
            inner: self.inner.clone(),
            config: self.config.clone(),
        }
    }
}

impl StressCluster {
    /// Create a new cluster, cleaning any existing data.
    /// Use this only for initial setup in control process.
    pub fn new_clean(config: &StressConfig) -> Result<Self> {
        if config.data_dir.exists() {
            std::fs::remove_dir_all(&config.data_dir).context("failed to clean data directory")?;
        }
        std::fs::create_dir_all(&config.data_dir).context("failed to create data directory")?;

        Ok(Self {
            inner: Arc::new(Mutex::new(None)),
            config: config.clone(),
        })
    }

    /// Create cluster without cleaning data.
    /// Use this for worker subprocess and verification.
    pub fn new(config: &StressConfig) -> Result<Self> {
        std::fs::create_dir_all(&config.data_dir).context("failed to create data directory")?;

        Ok(Self {
            inner: Arc::new(Mutex::new(None)),
            config: config.clone(),
        })
    }

    pub fn start(&mut self) -> Result<()> {
        let security_conf = SecurityConfig::default();
        // Use fixed cluster_id=1 to ensure consistency across restarts
        let pd_wrapper = PdWrapper::new_test(1, &security_conf, Some(1));

        let data_dir = self.config.data_dir.clone();
        let cluster =
            ServerClusterBuilder::new(vec![NODE_ID], move |_node_id, conf: &mut TikvConfig| {
                let data_dir_str = data_dir.to_string_lossy().to_string();
                // Configure for stress testing - use consistent paths across restarts
                conf.storage.data_dir = data_dir_str.clone();
                conf.rfengine.wal_sync_dir = format!("{}/wal", data_dir_str);
                conf.rfengine.wal_secondary_dir = format!("{}/wal2", data_dir_str);
                // Use smaller values for faster flush/compaction
                conf.rocksdb.writecf.write_buffer_size = ReadableSize::kb(64);
                conf.rocksdb.writecf.target_file_size_base = ReadableSize::kb(64);
            })
            .pd(pd_wrapper)
            .build();

        // Wait for cluster to be ready
        cluster.wait_pd_region_count(1);

        // Additional wait for region leader to be fully ready
        std::thread::sleep(std::time::Duration::from_millis(500));

        // Verify cluster is operational by doing a simple get_ts
        let client = cluster.new_client();
        let _ts = client.get_ts();
        info!("Cluster ready"; "ts_obtained" => true);

        *self.inner.lock().unwrap() = Some(cluster);
        Ok(())
    }

    /// Graceful stop.
    #[allow(dead_code)]
    pub fn stop(&mut self) {
        let mut guard = self.inner.lock().unwrap();
        if let Some(ref mut cluster) = *guard {
            cluster.stop_node(NODE_ID);
        }
        *guard = None;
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

        let data_dir = self.config.data_dir.clone();
        let cluster =
            ServerClusterBuilder::new(vec![NODE_ID], move |_node_id, conf: &mut TikvConfig| {
                let data_dir_str = data_dir.to_string_lossy().to_string();
                conf.storage.data_dir = data_dir_str.clone();
                conf.rfengine.wal_sync_dir = format!("{}/wal", data_dir_str);
                conf.rfengine.wal_secondary_dir = format!("{}/wal2", data_dir_str);
                conf.rocksdb.writecf.write_buffer_size = ReadableSize::kb(64);
                conf.rocksdb.writecf.target_file_size_base = ReadableSize::kb(64);
            })
            .pd(pd_wrapper)
            .build();

        // Wait for TiKV to recover regions and report via heartbeat
        cluster.wait_pd_region_min_count(1);

        // Additional wait for region leader to be fully ready
        std::thread::sleep(std::time::Duration::from_millis(500));

        info!("Cluster restarted"; "regions_recovered" => true);

        *self.inner.lock().unwrap() = Some(cluster);
        Ok(())
    }

    /// Get a new client for operations.
    pub fn new_client(&self) -> Result<ClusterClient> {
        let guard = self.inner.lock().unwrap();
        let cluster = guard.as_ref().context("cluster not started")?;
        Ok(cluster.new_client())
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
}
