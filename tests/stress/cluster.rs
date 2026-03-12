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
use keys::{origin_end_key, validate_data_key};
use kvengine::{config::PerKeyspaceConfig, dfs::DFSConfig};
use kvproto::{metapb, raft_serverpb::RegionLocalState};
use pd_client::{Config as PdConfig, PdClient};
use protobuf::Message as _;
use rfengine::RfEngine;
use security::SecurityConfig;
use serde::Serialize;
use test_cloud_server::{
    client::{ApiV2NoPrefixCodec, ClusterClient, ClusterTxnClient},
    keyspace::CreateKeyspaceOptions,
    oss::ObjectStorageService,
    txn::lock_resolver::LockResolver,
    ServerCluster, ServerClusterBuilder,
};
use test_pd_client::PdWrapper;
use tikv::config::TikvConfig;
use tikv_util::{
    codec::bytes::{decode_bytes, encode_bytes},
    config::{ReadableDuration, ReadableSize},
};

use crate::{config::StressConfig, workload};

/// Default timeout for async operations.
const DEFAULT_TIMEOUT: Duration = Duration::from_secs(30);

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

        // Mark PD as bootstrapped - TiKV will skip bootstrap and recovers regions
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

        info!("Cluster restarted"; "regions_recovered" => true, "pd_region_count" => last_count);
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

    /// Get a new transaction client for advanced operations.
    ///
    /// ClusterTxnClient provides async methods like kv_unsafe_destroy_range
    /// and kv_scan that are not available on ClusterClient.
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

    /// Get the path to the TiKV log file.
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

    /// Debug helper to inspect PD/rfengine region gaps after restart.
    pub fn debug_dump_region_gaps(&self) -> Result<()> {
        let guard = self.inner.lock().unwrap();
        let cluster_ext = guard.as_ref().context("cluster not started")?;
        let pd_client = cluster_ext.get_pd_client_ext();
        let pd_regions = pd_client.get_all_regions();

        let rfengine = cluster_ext.get_rfengine(NODE_ID);
        let region_to_peer = rfengine.get_region_peer_map();
        let mut rf_regions: Vec<(u64, Vec<u8>, Vec<u8>, String)> = Vec::new();
        for (region_id, peer_id) in region_to_peer {
            if let Some(val) = rfengine
                .get_last_state_with_prefix(peer_id, rfengine::utils::REGION_META_KEY_PREFIX)
            {
                let mut state = RegionLocalState::default();
                if state.merge_from_bytes(&val).is_err() {
                    continue;
                }
                let region = state.get_region();
                rf_regions.push((
                    region_id,
                    region.get_start_key().to_vec(),
                    region.get_end_key().to_vec(),
                    format!("{:?}", state.get_state()),
                ));
            }
        }

        info!(
            "debug_dump_region_gaps";
            "pd_region_count" => pd_regions.len(),
            "rf_region_count" => rf_regions.len()
        );

        let mut pd_ranges: Vec<(u64, Vec<u8>, Vec<u8>)> = pd_regions
            .into_iter()
            .map(|r| {
                (
                    r.get_id(),
                    r.get_start_key().to_vec(),
                    r.get_end_key().to_vec(),
                )
            })
            .collect();
        pd_ranges.sort_by(|a, b| a.1.cmp(&b.1));

        let fmt_region_key = |key: &[u8]| -> String {
            if key.is_empty() {
                return "<empty>".to_string();
            }
            if !validate_data_key(key) {
                let mut cursor = key;
                return match decode_bytes(&mut cursor, false) {
                    Ok(raw) => String::from_utf8_lossy(&raw).to_string(),
                    Err(_) => format!("hex={}", log_wrappers::hex_encode_upper(key)),
                };
            }
            let encoded_user_key = origin_end_key(key);
            if encoded_user_key.is_empty() {
                return "<end>".to_string();
            }
            let mut cursor = encoded_user_key;
            match decode_bytes(&mut cursor, false) {
                Ok(raw) => String::from_utf8_lossy(&raw).to_string(),
                Err(_) => format!("hex={}", log_wrappers::hex_encode_upper(key)),
            }
        };

        for win in pd_ranges.windows(2) {
            let (prev_id, _prev_start, prev_end) = &win[0];
            let (next_id, next_start, _next_end) = &win[1];
            if !prev_end.is_empty() && prev_end < next_start {
                let cover = rf_regions.iter().find(|(_, start, end, _)| {
                    start.as_slice() <= prev_end.as_slice()
                        && (end.is_empty() || end.as_slice() >= next_start.as_slice())
                });
                let rf_cover_desc = cover
                    .map(|(id, _, _, state)| format!("id={} state={}", id, state))
                    .unwrap_or_else(|| "none".to_string());
                warn!(
                    "pd region gap detected";
                    "gap_start" => log_wrappers::hex_encode_upper(prev_end),
                    "gap_end" => log_wrappers::hex_encode_upper(next_start),
                    "gap_start_raw" => fmt_region_key(prev_end),
                    "gap_end_raw" => fmt_region_key(next_start),
                    "prev_region" => *prev_id,
                    "next_region" => *next_id,
                    "rf_cover" => rf_cover_desc,
                );
            }
        }

        Ok(())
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
        workload::write_sst(cluster_ext, keys, values)
    }

    /// Ingest SST into kvengine (single attempt).
    pub fn ingest_sst_once(
        &self,
        sst_meta: &SstMeta,
        target_key: &[u8],
    ) -> std::result::Result<(), workload::IngestError> {
        let guard = self.inner.lock().unwrap();
        let cluster_ext = guard.as_ref().expect("cluster not started");
        workload::ingest_sst_once(cluster_ext, sst_meta, target_key)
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
        let pd_client = cluster_ext.get_pd_client();

        let encoded_key = encode_bytes(split_key);
        let region = pd_client
            .get_region(&encoded_key)
            .map_err(|e| anyhow::anyhow!("get_region failed: {:?}", e))?;
        if is_split_boundary_key(&region, &encoded_key) {
            info!(
                "Split skipped; key already at region boundary";
                "split_key" => ?String::from_utf8_lossy(split_key)
            );
            return Ok(());
        }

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

        let pd_client = {
            let guard = self.inner.lock().unwrap();
            let cluster_ext = guard.as_ref().context("cluster not started")?;
            cluster_ext.get_pd_client()
        };

        // Encode, sort and deduplicate split keys
        let mut keys: Vec<Vec<u8>> = split_keys.iter().map(|k| encode_bytes(k)).collect();
        keys.sort();
        keys.dedup();

        let runtime =
            tokio::runtime::Runtime::new().map_err(|e| anyhow::anyhow!("runtime error: {}", e))?;

        runtime
            .block_on(pd_client.split_regions_with_retry(keys, Duration::from_secs(60)))
            .map(|_| ())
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
            // Merge not performed (regions not adjacent or merge condition not met)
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
        let (pd_client, kvengine) = {
            let guard = self.inner.lock().unwrap();
            let cluster_ext = guard.as_ref().context("cluster not started")?;
            (
                cluster_ext.get_pd_client(),
                cluster_ext.get_kvengine(NODE_ID),
            )
        };

        let keyspace_id = DEFAULT_KEYSPACE_ID;
        info!("GC trigger requested"; "keyspace_id" => keyspace_id);

        let (txn_safe_point, gc_safe_point) = block_on(async {
            let target = pd_client.get_tso().await?;
            let (_, new_txn) = pd_client
                .advance_txn_safe_point(keyspace_id, target)
                .await?;
            let (_, new_gc) = pd_client
                .advance_gc_safe_point(keyspace_id, new_txn)
                .await?;

            // Inline update_gc_states_immediately logic to avoid holding
            // the cluster lock during async operations.
            let cluster_gc_states = pd_client.get_all_keyspaces_gc_states().await?;
            kvengine.update_cluster_gc_states_cache(cluster_gc_states);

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

fn is_split_boundary_key(region: &metapb::Region, encoded_key: &[u8]) -> bool {
    encoded_key == region.get_start_key()
        || (!region.get_end_key().is_empty() && encoded_key == region.get_end_key())
}
