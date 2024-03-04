// Copyright 2024 TiKV Project Authors. Licensed under Apache-2.0.

mod rep_engine;
mod merged_rfengine;
mod rep_worker;

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;
use cloud_encryption::MasterKey;
use cloud_server::TikvServer;
use kvengine::{dfs, Shard};
use kvengine::dfs::{Dfs, S3Fs};
use native_br::common::{get_latest_backup_meta, replay_wal_logs};
use native_br::restore::RestoreConfig;
use native_br::restore_keyspace::BackupCluster;
use pd_client::PdClient;
use rfengine::{RfEngine, RfEngineConfig};
use rfenginepb::{ClusterBackupMeta, StoreBackupMeta};
use security::{SecurityConfig, SecurityManager};
use tikv::config::TikvConfig;
use tikv_util::config::ReadableDuration;
use crate::merged_rfengine::MergedRfEngine;
use crate::rep_engine::ReplicationEngine;

pub type Result<T> = std::result::Result<T, native_br::error::Error>;

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("Io error {0}")]
    IoError(std::io::Error),
    #[error("DFS error {0}")]
    DfsError(dfs::Error),
    #[error("Br error {0}")]
    BrError(native_br::error::Error),
    #[error("Other error {0}")]
    Other(#[from] Box<dyn std::error::Error + Send + Sync>),
}

#[derive(Clone)]
pub struct ReplicationContext {
    pub pd: Arc<dyn PdClient>,
    pub fs: Arc<S3Fs>,
    pub local_dir: PathBuf,
    pub master_key: MasterKey,
    pub config: Arc<ReplicationConfig>,
    pub security_config: Arc<SecurityConfig>,
}

pub struct ReplicationConfig {
    /// The timeout for retrying fetch wal chunk from store.
    pub timeout_fetch_wal: ReadableDuration,
    pub merged_store_id: u64,
    pub grpc_address: String,
}

pub(crate) fn generate_store_config(path: &Path, security: SecurityConfig, store_id: u64) -> TikvConfig {
    let (store_path, rf_engine_path) = (
        path.join(store_id.to_string()),
        path.join(store_id.to_string()).join("raft"),
    );
    let mut config = TikvConfig::default();
    config.storage.data_dir = store_path.to_str().unwrap().to_string();
    config.raft_store.raftdb_path = rf_engine_path.to_str().unwrap().to_string();
    config.rocksdb.max_background_jobs = 2;
    config.rocksdb.max_sub_compactions = 1;
    config.security = security;
    config.raft_engine.enable = false;
    config.rfengine.lightweight_backup = false;
    TikvServer::init_config(config).get_current()
}
