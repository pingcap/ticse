// Copyright 2026 PingCAP, Inc.

//! `EmbeddedWorker` implementation for tikv-server's `disable-tikv-worker`
//! mode.
//!
//! `cloud_server` defines the [`EmbeddedWorker`] trait. This module provides
//! a `cloud_worker`-backed implementation for `/write_sst` only. Other
//! tikv-worker endpoints (txn_chunk, schema-manager push loop, BR, CDC,
//! LOAD DATA INTO, remote compaction) are out of scope and continue to run
//! on dedicated worker pods.

use std::sync::Arc;

use async_trait::async_trait;
use cloud_encryption::{EncryptionKeyManager, MasterKey};
use cloud_server::embedded_worker::{EmbeddedWorker, EmbeddedWorkerHandle};
use hyper::{Body, Request, Response};
use kvengine::{dfs::Dfs, table::ChecksumType};
use pd_client::PdClient;

use crate::{
    worker_limiter::{WorkerLimiter, WorkerType, WriteSstLimiterConfig},
    write_sst::{WriteSstCtx, WriteSstManager, handle_write_sst},
};

/// Configuration for the cloud_worker-backed `EmbeddedWorker` implementation
/// that tikv-server constructs when `disable-tikv-worker = true`.
///
/// Limiter sizing is not exposed: the embedded path uses the upstream
/// `WriteSstLimiterConfig` defaults so the deployment behaves the same as
/// a small tikv-worker pod.
pub struct EmbeddedWorkerConfig {
    /// Cluster id used to validate incoming `/write_sst` requests.
    pub cluster_id: u64,
    /// SST builder block size. Matches `kvengine` cop block size.
    pub block_size: usize,
    /// Compression level for SST builder.
    pub compression_lvl: i32,
    /// Checksum type for SST builder.
    pub checksum_type: ChecksumType,
}

/// Shared state that backs the embedded worker.
struct EmbeddedWorkerImpl {
    cluster_id: u64,
    write_sst_manager: Arc<WriteSstManager>,
    pd: Arc<dyn PdClient>,
    dfs: Arc<dyn Dfs>,
    master_key: MasterKey,
    encryption_key_manager: Arc<EncryptionKeyManager>,
    block_size: usize,
    compression_lvl: i32,
    checksum_type: ChecksumType,
}

/// Build an `EmbeddedWorker` implementation backed by `cloud_worker`'s
/// production `/write_sst` handler. Called by `cmd/tikv-server` when
/// `TikvConfig::disable_tikv_worker = true`.
pub fn build_embedded_worker(
    cfg: EmbeddedWorkerConfig,
    pd: Arc<dyn PdClient>,
    dfs: Arc<dyn Dfs>,
    encryption_key_manager: Arc<EncryptionKeyManager>,
    master_key: MasterKey,
) -> EmbeddedWorkerHandle {
    let limiter_cfg = WriteSstLimiterConfig::default();
    let write_sst_limiter = WorkerLimiter::new(
        limiter_cfg.global_concurrency_factor,
        // keyspace_concurrency_factor is not used by write_sst; mirror
        // `start_server_impl` which passes a large constant here so the
        // per-keyspace semaphore never throttles.
        1_000_000.0,
        // vector_index semaphore is unused by write_sst.
        1.0,
        limiter_cfg.wait_timeout.0,
        limiter_cfg.max_queue_size as u64,
        WorkerType::WriteSst,
    );
    let write_sst_manager = Arc::new(WriteSstManager::new(pd.clone(), write_sst_limiter));

    Arc::new(EmbeddedWorkerImpl {
        cluster_id: cfg.cluster_id,
        write_sst_manager,
        pd,
        dfs,
        master_key,
        encryption_key_manager,
        block_size: cfg.block_size,
        compression_lvl: cfg.compression_lvl,
        checksum_type: cfg.checksum_type,
    })
}

#[async_trait]
impl EmbeddedWorker for EmbeddedWorkerImpl {
    async fn handle_write_sst(&self, req: Request<Body>) -> hyper::Result<Response<Body>> {
        let slim = WriteSstCtx {
            cluster_id: self.cluster_id,
            write_sst_manager: self.write_sst_manager.clone(),
            pd: self.pd.clone(),
            dfs: self.dfs.clone(),
            encryption_key_manager: self.encryption_key_manager.clone(),
            master_key: self.master_key.clone(),
            block_size: self.block_size,
            compression_lvl: self.compression_lvl,
            checksum_type: self.checksum_type,
        };
        handle_write_sst(&slim, req).await
    }
}
