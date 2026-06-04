// Copyright 2026 PingCAP, Inc.

//! `EmbeddedWorker` implementation for tikv-server's `disable-tikv-worker`
//! mode.
//!
//! `cloud_server` defines the [`EmbeddedWorker`] trait. This module provides
//! a `cloud_worker`-backed implementation for `/write_sst` only. Other
//! tikv-worker endpoints (txn_chunk, schema-manager push loop, BR, CDC,
//! LOAD DATA INTO, remote compaction) keep running on dedicated worker
//! pods.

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
/// `WriteSstLimiterConfig` defaults so behavior tracks a small tikv-worker
/// pod.
pub struct EmbeddedWorkerConfig {
    /// Cluster id used to validate incoming `/write_sst` requests.
    pub cluster_id: u64,
    /// SST builder block size. Matches kvengine's table builder block size.
    pub block_size: usize,
    /// Compression level for SST builder.
    pub compression_lvl: i32,
    /// Checksum type for SST builder.
    pub checksum_type: ChecksumType,
}

/// Shared state that backs the embedded `/write_sst` handler.
///
/// `ctx` is the same slim struct that the standalone path passes to
/// `handle_write_sst`; holding it directly avoids rebuilding the field set
/// on every request.
///
/// `runtime_handle` points at kvengine's DFS runtime (already used by the
/// rest of tikv-server for storage I/O). Hyper requests arrive on the
/// status server's small pool (defaults to 2 threads); spawning here moves
/// the multi-MB SST build off that pool so concurrent `IMPORT INTO`
/// requests do not starve health checks and other status endpoints.
struct EmbeddedWorkerImpl {
    ctx: Arc<WriteSstCtx>,
    runtime_handle: tokio::runtime::Handle,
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
        // keyspace_concurrency_factor is unused by write_sst; mirror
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

    let runtime_handle = dfs.get_runtime().handle().clone();

    let ctx = Arc::new(WriteSstCtx {
        cluster_id: cfg.cluster_id,
        write_sst_manager,
        pd,
        dfs,
        encryption_key_manager,
        master_key,
        block_size: cfg.block_size,
        compression_lvl: cfg.compression_lvl,
        checksum_type: cfg.checksum_type,
    });

    Arc::new(EmbeddedWorkerImpl {
        ctx,
        runtime_handle,
    })
}

#[async_trait]
impl EmbeddedWorker for EmbeddedWorkerImpl {
    async fn handle_write_sst(&self, req: Request<Body>) -> hyper::Result<Response<Body>> {
        let ctx = self.ctx.clone();
        // Wrap the spawned task with `init_task_local` to mirror what
        // `cloud_worker::server::spawn_and_await` does for the standalone
        // path, so any future work that reads task-local state (panic
        // hook region id, etc.) behaves the same in both deployments.
        let join = self
            .runtime_handle
            .spawn(tikv_util::init_task_local(async move {
                handle_write_sst(&ctx, req).await
            }));
        // The spawn target is kvengine's long-lived DFS runtime; a JoinError
        // here means the runtime was shut down or the task panicked, both of
        // which are process-fatal conditions worth surfacing.
        join.await
            .expect("embedded /write_sst task failed on kvengine runtime")
    }
}
