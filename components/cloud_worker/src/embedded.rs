// Copyright 2026 PingCAP, Inc.

//! `EmbeddedWorker` implementation for tikv-server's in-process worker.
//!
//! `cloud_server` defines the [`EmbeddedWorker`] trait. This module provides a
//! `cloud_worker`-backed implementation that wraps the minimum subset of
//! managers required for the three endpoints tikv-server hosts in-process so
//! deployments do not need a dedicated tikv-worker pod: `/write_sst`,
//! `/txn_chunk`, and the schema-manager push loop.
//!
//! BR, CDC, LOAD DATA INTO, remote compaction, and the worker scaler are not
//! constructed here — they continue to run on their own pods.

use std::sync::Arc;

use async_trait::async_trait;
use bytes::Bytes;
use cloud_encryption::{EncryptionKeyManager, MasterKey};
use cloud_server::embedded_worker::{EmbeddedWorker, EmbeddedWorkerHandle};
use http::{Request, Response, request::Parts};
use hyper::Body;
use kvengine::{
    dfs::Dfs,
    table::{ChecksumType, columnar::ColumnarMetaCache},
};
use pd_client::PdClient;
use security::{SecurityConfig, SecurityManager};
use tikv_util::AsyncSafeRuntime;

use crate::{
    schema_manager::{SchemaManager, SchemaManagerConfig, SchemaMgrContext},
    txn_chunk::{TARGET_BLOCK_SIZE_DEF, TxnChunkCtx, TxnChunkHandler, handle_txn_chunk},
    worker_limiter::{CoprocessorLimiterConfig, WorkerLimiter, WorkerType, WriteSstLimiterConfig},
    write_sst::{WriteSstCtx, WriteSstManager, handle_write_sst},
};

/// Configuration for the cloud_worker-backed `EmbeddedWorker` implementation
/// that tikv-server constructs at startup.
///
/// Only the knobs that operators may want to set in production are exposed.
/// Limiter sizing, txn-chunk block size, and schema-manager polling interval
/// keep the upstream `cloud_worker` defaults so the deployment behaves the
/// same as a small tikv-worker pod.
pub struct EmbeddedWorkerConfig {
    /// Cluster id used to validate incoming `/write_sst` requests.
    pub cluster_id: u64,
    /// SST builder block size. Matches `kvengine` cop block size.
    pub block_size: usize,
    /// Compression level for SST builder.
    pub compression_lvl: i32,
    /// Checksum type for SST builder.
    pub checksum_type: ChecksumType,
    /// Schema-manager configuration. Set `enabled = true` on exactly one
    /// tikv-server replica (typically `tikv-server-0`) to host the push loop.
    pub schema_manager: SchemaManagerConfig,
    /// PD endpoints used by the schema-manager txn client. Same value as
    /// `TikvConfig::pd.endpoints`.
    pub pd_endpoints: Vec<String>,
}

/// Shared state that backs the embedded worker. Held behind `Arc` so the
/// handle handed to `TikvServer` is cheaply cloneable.
struct EmbeddedWorkerImpl {
    // Slim deps needed by /write_sst.
    cluster_id: u64,
    write_sst_manager: Arc<WriteSstManager>,
    block_size: usize,
    compression_lvl: i32,
    checksum_type: ChecksumType,

    // Slim deps needed by /txn_chunk. Note: this is an admission-control
    // limiter for /txn_chunk requests only. In cloud_worker the same
    // WorkerLimiter instance is shared with the coprocessor handler; in
    // tikv-server's embedded path coprocessor goes through its own
    // local-fallback dispatcher and never touches this limiter.
    txn_chunk_limiter: WorkerLimiter,
    txn_chunk_handler: Arc<TxnChunkHandler>,

    // Shared by both handlers.
    pd: Arc<dyn PdClient>,
    dfs: Arc<dyn Dfs>,
    master_key: MasterKey,
    encryption_key_manager: Arc<EncryptionKeyManager>,

    // Optional schema-manager push loop. `None` on replicas where the
    // operator left `schema_manager.enabled = false`.
    schema_manager: Option<(SchemaManager, Arc<AsyncSafeRuntime>)>,
}

/// Build an `EmbeddedWorker` implementation backed by `cloud_worker`'s
/// production managers. Called by `cmd/tikv-server` at startup.
///
/// The caller passes the shared resources tikv-server already initialized
/// (DFS, PD client, security, encryption, kvengine columnar meta cache) plus
/// an `EmbeddedWorkerConfig` carrying the schema-manager knobs.
///
/// The returned handle owns the `WriteSstManager`, `TxnChunkHandler`,
/// limiters, and (when enabled) the `SchemaManager`. Once handed to
/// `TikvServer::set_embedded_worker`, it lives for the rest of the process
/// lifetime; the schema-manager push loop starts when `TikvServer::run`
/// reaches it.
pub fn build_embedded_worker(
    cfg: EmbeddedWorkerConfig,
    pd: Arc<dyn PdClient>,
    dfs: Arc<dyn Dfs>,
    encryption_key_manager: Arc<EncryptionKeyManager>,
    master_key: MasterKey,
    security_mgr: Arc<SecurityManager>,
    security_config: SecurityConfig,
    columnar_meta_cache: ColumnarMetaCache,
) -> EmbeddedWorkerHandle {
    // Limiters: keep upstream defaults. Operators that want tighter sizing
    // can tune via a future config knob; this PR keeps the surface minimal.
    // Reuse `CoprocessorLimiterConfig` defaults and `WorkerType::Coprocessor`
    // here to keep the limiter sizing identical to cloud_worker's
    // standalone tikv-worker pod. Coprocessor traffic itself does NOT flow
    // through this limiter in embedded mode (tikv-server runs coprocessor
    // locally via its own dispatcher); the limiter only gates `/txn_chunk`.
    let cop_cfg = CoprocessorLimiterConfig::default();
    let txn_chunk_limiter = WorkerLimiter::new(
        cop_cfg.global_concurrency_factor,
        cop_cfg.keyspace_concurrency_factor,
        cop_cfg.vector_index_concurrency_factor,
        // wait_timeout is not used by /txn_chunk's permit path; mirror
        // cloud_worker::lib.rs which passes u64::MAX here.
        std::time::Duration::from_secs(u64::MAX),
        // max_queue_size: mirror cloud_worker::lib.rs.
        i64::MAX as u64,
        WorkerType::Coprocessor,
    );
    let write_sst_cfg = WriteSstLimiterConfig::default();
    let write_sst_limiter = WorkerLimiter::new(
        write_sst_cfg.global_concurrency_factor,
        // keyspace_concurrency_factor is unused for write_sst; mirror
        // cloud_worker::lib.rs which passes a large constant.
        1_000_000.0,
        // vector index semaphore unused for write_sst.
        1.0,
        write_sst_cfg.wait_timeout.0,
        write_sst_cfg.max_queue_size as u64,
        WorkerType::WriteSst,
    );

    let write_sst_manager = Arc::new(WriteSstManager::new(pd.clone(), write_sst_limiter));
    let txn_chunk_handler = Arc::new(TxnChunkHandler::new(TARGET_BLOCK_SIZE_DEF));

    // Build SchemaManager only when the operator-injected gate says so. Other
    // replicas hold `None` and `start_schema_manager()` is a no-op for them.
    let schema_manager = if cfg.schema_manager.enabled {
        let mgr_ctx = Arc::new(SchemaMgrContext {
            dfs: dfs.clone(),
            pd: pd.clone(),
            columnar_meta_cache,
        });
        let runtime = dfs.get_runtime();
        let mgr = SchemaManager::new(
            mgr_ctx,
            security_mgr,
            security_config,
            cfg.schema_manager,
            cfg.pd_endpoints.as_slice(),
        );
        Some((mgr, runtime))
    } else {
        None
    };

    Arc::new(EmbeddedWorkerImpl {
        cluster_id: cfg.cluster_id,
        write_sst_manager,
        block_size: cfg.block_size,
        compression_lvl: cfg.compression_lvl,
        checksum_type: cfg.checksum_type,
        txn_chunk_limiter,
        txn_chunk_handler,
        pd,
        dfs,
        master_key,
        encryption_key_manager,
        schema_manager,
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

    async fn handle_txn_chunk(&self, parts: Parts, body: Bytes) -> hyper::Result<Response<Body>> {
        let slim = TxnChunkCtx {
            txn_chunk_limiter: self.txn_chunk_limiter.clone(),
            txn_chunk_handler: self.txn_chunk_handler.clone(),
            pd: self.pd.clone(),
            dfs: self.dfs.clone(),
            encryption_key_manager: self.encryption_key_manager.clone(),
            master_key: self.master_key.clone(),
        };
        handle_txn_chunk(&slim, parts, body).await
    }

    fn start_schema_manager(&self) {
        if let Some((mgr, runtime)) = self.schema_manager.as_ref() {
            mgr.run(runtime.clone());
        }
        // None on this replica — operator gating left schema-manager off
        // here. Intentionally a silent no-op; logging happens in
        // SchemaManager::new on the replica that does run it.
    }
}
