// Copyright 2024 TiKV Project Authors. Licensed under Apache-2.0.

mod merged_rfengine;

use std::{path::PathBuf, sync::Arc};

use cloud_encryption::MasterKey;
use file_system::{IoRateLimitMode, IoRateLimiter};
use kvengine::{dfs, dfs::S3Fs, limiter::StoreLimiter};
use pd_client::PdClient;
use rfenginepb::ClusterBackupMeta;
use rfstore::store::{MetaChangeListener, PdIdAllocator};
use security::SecurityConfig;
use tikv_util::{
    config::{ReadableDuration, ReadableSize},
    mpsc,
};

use crate::merged_rfengine::MergedRfEngine;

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
pub struct MergedEngineContext {
    pub pd: Arc<dyn PdClient>,
    pub fs: Arc<S3Fs>,
    pub local_dir: PathBuf,
    pub master_key: MasterKey,
    pub config: MergedEngineConfig,
    pub security_config: Arc<SecurityConfig>,
}

#[derive(Clone)]
pub struct MergedEngineConfig {
    pub block_cache_size: ReadableSize,
    pub timeout_fetch_wal: ReadableDuration,
    pub merged_store_id: u64,
}

pub struct MergedEngine {
    ctx: MergedEngineContext,
    merged_rfengine: MergedRfEngine,
    kv: kvengine::Engine,
}

impl MergedEngine {
    pub fn new(ctx: MergedEngineContext, backup_meta: ClusterBackupMeta) -> Self {
        let merged_rfengine = MergedRfEngine::new(ctx.clone(), backup_meta);
        let io_rate_limiter = Arc::new(IoRateLimiter::new(IoRateLimitMode::WriteOnly, true, true));
        let store_limiter = Arc::new(StoreLimiter::dummy());
        let recoverer = rfstore::store::RecoverHandler::new(merged_rfengine.merged.clone());
        let mut meta_iter = recoverer.clone();
        let kv = Self::init_kv_engine(
            &ctx,
            io_rate_limiter,
            store_limiter,
            &mut meta_iter,
            recoverer.clone(),
        )
        .unwrap();
        Self {
            ctx,
            merged_rfengine,
            kv,
        }
    }

    fn init_kv_engine(
        ctx: &MergedEngineContext,
        rate_limiter: Arc<IoRateLimiter>,
        store_limiter: Arc<StoreLimiter>,
        meta_iter: &mut impl kvengine::MetaIterator,
        recoverer: impl kvengine::RecoverHandler + 'static,
    ) -> kvengine::Result<kvengine::Engine> {
        let kv_engine_path = ctx.local_dir.join("db");
        let mut kv_opts = kvengine::Options::default();
        kv_opts.local_dir = kv_engine_path;
        kv_opts.max_block_cache_size = ctx.config.block_cache_size.0 as i64;
        kv_opts.for_restore = true;
        let kv_conf = kvengine::KvEngineConfig::default();
        let opts = Arc::new(kv_opts);
        let id_allocator = Arc::new(PdIdAllocator::new(ctx.pd.clone()));
        let (sender, _) = mpsc::unbounded();
        let meta_change_listener = Box::new(MetaChangeListener { sender });
        let kv_engine = kvengine::Engine::open(
            ctx.fs.clone(),
            opts,
            kv_conf,
            meta_iter,
            recoverer,
            id_allocator,
            meta_change_listener,
            rate_limiter,
            store_limiter,
            None,
            ctx.master_key.clone(),
            ctx.pd.get_security_mgr(),
        )?;
        kv_engine.set_engine_id(ctx.config.merged_store_id);
        Ok(kv_engine)
    }

    pub fn get_kv(&self) -> kvengine::Engine {
        self.kv.clone()
    }
}
