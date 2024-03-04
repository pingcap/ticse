// Copyright 2024 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    collections::{HashMap},
    sync::Arc,
};
use file_system::{IoRateLimitMode, IoRateLimiter};
use kvengine::{limiter::StoreLimiter};
use crate::merged_rfengine::MergedRfEngine;
use crate::{generate_store_config, ReplicationContext};

pub(crate) struct ReplicationEngine {
    ctx: ReplicationContext,
    merged_rf_engine: MergedRfEngine,
    kv: kvengine::Engine,
    resolvers: HashMap<u64, resolved_ts::Resolver>,
}

impl ReplicationEngine {
    pub(crate) fn new(
        ctx: ReplicationContext,
        merged_rf_engine: MergedRfEngine,
    ) -> Self {
        let store_id = ctx.config.merged_store_id;
        let store_config = generate_store_config(ctx.local_dir.as_path(), ctx.security_config.as_ref().clone(), store_id);
        let io_rate_limiter =
            Arc::new(IoRateLimiter::new(IoRateLimitMode::WriteOnly, true, true));
        io_rate_limiter
            .set_io_rate_limit(store_config.storage.io_rate_limit.max_bytes_per_sec.0 as usize);
        let store_limiter = Arc::new(StoreLimiter::dummy());

        let recoverer = rfstore::store::RecoverHandler::new(merged_rf_engine.merged.clone());
        let mut meta_iter = recoverer.clone();
        let (kv, tx, rx) = cloud_server::TikvServer::init_kv_engine(
            ctx.pd.clone(),
            &store_config,
            ctx.fs.clone(),
            io_rate_limiter,
            store_limiter,
            &mut meta_iter,
            recoverer.clone(),
            true,
            ctx.master_key.clone(),
            ctx.pd.get_security_mgr(),
        ).unwrap();
        Self {
            ctx,
            merged_rf_engine,
            kv,
            resolvers: HashMap::new(),
        }
    }
}
