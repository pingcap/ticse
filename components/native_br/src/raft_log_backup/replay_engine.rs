// Copyright 2026 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Owns the temporary replay engine and materializes its durable output.

use std::{
    collections::{HashMap, HashSet},
    path::Path,
    sync::Arc,
    time::{Duration, Instant},
};

use cloud_encryption::MasterKey;
use cloud_server::TikvServer;
use file_system::{IoRateLimitMode, IoRateLimiter, IoType};
use kvengine::{Engine, PrepareOpts, ShardMeta, dfs::Dfs, limiter::StoreLimiter};
use kvenginepb::ChangeSet;
use pd_client::PdClient;
use rfstore::store::StoreMsg;
use security::SecurityConfig;
use tikv::config::TikvConfig;
use tikv_util::{box_err, config::AbsoluteOrPercentSize, mpsc};

use super::SHARD_META_ENGINE_ID;
use crate::{
    error::{Error, Result},
    restore_keyspace::{MetaIterator, SnapshotNoopRecovery},
};

/// Keeps replay state separate from restore initialization. Shards stay
/// inactive during replay; explicit final flushes are applied before snapshots
/// are returned.
pub(super) struct ReplayEngine {
    engine: Engine,
    changes: mpsc::Receiver<StoreMsg>,
}

impl ReplayEngine {
    /// Opens an empty engine whose snapshots will be loaded by the replayer.
    pub fn open(
        path: &Path,
        pd_client: Arc<dyn PdClient>,
        dfs: Arc<dyn Dfs>,
        security: SecurityConfig,
        master_key: MasterKey,
    ) -> Result<Self> {
        let mut config = TikvConfig::default();
        config.storage.data_dir = path.to_str().unwrap().to_owned();
        config.security = security;
        config.dfs.zstd_compression_level = "5".to_owned();
        config.kvengine.ia.force_ia = true;
        config.kvengine.ia.mem_cap = AbsoluteOrPercentSize::Percent(5.0);
        config.kvengine.ia.disk_cap = AbsoluteOrPercentSize::Percent(20.0);
        let config = TikvServer::init_config(config).get_current();
        let rate_limiter = Arc::new(IoRateLimiter::new(IoRateLimitMode::WriteOnly, true, true));
        rate_limiter.set_io_rate_limit(config.storage.io_rate_limit.max_bytes_per_sec.0 as usize);
        let mut metas = MetaIterator::new(SHARD_META_ENGINE_ID, Vec::new(), Default::default());
        let security_mgr = pd_client.get_security_mgr();
        let (engine, _, changes) = TikvServer::init_kv_engine(
            pd_client,
            &config,
            dfs,
            rate_limiter,
            Arc::new(StoreLimiter::dummy()),
            &mut metas,
            SnapshotNoopRecovery,
            true,
            master_key,
            security_mgr,
        )?;
        Ok(Self { engine, changes })
    }

    /// Returns the engine shared by replay workers.
    pub fn engine(&self) -> Engine {
        self.engine.clone()
    }

    /// Persists tail memtables, closes the engine, and returns self-contained
    /// snapshots. Replay workers must have stopped before flushing starts.
    /// Completed flushes use each shard's current encryption state.
    pub fn flush(self, metas: Vec<ShardMeta>, timeout: Duration) -> Result<Vec<ChangeSet>> {
        let started = Instant::now();
        let mut metas = metas
            .into_iter()
            .map(|mut meta| {
                meta.engine_id = self.engine.get_engine_id();
                (meta.id, meta)
            })
            .collect::<HashMap<_, _>>();
        let mut pending = HashSet::with_capacity(metas.len());
        for meta in metas.values_mut() {
            let shard = self.engine.get_shard_with_ver(meta.id, meta.ver)?;
            meta.max_ts = meta.max_ts.max(shard.get_max_ts());
            self.engine.flush_shard_for_restore(&shard)?;
            let stats = shard.get_stats();
            if !stats.flushed || stats.mem_table_size != 0 || stats.mem_table_count != 1 {
                pending.insert(meta.id);
            }
        }
        while !pending.is_empty() {
            let remaining = timeout.saturating_sub(started.elapsed());
            let message = self
                .changes
                .recv_timeout(remaining)
                .map_err(|err| -> Error {
                    box_err!(
                        "failed to flush Raft-log backup shards {:?}: {}",
                        pending,
                        err
                    )
                })?;
            // Compaction is disabled and this engine has no Store, so only
            // explicit flushes can emit metadata changes.
            let StoreMsg::GenerateEngineChangeSet(mut cs, _) = message else {
                unreachable!("unexpected replay engine message: {:?}", message);
            };
            let shard = self.engine.get_shard_with_ver(cs.shard_id, cs.shard_ver)?;
            cs.sequence = shard.get_write_sequence().max(shard.get_meta_sequence()) + 1;
            metas.get_mut(&cs.shard_id).unwrap().apply_change_set(&cs);
            self.engine.meta_committed(&cs, false);
            let prepared = self.engine.prepare_change_set(
                cs,
                PrepareOpts {
                    encryption_state: shard.get_encryption_state(),
                    io_type: IoType::Import,
                    ..Default::default()
                },
            )?;
            self.engine.apply_change_set(&prepared)?;
            let stats = shard.get_stats();
            if stats.flushed && stats.mem_table_size == 0 && stats.mem_table_count == 1 {
                pending.remove(&shard.id);
            }
        }
        Ok(metas
            .into_values()
            .map(|meta| meta.to_change_set())
            .collect())
    }
}

impl Drop for ReplayEngine {
    fn drop(&mut self) {
        self.engine.close();
    }
}
