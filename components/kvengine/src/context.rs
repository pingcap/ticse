// Copyright 2024 PingCAP, Inc.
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

use std::{path::PathBuf, sync::Arc, time::Duration};

use cloud_encryption::MasterKey;
use dashmap::DashMap;
use quick_cache::sync::Cache;
use tikv_util::memory::MemoryQuota;

use crate::{
    dfs,
    ia::{ia_file::IaFileInner, manager::IaManager, transition::TransitionLimiter, util::IaConfig},
    table::{
        columnar::{ColumnarFileCache, ColumnarMetaCache},
        fts::{FtsCache, FtsDeltaCache, FtsPreparedDocCache},
        schema_file::SchemaFile,
        sstable::BlockCache,
        vector_index::VectorIndexCache,
    },
    txn_chunk_manager::TxnChunkManager,
};

#[derive(Clone)]
pub struct SnapCtx {
    pub dfs: Arc<dyn dfs::Dfs>,
    pub master_key: MasterKey,
    pub block_cache: BlockCache,
    pub vector_index_cache: Option<VectorIndexCache>,
    pub columnar_file_cache: Option<ColumnarFileCache>,
    pub fts_cache: FtsCache,
    pub fts_delta_cache: FtsDeltaCache,
    /// Shared across reconstructed FTS snapshots; disabled unless explicitly
    /// configured.
    pub fts_prepared_doc_cache: FtsPreparedDocCache,
    pub schema_files: Option<Arc<DashMap<u64, SchemaFile>>>,
    pub txn_chunk_manager: TxnChunkManager,
    pub ia_ctx: IaCtx,
    pub prepare_type: PrepareType,
    pub read_columnar: bool,
    /// Poll file preparation on the caller so its CPU work stays in that task's
    /// scheduler. The caller must retain preparation until its IO has drained.
    pub prepare_on_caller: bool,
    pub meta_file_cache: Arc<Cache<u64, Arc<IaFileInner>, MetaFileCacheWeighter>>,
    pub columnar_meta_cache: ColumnarMetaCache,
    pub encryption_key_manager: Arc<cloud_encryption::EncryptionKeyManager>,
    pub strict_file_memory_quota: Arc<MemoryQuota>,
    pub strict_file_memory_quota_wait_timeout: Duration,
}

#[cfg(any(test, feature = "testexport"))]
impl SnapCtx {
    pub fn for_test(dfs: Arc<dyn dfs::Dfs>, txn_chunk_manager: TxnChunkManager) -> Self {
        Self {
            dfs,
            master_key: MasterKey::new(&[1u8; 32]),
            block_cache: BlockCache::None,
            vector_index_cache: None,
            columnar_file_cache: None,
            fts_cache: FtsCache::disabled(),
            fts_delta_cache: FtsDeltaCache::disabled(),
            fts_prepared_doc_cache: FtsPreparedDocCache::disabled(),
            schema_files: None,
            txn_chunk_manager,
            ia_ctx: IaCtx::disabled(&Default::default()),
            prepare_type: PrepareType::All,
            read_columnar: true,
            prepare_on_caller: false,
            meta_file_cache: new_meta_file_cache(1024),
            columnar_meta_cache: ColumnarMetaCache::default(),
            encryption_key_manager: Arc::new(cloud_encryption::EncryptionKeyManager::new()),
            strict_file_memory_quota: Arc::new(MemoryQuota::new(usize::MAX)),
            strict_file_memory_quota_wait_timeout: Duration::from_secs(2),
        }
    }
}

const ESTIMATED_META_FILE_SIZE: u64 = 64 * 1024; // 64KB

pub fn new_meta_file_cache(
    capacity: u64,
) -> Arc<Cache<u64, Arc<IaFileInner>, MetaFileCacheWeighter>> {
    let estimated_items = (capacity / ESTIMATED_META_FILE_SIZE).max(64);
    Arc::new(Cache::with_weighter(
        estimated_items as usize,
        capacity,
        MetaFileCacheWeighter {},
    ))
}

#[derive(Clone)]
pub struct MetaFileCacheWeighter;

impl quick_cache::Weighter<u64, Arc<IaFileInner>> for MetaFileCacheWeighter {
    fn weight(&self, _: &u64, value: &Arc<IaFileInner>) -> u64 {
        value.mem_size() + 8 // 8 bytes for the key
    }
}

#[derive(Clone, Copy, PartialEq)]
pub enum PrepareType {
    SstOnly,      // For sst reader.
    ColumnarOnly, // For columnar reader.
    All,
}

#[derive(Clone)]
pub enum IaCtx {
    Disabled(TransitionLimiter),
    Enabled(IaManager, Arc<Vec<PathBuf>>), // (manager, meta_paths)
}

impl IaCtx {
    pub fn disabled(ia_config: &IaConfig) -> Self {
        Self::Disabled(TransitionLimiter::new(
            ia_config.ia_to_standard_transition_max_throughput,
            ia_config.ia_to_standard_transition_max_regions,
            ia_config.ia_to_standard_transition_wait_timeout.0,
        ))
    }

    pub fn is_enabled(&self) -> bool {
        matches!(self, Self::Enabled(..))
    }

    pub fn transition_limiter(&self) -> TransitionLimiter {
        match self {
            Self::Disabled(limiter) => limiter.clone(),
            Self::Enabled(ia_mgr, _) => ia_mgr.transition_limiter(),
        }
    }
}
