// Copyright 2025 TiKV Project Authors. Licensed under Apache-2.0.

use std::{any::Any, mem::size_of, sync::Arc};

use anyhow::Result;
use futures::Future;
use tikv_util::sys::SysQuota;

use crate::table::fts::{HBlockAccessor, IntPk};

#[derive(Clone, Copy, Hash, PartialEq, Eq, Debug)]
pub struct HBlockCacheKey {
    file_id: u64,
    block_idx: usize,
}

impl HBlockCacheKey {
    pub fn new(file_id: u64, block_idx: usize) -> Self {
        Self { file_id, block_idx }
    }
}

const CACHE_ENTRY_SIZE: usize = size_of::<HBlockCacheKey>() + size_of::<HBlockAccessor<IntPk>>();

#[derive(Clone)]
pub struct HBlockWeighter;

impl quick_cache::Weighter<HBlockCacheKey, Arc<dyn Any + Send + Sync>> for HBlockWeighter {
    #[inline]
    fn weight(&self, _key: &HBlockCacheKey, _val: &Arc<dyn Any + Send + Sync>) -> u64 {
        CACHE_ENTRY_SIZE as u64
    }
}

#[repr(u8)]
#[derive(Clone, Copy, Debug, Default)]
pub enum CacheType {
    #[default]
    Quick = 1,
    None = 2,
}

#[derive(Clone)]
pub enum HBlockCache {
    Quick(
        Arc<quick_cache::sync::Cache<HBlockCacheKey, Arc<dyn Any + Send + Sync>, HBlockWeighter>>,
    ),
    None,
}

impl HBlockCache {
    /// Creates a new HandleBlockCache with the specified type and capacity.
    ///
    /// # Arguments
    /// * `tp` - The cache type to use
    /// * `max_capacity_bytes` - Maximum cache capacity in bytes. If 0, no cache
    ///   is used.
    ///
    /// # Returns
    /// A new HandleBlockCache instance configured with the specified
    /// parameters.
    pub fn new(tp: CacheType, max_capacity_bytes: u64) -> Self {
        if max_capacity_bytes == 0 {
            return HBlockCache::None;
        }
        // HANDLE_BLOCK_CACHE_SHARDS_PER_CORE determines the number of shards in the
        // cache. The total number of shards is `num_cpu_cores *
        // SHARDS_PER_CORE`. A high number of shards is used to reduce lock
        // contention in highly concurrent scenarios, prioritizing throughput
        // and scalability. 64 is a heuristic power-of-two value large enough to
        // effectively minimize contention.
        const HBLOCK_CACHE_SHARDS_PER_CORE: usize = 64;
        let cache_shards =
            (SysQuota::cpu_cores_quota() as usize).max(1) * HBLOCK_CACHE_SHARDS_PER_CORE;

        match tp {
            CacheType::Quick => {
                // `estimated_items_capacity` helps `quick_cache` optimize its internal
                // data structures by providing a hint about the number of items it might
                // hold.
                //
                // The actual memory usage is governed by `weight_capacity` and the
                // `HandleBlockWeighter`. The weighter only considers the size of the key,
                // because the value (`HandleBlockAccessor`) refers to mmapped data, whose
                // memory is not managed by the cache.
                let estimated_items_capacity = max_capacity_bytes as usize / CACHE_ENTRY_SIZE;

                let opts = quick_cache::OptionsBuilder::new()
                    .shards(cache_shards)
                    .weight_capacity(max_capacity_bytes)
                    .estimated_items_capacity(estimated_items_capacity)
                    .build()
                    .unwrap();
                let cache = quick_cache::sync::Cache::with_options(
                    opts,
                    HBlockWeighter,
                    quick_cache::DefaultHashBuilder::default(),
                    quick_cache::sync::DefaultLifecycle::default(),
                );
                Self::Quick(Arc::new(cache))
            }
            CacheType::None => Self::None,
        }
    }

    pub fn get(&self, key: &HBlockCacheKey) -> Option<Arc<dyn Any + Send + Sync>> {
        match self {
            Self::Quick(cache) => cache.get(key),
            Self::None => None,
        }
    }

    pub async fn try_get_with_async(
        &self,
        key: HBlockCacheKey,
        init: impl Future<Output = Result<Arc<dyn Any + Send + Sync>>>,
    ) -> Result<Arc<dyn Any + Send + Sync>> {
        match self {
            Self::None => init.await,
            Self::Quick(cache) => cache.get_or_insert_async(&key, init).await,
        }
    }
}
