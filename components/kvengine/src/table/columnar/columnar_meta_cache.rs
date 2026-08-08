// Copyright 2025 PingCAP, Inc.

use std::sync::Arc;

use tikv_util::sys::SysQuota;

use crate::{
    metrics::{
        ENGINE_COLUMNAR_META_CACHE_ENTRIES, ENGINE_COLUMNAR_META_CACHE_HIT,
        ENGINE_COLUMNAR_META_CACHE_MISS, ENGINE_COLUMNAR_META_CACHE_PARSE,
        ENGINE_COLUMNAR_META_CACHE_REPORTED_SIZE_BYTES, ENGINE_COLUMNAR_META_CACHE_WEIGHTED_SIZE,
    },
    table::{Result, columnar::TableMeta},
};

const TABLE_META_CACHE_SHARDS_PER_CORE: usize = 16;
const ESTIMATED_TABLE_META_SIZE: u64 = 1024; // 1KB

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct ColumnarMetaCacheKey {
    pub file_id: u64,
    pub table_id: i64,
}

#[derive(Clone)]
pub struct ColumnarMetaWeighter;

impl quick_cache::Weighter<ColumnarMetaCacheKey, Arc<TableMeta>> for ColumnarMetaWeighter {
    fn weight(&self, _: &ColumnarMetaCacheKey, val: &Arc<TableMeta>) -> u64 {
        8 + 8 + val.size
    }
}

#[derive(Clone)]
pub struct ColumnarMetaCache {
    cache: Arc<
        quick_cache::sync::Cache<
            ColumnarMetaCacheKey,
            Arc<TableMeta>,
            ColumnarMetaWeighter,
            quick_cache::DefaultHashBuilder,
        >,
    >,
}

impl Default for ColumnarMetaCache {
    fn default() -> Self {
        let mem_limit = SysQuota::memory_limit_in_bytes();
        Self::new(mem_limit / 500)
    }
}

impl ColumnarMetaCache {
    pub fn new(max_capacity: u64) -> Self {
        let columnar_meta_cache_shards =
            (SysQuota::cpu_cores_quota() as usize).max(1) * TABLE_META_CACHE_SHARDS_PER_CORE;
        let estimated_items =
            (max_capacity / ESTIMATED_TABLE_META_SIZE).max(1) as usize;
        let opts = quick_cache::OptionsBuilder::new()
            .shards(columnar_meta_cache_shards)
            .weight_capacity(max_capacity)
            .estimated_items_capacity(estimated_items)
            .build()
            .unwrap();
        let cache = quick_cache::sync::Cache::with_options(
            opts,
            ColumnarMetaWeighter,
            quick_cache::DefaultHashBuilder::default(),
            quick_cache::sync::DefaultLifecycle::default(),
        );
        Self {
            cache: Arc::new(cache),
        }
    }

    /// Number of cached TableMeta entries in this cache instance.
    pub fn len(&self) -> usize {
        self.cache.len()
    }

    pub fn is_empty(&self) -> bool {
        self.cache.is_empty()
    }

    /// Total weighter weight currently held by this cache instance.
    pub fn weight(&self) -> u64 {
        self.cache.weight()
    }

    pub(crate) fn try_get_with(
        &self,
        file_id: u64,
        table_id: i64,
        init: impl FnOnce() -> Result<Arc<TableMeta>>,
    ) -> Result<Arc<TableMeta>> {
        let key = ColumnarMetaCacheKey { file_id, table_id };
        if let Some(v) = self.cache.get(&key) {
            ENGINE_COLUMNAR_META_CACHE_HIT.inc();
            return Ok(v);
        }

        ENGINE_COLUMNAR_META_CACHE_MISS.inc();
        let result = self.cache.get_or_insert_with(&key, || {
            ENGINE_COLUMNAR_META_CACHE_PARSE.inc();
            let meta = init()?;
            ENGINE_COLUMNAR_META_CACHE_REPORTED_SIZE_BYTES.inc_by(meta.size);
            Ok(meta)
        });

        // refresh size gauges
        ENGINE_COLUMNAR_META_CACHE_ENTRIES.set(self.len() as i64);
        ENGINE_COLUMNAR_META_CACHE_WEIGHTED_SIZE.set(self.weight() as i64);
        result
    }
}
