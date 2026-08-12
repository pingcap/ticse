// Copyright 2025 PingCAP, Inc.

use std::sync::Arc;

use quick_cache::{Weighter, sync::GuardResult};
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

/// Accumulated eviction deltas collected within a single cache request.
#[derive(Default)]
struct EvictionDelta {
    /// Number of evicted entries.
    entries: u64,
    /// Total weight of evicted entries.
    weight: u64,
}

/// A [`quick_cache::Lifecycle`] that keeps the entries and weighted_size gauges
/// in sync with the cache.
#[derive(Clone, Default)]
struct ColumnarMetaLifecycle;

impl quick_cache::Lifecycle<ColumnarMetaCacheKey, Arc<TableMeta>> for ColumnarMetaLifecycle {
    type RequestState = EvictionDelta;

    fn begin_request(&self) -> Self::RequestState {
        EvictionDelta::default()
    }

    fn on_evict_cold(
        &self,
        delta: &mut Self::RequestState,
        key: ColumnarMetaCacheKey,
        val: Arc<TableMeta>,
    ) {
        delta.entries += 1;
        delta.weight += ColumnarMetaWeighter.weight(&key, &val);
    }

    fn on_evict_hot(
        &self,
        delta: &mut Self::RequestState,
        key: ColumnarMetaCacheKey,
        val: Arc<TableMeta>,
    ) {
        delta.entries += 1;
        delta.weight += ColumnarMetaWeighter.weight(&key, &val);
    }

    fn end_request(&self, delta: Self::RequestState) {
        // Called after the shard lock is released; gauge updates are atomic.
        if delta.entries > 0 {
            ENGINE_COLUMNAR_META_CACHE_ENTRIES.sub(delta.entries as i64);
            ENGINE_COLUMNAR_META_CACHE_WEIGHTED_SIZE.sub(delta.weight as i64);
        }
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
            ColumnarMetaLifecycle,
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
        let estimated_items = (max_capacity / ESTIMATED_TABLE_META_SIZE).max(1) as usize;
        Self::with_options(max_capacity, columnar_meta_cache_shards, estimated_items)
    }

    fn with_options(max_capacity: u64, shards: usize, estimated_items: usize) -> Self {
        let opts = quick_cache::OptionsBuilder::new()
            .shards(shards.max(1))
            .weight_capacity(max_capacity)
            .estimated_items_capacity(estimated_items.max(1))
            .build()
            .unwrap();
        let cache = quick_cache::sync::Cache::with_options(
            opts,
            ColumnarMetaWeighter,
            quick_cache::DefaultHashBuilder::default(),
            ColumnarMetaLifecycle,
        );
        Self {
            cache: Arc::new(cache),
        }
    }

    /// Test helper with an explicit shard count so eviction / overweight
    /// behavior is deterministic (production uses `cores * 16` shards).
    #[cfg(test)]
    pub(crate) fn new_for_test(weight_capacity: u64, shards: usize) -> Self {
        let estimated_items = (weight_capacity / ESTIMATED_TABLE_META_SIZE)
            .max(1)
            .max(shards as u64) as usize;
        Self::with_options(weight_capacity, shards, estimated_items)
    }

    /// Scans shards; has non-trivial cost — do not call on hot paths.
    #[cfg(test)]
    fn len(&self) -> usize {
        self.cache.len()
    }

    /// Scans shards; has non-trivial cost — do not call on hot paths.
    #[cfg(test)]
    fn weight(&self) -> u64 {
        self.cache.weight()
    }

    pub(crate) fn try_get_with(
        &self,
        file_id: u64,
        table_id: i64,
        init: impl FnOnce() -> Result<Arc<TableMeta>>,
    ) -> Result<Arc<TableMeta>> {
        let key = ColumnarMetaCacheKey { file_id, table_id };
        match self.cache.get_value_or_guard(&key, None) {
            GuardResult::Value(v) => {
                ENGINE_COLUMNAR_META_CACHE_HIT.inc();
                Ok(v)
            }
            GuardResult::Guard(guard) => {
                ENGINE_COLUMNAR_META_CACHE_MISS.inc();
                let meta = init()?;
                // Count PARSE / reported size only after a successful fill. IO
                // failures in `init` must not look like TableMeta::parse work.
                ENGINE_COLUMNAR_META_CACHE_PARSE.inc();
                ENGINE_COLUMNAR_META_CACHE_REPORTED_SIZE_BYTES.inc_by(meta.size);
                // `guard.insert` runs the lifecycle internally: evictions are
                // reflected in the gauges via `end_request` (outside the shard
                // lock). The lifecycle does NOT observe the insertion itself,
                // so bump the gauges only when insert returns Ok.
                //
                // Overweight reject path: quick_cache calls `on_evict_cold` for
                // the never-admitted value (−) and still returns Ok; the manual
                // +(weight) below cancels that out so gauges stay consistent.
                if guard.insert(meta.clone()).is_ok() {
                    ENGINE_COLUMNAR_META_CACHE_ENTRIES.inc();
                    ENGINE_COLUMNAR_META_CACHE_WEIGHTED_SIZE
                        .add(ColumnarMetaWeighter.weight(&key, &meta) as i64);
                }
                Ok(meta)
            }
            GuardResult::Timeout => unreachable!(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::table::Error;

    fn snap_metrics() -> (u64, u64, u64, u64, i64, i64) {
        (
            ENGINE_COLUMNAR_META_CACHE_HIT.get(),
            ENGINE_COLUMNAR_META_CACHE_MISS.get(),
            ENGINE_COLUMNAR_META_CACHE_PARSE.get(),
            ENGINE_COLUMNAR_META_CACHE_REPORTED_SIZE_BYTES.get(),
            ENGINE_COLUMNAR_META_CACHE_ENTRIES.get(),
            ENGINE_COLUMNAR_META_CACHE_WEIGHTED_SIZE.get(),
        )
    }

    /// Gauges are process-global; compare this cache's state to the delta from
    /// `entries0` / `weighted0` captured when the cache was empty.
    fn assert_gauge_delta_matches(cache: &ColumnarMetaCache, entries0: i64, weighted0: i64) {
        assert_eq!(
            ENGINE_COLUMNAR_META_CACHE_ENTRIES.get() - entries0,
            cache.len() as i64
        );
        assert_eq!(
            ENGINE_COLUMNAR_META_CACHE_WEIGHTED_SIZE.get() - weighted0,
            cache.weight() as i64
        );
    }

    #[test]
    fn failed_init_counts_miss_but_not_parse() {
        let cache = ColumnarMetaCache::new_for_test(1024, 1);
        let (hit0, miss0, parse0, reported0, entries0, weighted0) = snap_metrics();

        let err = cache.try_get_with(1, 1, || Err(Error::Io("injected".into())));
        assert!(matches!(err, Err(Error::Io(_))));

        let (hit1, miss1, parse1, reported1, entries1, weighted1) = snap_metrics();
        assert_eq!(hit1 - hit0, 0);
        assert_eq!(miss1 - miss0, 1);
        assert_eq!(parse1 - parse0, 0);
        assert_eq!(reported1 - reported0, 0);
        assert_eq!(entries1, entries0);
        assert_eq!(weighted1, weighted0);
        assert_eq!(cache.len(), 0);

        // A subsequent successful fill should work and count PARSE.
        let meta = TableMeta::stub_for_cache_test(1, 32);
        let got = cache
            .try_get_with(1, 1, || Ok(meta.clone()))
            .unwrap();
        assert!(Arc::ptr_eq(&got, &meta));
        let (hit2, miss2, parse2, reported2, _, _) = snap_metrics();
        assert_eq!(hit2 - hit1, 0);
        assert_eq!(miss2 - miss1, 1);
        assert_eq!(parse2 - parse1, 1);
        assert_eq!(reported2 - reported1, 32);
        assert_gauge_delta_matches(&cache, entries0, weighted0);

        // Second get is a hit.
        let got2 = cache
            .try_get_with(1, 1, || panic!("init should not run on hit"))
            .unwrap();
        assert!(Arc::ptr_eq(&got2, &meta));
        let (hit3, miss3, parse3, _, _, _) = snap_metrics();
        assert_eq!(hit3 - hit2, 1);
        assert_eq!(miss3 - miss2, 0);
        assert_eq!(parse3 - parse2, 0);
        assert_gauge_delta_matches(&cache, entries0, weighted0);
    }

    #[test]
    fn insert_and_hit_keep_gauges_aligned() {
        let cache = ColumnarMetaCache::new_for_test(4096, 1);
        let before = snap_metrics();

        let meta = TableMeta::stub_for_cache_test(7, 64);
        let weight = ColumnarMetaWeighter.weight(
            &ColumnarMetaCacheKey {
                file_id: 2,
                table_id: 7,
            },
            &meta,
        );
        cache.try_get_with(2, 7, || Ok(meta.clone())).unwrap();

        let after = snap_metrics();
        assert_eq!(after.1 - before.1, 1); // miss
        assert_eq!(after.2 - before.2, 1); // parse
        assert_eq!(after.3 - before.3, 64); // reported
        assert_eq!(after.4 - before.4, 1); // entries
        assert_eq!(after.5 - before.5, weight as i64);
        assert_gauge_delta_matches(&cache, before.4, before.5);

        cache
            .try_get_with(2, 7, || panic!("init should not run on hit"))
            .unwrap();
        assert_gauge_delta_matches(&cache, before.4, before.5);
    }

    #[test]
    fn eviction_keeps_gauges_aligned_with_cache() {
        // weight = 16 + size; size=20 => weight=36. Capacity 80 holds two; third evicts.
        let cache = ColumnarMetaCache::new_for_test(80, 1);
        let (_, _, _, _, entries0, weighted0) = snap_metrics();

        for i in 0..3u64 {
            let meta = TableMeta::stub_for_cache_test(i as i64, 20);
            cache.try_get_with(i, i as i64, || Ok(meta)).unwrap();
            assert_gauge_delta_matches(&cache, entries0, weighted0);
        }
        assert!(cache.len() <= 2);
        assert!(cache.weight() <= 80);
    }

    #[test]
    fn overweight_insert_nets_zero_on_gauges() {
        // hot_target ~= 0.97 * capacity; size large enough that weight > hot_target.
        let cache = ColumnarMetaCache::new_for_test(50, 1);
        let (hit0, miss0, parse0, reported0, entries0, weighted0) = snap_metrics();

        let meta = TableMeta::stub_for_cache_test(99, 200); // weight = 216
        cache.try_get_with(9, 99, || Ok(meta)).unwrap();

        let (hit1, miss1, parse1, reported1, entries1, weighted1) = snap_metrics();
        assert_eq!(hit1 - hit0, 0);
        assert_eq!(miss1 - miss0, 1);
        assert_eq!(parse1 - parse0, 1);
        assert_eq!(reported1 - reported0, 200);
        // Admitted? No — overweight reject still Ok for insert, gauges net zero.
        assert_eq!(entries1, entries0);
        assert_eq!(weighted1, weighted0);
        assert_eq!(cache.len(), 0);
        assert_eq!(cache.weight(), 0);
    }
}
