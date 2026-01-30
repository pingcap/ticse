// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Process-local cache for decoded SPFresh partitions.
//!
//! The cache is keyed only by `partition_key`. Each entry also stores
//! `exclude_leaf_vectors` and `data_version` (from
//! `PartitionMetaItem::Hints`) as validation fields. Callers must supply the
//! expected values; mismatches are treated as cache misses.

use std::{
    hash::Hash,
    sync::{Arc, Mutex},
};

use tikv_util::lru::{LruCache, SizePolicy};

use crate::{partition::Partition, partition_meta::PartitionKey};

/// Configuration for the process-local partition cache.
#[derive(Clone, Debug)]
pub struct PartitionCacheConfig {
    /// Whether the cache is enabled.
    pub enabled: bool,
    /// Maximum total cached size in bytes (estimated).
    pub max_bytes: usize,
}

impl Default for PartitionCacheConfig {
    fn default() -> Self {
        // Default to enabled with a conservative bound: large enough to hold a
        // few leaf partitions in common configurations, but still bounded to
        // prevent unbounded process memory growth.
        Self {
            enabled: true,
            max_bytes: 4 * 1024 * 1024 * 1024, // 4 GiB
        }
    }
}

struct CacheEntry {
    partition: Arc<Partition>,
    exclude_leaf_vectors: bool,
    data_version: u64,
    weight_bytes: usize,
}

#[derive(Default)]
struct ByteTracker(usize);

impl<K, V> SizePolicy<K, V> for ByteTracker
where
    K: Eq + Hash,
    V: EntryWeight,
{
    fn current(&self) -> usize {
        self.0
    }

    fn on_insert(&mut self, _key: &K, value: &V) {
        self.0 = self.0.saturating_add(value.weight_bytes());
    }

    fn on_remove(&mut self, _key: &K, value: &V) {
        self.0 = self.0.saturating_sub(value.weight_bytes());
    }

    fn on_reset(&mut self, val: usize) {
        self.0 = val;
    }
}

trait EntryWeight {
    fn weight_bytes(&self) -> usize;
}

impl EntryWeight for CacheEntry {
    fn weight_bytes(&self) -> usize {
        self.weight_bytes
    }
}

struct Inner {
    // Capacity is expressed in "bytes" via `ByteTracker`.
    lru: LruCache<PartitionKey, CacheEntry, ByteTracker>,
}

/// Process-local cache for decoded [`Partition`] values.
pub(crate) struct PartitionCache {
    cfg: PartitionCacheConfig,
    inner: Mutex<Inner>,
}

impl Drop for PartitionCache {
    fn drop(&mut self) {
        if !self.is_enabled() {
            return;
        }

        use crate::metrics::{SPFRESH_PARTITION_CACHE_BYTES, SPFRESH_PARTITION_CACHE_ENTRIES};

        let mut guard = match self.inner.lock() {
            Ok(guard) => guard,
            Err(poisoned) => poisoned.into_inner(),
        };
        let bytes = guard.lru.size();
        let entries = guard.lru.len();
        guard.lru.clear();

        if bytes > 0 {
            SPFRESH_PARTITION_CACHE_BYTES.add(-(bytes as i64));
        }
        if entries > 0 {
            SPFRESH_PARTITION_CACHE_ENTRIES.add(-(entries as i64));
        }
    }
}

impl PartitionCache {
    pub(crate) fn new(cfg: PartitionCacheConfig) -> Self {
        // Use sampled promotion to reduce overhead on hot paths.
        const SAMPLE_MASK: usize = 7;
        let max_bytes = cfg.max_bytes.max(1);
        Self {
            cfg,
            inner: Mutex::new(Inner {
                lru: LruCache::with_capacity_sample_and_trace(
                    max_bytes,
                    SAMPLE_MASK,
                    ByteTracker::default(),
                ),
            }),
        }
    }

    #[inline]
    pub(crate) fn is_enabled(&self) -> bool {
        self.cfg.enabled && self.cfg.max_bytes > 0
    }

    pub(crate) fn get(
        &self,
        partition_key: PartitionKey,
        exclude_leaf_vectors: bool,
        data_version: u64,
    ) -> Option<Arc<Partition>> {
        if !self.is_enabled() {
            return None;
        }

        let mut guard = self.inner.lock().unwrap();
        let (cached_exclude_leaf_vectors, cached_data_version) =
            match guard.lru.get_no_promote(&partition_key) {
                Some(entry) => (entry.exclude_leaf_vectors, entry.data_version),
                None => return None,
            };

        if cached_exclude_leaf_vectors != exclude_leaf_vectors
            || cached_data_version != data_version
        {
            // The cache is keyed only by partition_key, so mismatches mean the
            // cached entry is stale or the wrong shape for the current caller.
            self.remove_locked(&mut guard, &partition_key, true /* count_evict */);
            return None;
        }

        guard
            .lru
            .get(&partition_key)
            .map(|entry| entry.partition.clone())
    }

    pub(crate) fn insert(
        &self,
        partition_key: PartitionKey,
        exclude_leaf_vectors: bool,
        data_version: u64,
        partition: Arc<Partition>,
        estimated_bytes: usize,
    ) {
        if !self.is_enabled() {
            return;
        }
        let estimated_bytes = estimated_bytes.max(1);
        if estimated_bytes > self.cfg.max_bytes {
            // Avoid inserting entries larger than the full cache budget. This
            // prevents pathological behavior (evicting everything) inside the
            // generic LRU implementation.
            return;
        }

        let mut guard = self.inner.lock().unwrap();
        let before_bytes = guard.lru.size();
        let before_len = guard.lru.len();
        let existed = guard.lru.get_no_promote(&partition_key).is_some();

        guard.lru.insert(
            partition_key,
            CacheEntry {
                partition,
                exclude_leaf_vectors,
                data_version,
                weight_bytes: estimated_bytes,
            },
        );

        let after_bytes = guard.lru.size();
        let after_len = guard.lru.len();
        let evicted = if existed {
            before_len.saturating_sub(after_len)
        } else {
            before_len.saturating_add(1).saturating_sub(after_len)
        };

        self.update_metrics(before_bytes, after_bytes, before_len, after_len, evicted);
    }

    fn remove_locked(&self, guard: &mut Inner, key: &PartitionKey, count_evict: bool) {
        let before_bytes = guard.lru.size();
        let before_len = guard.lru.len();
        let removed = guard.lru.remove(key);
        let after_bytes = guard.lru.size();
        let after_len = guard.lru.len();

        if removed.is_some() {
            self.update_metrics(
                before_bytes,
                after_bytes,
                before_len,
                after_len,
                if count_evict { 1 } else { 0 },
            );
        }
    }

    fn update_metrics(
        &self,
        before_bytes: usize,
        after_bytes: usize,
        before_len: usize,
        after_len: usize,
        evicted: usize,
    ) {
        use crate::metrics::{
            SPFRESH_PARTITION_CACHE_BYTES, SPFRESH_PARTITION_CACHE_ENTRIES,
            SPFRESH_PARTITION_CACHE_EVICT_TOTAL,
        };

        if evicted > 0 {
            SPFRESH_PARTITION_CACHE_EVICT_TOTAL.inc_by(evicted as u64);
        }

        let delta_bytes = after_bytes as i64 - before_bytes as i64;
        if delta_bytes != 0 {
            SPFRESH_PARTITION_CACHE_BYTES.add(delta_bytes);
        }

        let delta_entries = after_len as i64 - before_len as i64;
        if delta_entries != 0 {
            SPFRESH_PARTITION_CACHE_ENTRIES.add(delta_entries);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        Vector,
        partition::Partition,
        partition_meta::{LEAF_LEVEL, PartitionMetadata},
    };

    fn make_partition() -> Arc<Partition> {
        Arc::new(Partition::new(
            PartitionMetadata::new_ready(LEAF_LEVEL, Vector::copy_from_f32(&[1.0])),
            Vec::new(),
            Vec::new(),
        ))
    }

    #[test]
    fn test_cache_eviction_by_weight() {
        let cache = PartitionCache::new(PartitionCacheConfig {
            enabled: true,
            max_bytes: 10,
        });

        let k1: PartitionKey = 1;
        let k2: PartitionKey = 2;

        cache.insert(k1, false, 1, make_partition(), 6);
        assert!(cache.get(k1, false, 1).is_some());
        cache.insert(k2, false, 1, make_partition(), 6);

        // Capacity is 10, so inserting k2 (6) after k1 (6) must evict k1.
        assert!(cache.get(k1, false, 1).is_none());
        assert!(cache.get(k2, false, 1).is_some());
    }
}
