// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Process-local cache for decoded SPFresh partitions.
//!
//! The cache entry key is
//! `(keyspace_id, table_id, index_id, partition_key, exclude_leaf_vectors)`.
//! Each entry additionally stores `data_version` (from
//! `PartitionMetaItem::Hints`) as a cache-hit validation field. Callers must
//! supply the expected version; mismatches are treated as cache misses.

use std::{
    collections::VecDeque,
    sync::{
        Arc, Mutex, MutexGuard,
        atomic::{AtomicBool, Ordering},
    },
};

use dashmap::{DashMap, mapref::entry::Entry};

use crate::{
    cache_eviction::{QueueEvictAction, QueuesByLevel, evict_one_from_queue},
    index_manager::IndexKey,
    partition::Partition,
    partition_meta::{Level, PartitionKey},
};

/// Configuration for the process-local partition cache.
#[derive(Clone, Debug, Default)]
pub struct PartitionCacheConfig {
    /// Whether the cache is enabled.
    pub enabled: bool,
    /// Maximum total cached size in bytes (estimated).
    pub max_bytes: usize,
}

impl PartitionCacheConfig {
    /// Builds a cache config from an explicit byte budget.
    pub fn from_max_bytes(max_bytes: u64) -> Self {
        Self {
            enabled: max_bytes > 0,
            max_bytes: max_bytes.min(usize::MAX as u64) as usize,
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
struct PartitionCacheKey {
    index_key: IndexKey,
    partition_key: PartitionKey,
    exclude_leaf_vectors: bool,
}

impl PartitionCacheKey {
    fn new(index_key: IndexKey, partition_key: PartitionKey, exclude_leaf_vectors: bool) -> Self {
        Self {
            index_key,
            partition_key,
            exclude_leaf_vectors,
        }
    }
}

struct CacheEntry {
    partition: Arc<Partition>,
    data_version: u64,
    weight_bytes: usize,
    level: Level,
    referenced: AtomicBool,
}

impl CacheEntry {
    #[inline]
    fn new(
        partition: Arc<Partition>,
        data_version: u64,
        weight_bytes: usize,
        level: Level,
    ) -> Self {
        Self {
            partition,
            data_version,
            weight_bytes,
            level,
            referenced: AtomicBool::new(true),
        }
    }
}

#[derive(Default)]
struct EvictState {
    total_bytes: usize,
    total_entries: usize,
    queues_by_level: QueuesByLevel<PartitionCacheKey>,
}

impl EvictState {
    fn clear(&mut self) {
        self.total_bytes = 0;
        self.total_entries = 0;
        self.queues_by_level.clear();
    }
}

/// Process-local cache for decoded [`Partition`] values.
pub(crate) struct PartitionCache {
    cfg: PartitionCacheConfig,
    entries: DashMap<PartitionCacheKey, CacheEntry>,
    // Only cache writes and evictions serialize on this mutex. Cache hits stay
    // on the `DashMap` read path and only flip a per-entry reference bit.
    evict: Mutex<EvictState>,
}

impl Drop for PartitionCache {
    fn drop(&mut self) {
        if !self.is_enabled() {
            return;
        }

        use crate::metrics::{SPFRESH_PARTITION_CACHE_BYTES, SPFRESH_PARTITION_CACHE_ENTRIES};

        let mut state = self.lock_evict_state();
        let bytes = state.total_bytes;
        let entries = state.total_entries;
        self.entries.clear();
        state.clear();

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
        Self {
            cfg,
            entries: DashMap::new(),
            evict: Mutex::new(EvictState::default()),
        }
    }

    #[inline]
    pub(crate) fn is_enabled(&self) -> bool {
        self.cfg.enabled && self.cfg.max_bytes > 0
    }

    #[inline]
    pub(crate) fn contains(
        &self,
        index_key: IndexKey,
        partition_key: PartitionKey,
        exclude_leaf_vectors: bool,
    ) -> bool {
        if !self.is_enabled() {
            return false;
        }

        let cache_key = PartitionCacheKey::new(index_key, partition_key, exclude_leaf_vectors);
        self.entries.contains_key(&cache_key)
    }

    pub(crate) fn get(
        &self,
        index_key: IndexKey,
        partition_key: PartitionKey,
        exclude_leaf_vectors: bool,
        data_version: u64,
    ) -> Option<Arc<Partition>> {
        if !self.is_enabled() {
            return None;
        }

        let cache_key = PartitionCacheKey::new(index_key, partition_key, exclude_leaf_vectors);
        let entry = self.entries.get(&cache_key)?;
        let cached_data_version = entry.data_version;

        if cached_data_version < data_version {
            drop(entry);
            self.invalidate_stale_entry(cache_key, data_version);
            return None;
        }
        if cached_data_version != data_version {
            return None;
        }

        if !entry.referenced.load(Ordering::Relaxed) {
            entry.referenced.store(true, Ordering::Relaxed);
        }
        Some(entry.partition.clone())
    }

    pub(crate) fn get_unvalidated(
        &self,
        index_key: IndexKey,
        partition_key: PartitionKey,
        exclude_leaf_vectors: bool,
    ) -> Option<Arc<Partition>> {
        if !self.is_enabled() {
            return None;
        }

        let cache_key = PartitionCacheKey::new(index_key, partition_key, exclude_leaf_vectors);
        let entry = self.entries.get(&cache_key)?;

        if !entry.referenced.load(Ordering::Relaxed) {
            entry.referenced.store(true, Ordering::Relaxed);
        }
        Some(entry.partition.clone())
    }

    pub(crate) fn insert(
        &self,
        index_key: IndexKey,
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
            // Avoid inserting entries larger than the full cache budget.
            return;
        }

        let cache_key = PartitionCacheKey::new(index_key, partition_key, exclude_leaf_vectors);
        let level = partition.level();

        let mut state = self.lock_evict_state();
        let before_bytes = state.total_bytes;
        let before_entries = state.total_entries;

        match self.entries.entry(cache_key) {
            Entry::Occupied(mut occupied) => {
                let existing = occupied.get();
                if existing.data_version > data_version {
                    return;
                }

                let old_weight = existing.weight_bytes;
                let old_level = existing.level;
                let _old = occupied.insert(CacheEntry::new(
                    partition,
                    data_version,
                    estimated_bytes,
                    level,
                ));

                state.total_bytes = state
                    .total_bytes
                    .saturating_sub(old_weight)
                    .saturating_add(estimated_bytes);

                if old_level != level {
                    state
                        .queues_by_level
                        .queue_for_level(level)
                        .push_back(cache_key);
                }
            }
            Entry::Vacant(vacant) => {
                vacant.insert(CacheEntry::new(
                    partition,
                    data_version,
                    estimated_bytes,
                    level,
                ));
                state.total_bytes = state.total_bytes.saturating_add(estimated_bytes);
                state.total_entries = state.total_entries.saturating_add(1);
                state
                    .queues_by_level
                    .queue_for_level(level)
                    .push_back(cache_key);
            }
        }

        let mut evicted = 0;
        while state.total_bytes > self.cfg.max_bytes {
            if !self.evict_one_locked(&mut state) {
                break;
            }
            evicted += 1;
        }

        self.update_metrics(
            before_bytes,
            state.total_bytes,
            before_entries,
            state.total_entries,
            evicted,
        );
    }

    fn lock_evict_state(&self) -> MutexGuard<'_, EvictState> {
        match self.evict.lock() {
            Ok(guard) => guard,
            Err(poisoned) => poisoned.into_inner(),
        }
    }

    // Re-check staleness under the eviction lock so an older snapshot miss
    // never removes an entry that was already refreshed by a newer snapshot.
    fn invalidate_stale_entry(&self, cache_key: PartitionCacheKey, expected_data_version: u64) {
        let mut state = self.lock_evict_state();
        let before_bytes = state.total_bytes;
        let before_entries = state.total_entries;

        let removed_weight = match self.entries.entry(cache_key) {
            Entry::Occupied(occupied) if occupied.get().data_version < expected_data_version => {
                let weight = occupied.get().weight_bytes;
                let _ = occupied.remove_entry();
                Some(weight)
            }
            _ => None,
        };

        if let Some(weight) = removed_weight {
            state.total_bytes = state.total_bytes.saturating_sub(weight);
            state.total_entries = state.total_entries.saturating_sub(1);
            crate::metrics::SPFRESH_PARTITION_CACHE_INVALIDATE_TOTAL
                .with_label_values(&["stale_version"])
                .inc();
            self.update_metrics(
                before_bytes,
                state.total_bytes,
                before_entries,
                state.total_entries,
                0,
            );
        }
    }

    fn evict_one_locked(&self, state: &mut EvictState) -> bool {
        for (level, queue) in state.queues_by_level.iter_mut() {
            if Self::evict_from_queue(
                &self.entries,
                queue,
                level,
                &mut state.total_bytes,
                &mut state.total_entries,
            ) {
                return true;
            }
        }

        false
    }

    // Queue entries are intentionally approximate: stale keys, duplicates, and
    // entries whose level changed are cleaned up lazily on eviction.
    fn evict_from_queue(
        entries: &DashMap<PartitionCacheKey, CacheEntry>,
        queue: &mut VecDeque<PartitionCacheKey>,
        expected_level: Level,
        total_bytes: &mut usize,
        total_entries: &mut usize,
    ) -> bool {
        evict_one_from_queue(queue, |cache_key| {
            let occupied = match entries.entry(cache_key) {
                Entry::Occupied(occupied) => occupied,
                Entry::Vacant(_) => return QueueEvictAction::Skip,
            };

            let decision = {
                let entry = occupied.get();
                if entry.level != expected_level {
                    return QueueEvictAction::Skip;
                }
                if entry.referenced.swap(false, Ordering::Relaxed) {
                    return QueueEvictAction::Requeue;
                }
                entry.weight_bytes
            };

            let _ = occupied.remove_entry();
            *total_bytes = total_bytes.saturating_sub(decision);
            *total_entries = total_entries.saturating_sub(1);
            QueueEvictAction::Evicted
        })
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
    use std::{sync::Barrier, thread};

    use super::*;
    use crate::{
        Vector,
        partition::Partition,
        partition_meta::{LEAF_LEVEL, PartitionMetadata, SECOND_LEVEL},
    };

    fn make_partition(level: u32, value: f32) -> Arc<Partition> {
        Arc::new(Partition::new(
            PartitionMetadata::new_ready(level, Vector::copy_from_f32(&[value])),
            Vec::new(),
            Vec::new(),
        ))
    }

    fn make_leaf_partition() -> Arc<Partition> {
        make_partition(LEAF_LEVEL, 1.0)
    }

    fn make_non_leaf_partition() -> Arc<Partition> {
        make_partition(SECOND_LEVEL, 2.0)
    }

    fn make_high_level_partition() -> Arc<Partition> {
        make_partition(SECOND_LEVEL + 1, 3.0)
    }

    fn index_key(index_id: i64) -> IndexKey {
        IndexKey {
            keyspace_id: 1,
            table_id: 2,
            index_id,
        }
    }

    #[test]
    fn test_cache_eviction_by_weight() {
        let cache = PartitionCache::new(PartitionCacheConfig {
            enabled: true,
            max_bytes: 10,
        });

        let k1: PartitionKey = 1;
        let k2: PartitionKey = 2;

        cache.insert(index_key(3), k1, false, 1, make_leaf_partition(), 6);
        assert!(cache.get(index_key(3), k1, false, 1).is_some());
        cache.insert(index_key(3), k2, false, 1, make_leaf_partition(), 6);

        assert!(cache.get(index_key(3), k1, false, 1).is_none());
        assert!(cache.get(index_key(3), k2, false, 1).is_some());
    }

    #[test]
    fn test_partition_cache_config_keeps_explicit_max_bytes() {
        let cfg = PartitionCacheConfig::from_max_bytes(1234);

        assert!(cfg.enabled);
        assert_eq!(cfg.max_bytes, 1234);
    }

    #[test]
    fn test_cache_key_includes_index_identity() {
        let cache = PartitionCache::new(PartitionCacheConfig {
            enabled: true,
            max_bytes: 16,
        });
        let partition_key: PartitionKey = 7;

        cache.insert(
            index_key(3),
            partition_key,
            false,
            1,
            make_leaf_partition(),
            6,
        );
        cache.insert(
            index_key(4),
            partition_key,
            false,
            1,
            make_leaf_partition(),
            6,
        );

        assert!(cache.get(index_key(3), partition_key, false, 1).is_some());
        assert!(cache.get(index_key(4), partition_key, false, 1).is_some());
    }

    #[test]
    fn test_cache_key_includes_exclude_leaf_vectors() {
        let cache = PartitionCache::new(PartitionCacheConfig {
            enabled: true,
            max_bytes: 16,
        });
        let partition_key: PartitionKey = 7;

        cache.insert(
            index_key(3),
            partition_key,
            false,
            1,
            make_leaf_partition(),
            6,
        );
        cache.insert(
            index_key(3),
            partition_key,
            true,
            1,
            make_leaf_partition(),
            6,
        );

        assert!(cache.get(index_key(3), partition_key, false, 1).is_some());
        assert!(cache.get(index_key(3), partition_key, true, 1).is_some());
    }

    #[test]
    fn test_contains_matches_inserted_entry() {
        let cache = PartitionCache::new(PartitionCacheConfig {
            enabled: true,
            max_bytes: 16,
        });
        let partition_key: PartitionKey = 7;

        assert!(!cache.contains(index_key(3), partition_key, false));
        cache.insert(
            index_key(3),
            partition_key,
            false,
            1,
            make_leaf_partition(),
            6,
        );
        assert!(cache.contains(index_key(3), partition_key, false));
        assert!(
            !cache.contains(index_key(4), partition_key, false),
            "index identity must be part of the cache key"
        );
        assert!(
            !cache.contains(index_key(3), partition_key, true),
            "exclude_leaf_vectors must be part of the cache key"
        );
    }

    #[test]
    fn test_older_snapshot_miss_does_not_evict_newer_entry() {
        let cache = PartitionCache::new(PartitionCacheConfig {
            enabled: true,
            max_bytes: 16,
        });
        let partition_key: PartitionKey = 7;

        cache.insert(
            index_key(3),
            partition_key,
            false,
            2,
            make_leaf_partition(),
            6,
        );

        assert!(cache.get(index_key(3), partition_key, false, 1).is_none());
        assert!(cache.get(index_key(3), partition_key, false, 2).is_some());
    }

    #[test]
    fn test_get_unvalidated_ignores_data_version() {
        let cache = PartitionCache::new(PartitionCacheConfig {
            enabled: true,
            max_bytes: 16,
        });
        let partition_key: PartitionKey = 7;
        let partition = make_leaf_partition();

        cache.insert(index_key(3), partition_key, false, 2, partition.clone(), 6);

        assert!(cache.get(index_key(3), partition_key, false, 1).is_none());
        let found = cache
            .get_unvalidated(index_key(3), partition_key, false)
            .expect("expected cached partition");
        assert!(Arc::ptr_eq(&found, &partition));
    }

    #[test]
    fn test_newer_version_invalidates_stale_entry() {
        let cache = PartitionCache::new(PartitionCacheConfig {
            enabled: true,
            max_bytes: 16,
        });
        let partition_key: PartitionKey = 7;

        cache.insert(
            index_key(3),
            partition_key,
            false,
            1,
            make_leaf_partition(),
            6,
        );

        assert!(cache.get(index_key(3), partition_key, false, 2).is_none());
        assert!(cache.get(index_key(3), partition_key, false, 1).is_none());
    }

    #[test]
    fn test_older_insert_does_not_overwrite_newer_entry() {
        let cache = PartitionCache::new(PartitionCacheConfig {
            enabled: true,
            max_bytes: 16,
        });
        let partition_key: PartitionKey = 7;
        let newer = make_partition(LEAF_LEVEL, 10.0);

        cache.insert(index_key(3), partition_key, false, 2, newer.clone(), 6);
        cache.insert(
            index_key(3),
            partition_key,
            false,
            1,
            make_partition(LEAF_LEVEL, 20.0),
            6,
        );

        let found = cache
            .get(index_key(3), partition_key, false, 2)
            .expect("expected cached partition");
        assert!(Arc::ptr_eq(&found, &newer));
    }

    #[test]
    fn test_lower_level_churn_does_not_evict_higher_level() {
        let cache = PartitionCache::new(PartitionCacheConfig {
            enabled: true,
            max_bytes: 12,
        });
        let high_level_key: PartitionKey = 1;

        cache.insert(
            index_key(3),
            high_level_key,
            false,
            1,
            make_high_level_partition(),
            4,
        );
        cache.insert(index_key(3), 2, false, 1, make_leaf_partition(), 4);
        cache.insert(index_key(3), 3, false, 1, make_non_leaf_partition(), 4);
        cache.insert(index_key(3), 4, false, 1, make_leaf_partition(), 4);

        assert!(cache.get(index_key(3), high_level_key, false, 1).is_some());
    }

    #[test]
    fn test_level_change_skips_stale_queue_entry() {
        let cache = PartitionCache::new(PartitionCacheConfig {
            enabled: true,
            max_bytes: 12,
        });
        let partition_key: PartitionKey = 1;

        cache.insert(
            index_key(3),
            partition_key,
            false,
            1,
            make_leaf_partition(),
            4,
        );
        cache.insert(
            index_key(3),
            partition_key,
            false,
            2,
            make_non_leaf_partition(),
            4,
        );
        cache.insert(index_key(3), 2, false, 1, make_leaf_partition(), 4);
        cache.insert(index_key(3), 3, false, 1, make_leaf_partition(), 4);
        cache.insert(index_key(3), 4, false, 1, make_leaf_partition(), 4);

        assert!(cache.get(index_key(3), partition_key, false, 2).is_some());
    }

    #[test]
    fn test_concurrent_get_smoke() {
        let cache = Arc::new(PartitionCache::new(PartitionCacheConfig {
            enabled: true,
            max_bytes: 16,
        }));
        let partition_key: PartitionKey = 7;
        cache.insert(
            index_key(3),
            partition_key,
            false,
            1,
            make_non_leaf_partition(),
            6,
        );

        let threads = 8;
        let barrier = Arc::new(Barrier::new(threads));
        let mut handles = Vec::with_capacity(threads);
        for _ in 0..threads {
            let cache = cache.clone();
            let barrier = barrier.clone();
            handles.push(thread::spawn(move || {
                barrier.wait();
                for _ in 0..1_000 {
                    assert!(cache.get(index_key(3), partition_key, false, 1).is_some());
                }
            }));
        }

        for handle in handles {
            handle.join().expect("thread should finish cleanly");
        }
    }
}
