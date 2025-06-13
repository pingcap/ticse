// Copyright 2025 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    sync::{Arc, RwLock, Weak},
    time::Instant,
};

use quick_cache::sync::Cache;

use crate::table::{file::File, vector_index::IndexData};

#[derive(Clone)]
pub(crate) struct CachedIndexData {
    pub(crate) index_data: Arc<IndexData>,
    pub(crate) file_weak_ref: Weak<dyn File>,
    pub(crate) cached_at: Instant,
}

#[derive(Clone)]
pub struct IndexDataWeighter;

impl quick_cache::Weighter<u64, CachedIndexData> for IndexDataWeighter {
    fn weight(&self, _key: &u64, val: &CachedIndexData) -> u64 {
        val.index_data.index_size() as u64
    }
}

#[derive(Clone)]
pub struct VectorIndexCache {
    cache: Arc<Cache<u64, CachedIndexData, IndexDataWeighter>>,
    cleanup_handle: Arc<RwLock<Option<tokio::task::JoinHandle<()>>>>,
    handle: tokio::runtime::Handle,
}

impl VectorIndexCache {
    pub fn new(size: u64, capacity: usize, handle: tokio::runtime::Handle) -> Self {
        let opts = quick_cache::OptionsBuilder::new()
            .shards(16)
            .weight_capacity(size)
            .estimated_items_capacity(capacity)
            .build()
            .unwrap();

        let cache = Cache::with_options(
            opts,
            IndexDataWeighter,
            quick_cache::DefaultHashBuilder::default(),
            quick_cache::sync::DefaultLifecycle::default(),
        );

        let cache_instance = Self {
            cache: Arc::new(cache),
            cleanup_handle: Arc::new(RwLock::new(None)),
            handle,
        };

        cache_instance.start_cleanup_task();
        cache_instance
    }

    pub fn get(&self, file_id: u64) -> Option<Arc<IndexData>> {
        if let Some(cached) = self.cache.get(&file_id) {
            if cached.file_weak_ref.upgrade().is_some() {
                debug!("vector index cache hit"; "file_id" => file_id);
                return Some(cached.index_data.clone());
            } else {
                debug!("vector index cache expired, removing"; "file_id" => file_id);
                self.cache.remove(&file_id);
            }
        }
        debug!("vector index cache miss"; "file_id" => file_id);
        None
    }

    pub fn insert(&self, file_id: u64, index_data: Arc<IndexData>, file_ref: Arc<dyn File>) {
        let cached = CachedIndexData {
            index_data,
            file_weak_ref: Arc::downgrade(&file_ref),
            cached_at: Instant::now(),
        };

        self.cache.insert(file_id, cached);
        info!("vector index cached"; "file_id" => file_id, "cache_weight" => self.cache.weight());
    }

    pub fn evict(&self, file_id: u64) {
        if self.cache.remove(&file_id).is_some() {
            info!("vector index cache evicted"; "file_id" => file_id);
        }
    }

    pub fn evict_batch(&self, file_ids: &[u64]) {
        for &file_id in file_ids {
            self.evict(file_id);
        }
    }

    fn start_cleanup_task(&self) {
        let cache = self.cache.clone();
        let cleanup_handle = self.cleanup_handle.clone();
        let handle = self.handle.spawn(async move {
            let mut interval = tokio::time::interval(tokio::time::Duration::from_secs(300));
            loop {
                interval.tick().await;
                Self::cleanup_invalid_entries(&cache).await;
            }
        });

        if let Ok(mut guard) = self.cleanup_handle.try_write() {
            *guard = Some(handle);
        }
    }

    async fn cleanup_invalid_entries(cache: &Cache<u64, CachedIndexData, IndexDataWeighter>) {
        let start_time = Instant::now();
        let mut removed_count = 0;
        let mut expired_count = 0;

        let mut to_remove: Vec<u64> = Vec::new();
        // Evict the files already been deleted or expired.
        for (file_id, value) in cache.iter() {
            // TTL 10 minutes
            let removed = value.file_weak_ref.upgrade().is_none();
            let expired = value.cached_at.elapsed() > tokio::time::Duration::from_secs(600);
            if removed || expired {
                to_remove.push(file_id);
                if removed {
                    removed_count += 1;
                }
                if expired {
                    expired_count += 1;
                }
            }
        }

        for file_id in &to_remove {
            cache.remove(file_id);
        }

        let cleanup_duration = start_time.elapsed();
        if !to_remove.is_empty() {
            info!(
                "vector index cache cleanup completed";
                "removed_count" => removed_count,
                "expired_count" => expired_count,
                "duration_ms" => cleanup_duration.as_millis(),
                "cache_len" => cache.len(),
                "cache_weight" => cache.weight()
            );
        }
    }

    pub async fn stop_cleanup_task(&self) {
        if let Ok(mut guard) = self.cleanup_handle.write() {
            if let Some(handle) = guard.take() {
                handle.abort();
            }
        }
    }
}

impl Drop for VectorIndexCache {
    fn drop(&mut self) {
        if let Ok(guard) = self.cleanup_handle.try_read() {
            if let Some(handle) = guard.as_ref() {
                handle.abort();
            }
        }
    }
}

pub struct VectorIndexCacheStats {
    pub expired: u64,
    pub evicted: u64,
}
