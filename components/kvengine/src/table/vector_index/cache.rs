// Copyright 2025 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    ops::Deref,
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc, RwLock,
    },
    time::Instant,
};

use quick_cache::{
    sync::{Cache, DefaultLifecycle},
    DefaultHashBuilder,
};
use tikv_util::config::ReadableSize;

use crate::{
    metrics::{ENGINE_VECTOR_INDEX_CACHE_HIT, ENGINE_VECTOR_INDEX_CACHE_MISS},
    table::{file::File, vector_index::IndexData},
};

#[derive(Clone)]
pub(crate) struct CachedIndexData {
    pub(crate) index_data: Arc<IndexData>,
    pub(crate) file_ref: Arc<dyn File>,
    pub(crate) cached_at: Instant,
}

#[derive(Clone)]
pub struct IndexDataWeighter;

impl quick_cache::Weighter<u64, CachedIndexData> for IndexDataWeighter {
    fn weight(&self, _key: &u64, val: &CachedIndexData) -> u64 {
        val.index_data.index_size() as u64 + 1
    }
}

#[derive(Clone)]
pub struct VectorIndexCache {
    core: Arc<VectorIndexCacheCore>,
}

impl Deref for VectorIndexCache {
    type Target = VectorIndexCacheCore;
    fn deref(&self) -> &Self::Target {
        &self.core
    }
}

#[derive(Clone)]
pub struct VectorIndexCacheCore {
    cache: Arc<Cache<u64, CachedIndexData, IndexDataWeighter, DefaultHashBuilder>>,
    cleanup_handle: Arc<RwLock<Option<tokio::task::JoinHandle<()>>>>,
    handle: tokio::runtime::Handle,
    stats: Arc<VectorIndexCacheStats>,
    config: VectorIndexConfig,
}

impl VectorIndexCache {
    pub fn new(config: VectorIndexConfig, handle: tokio::runtime::Handle) -> Self {
        info!("create vector index cache using config: {:?}", config);
        let opts = quick_cache::OptionsBuilder::new()
            .shards(config.cache_shards)
            .weight_capacity(config.cache_cap.0)
            .estimated_items_capacity(config.cache_size)
            .build()
            .unwrap();

        let cache = Cache::with_options(
            opts,
            IndexDataWeighter,
            DefaultHashBuilder::default(),
            DefaultLifecycle::default(),
        );

        let cache_instance = Self {
            core: Arc::new(VectorIndexCacheCore {
                cache: Arc::new(cache),
                cleanup_handle: Arc::new(RwLock::new(None)),
                handle,
                stats: Arc::new(VectorIndexCacheStats {
                    expired: AtomicU64::new(0),
                    evicted: AtomicU64::new(0),
                    cache_hit: AtomicU64::new(0),
                    cache_miss: AtomicU64::new(0),
                }),
                config,
            }),
        };

        cache_instance.start_cleanup_task();
        cache_instance
    }

    pub fn get(&self, file_id: u64) -> Option<Arc<IndexData>> {
        if let Some(cached) = self.cache.get(&file_id) {
            if Self::is_file_valid(&cached, self.config.cache_ttl) {
                debug!("vector index cache hit"; "file_id" => file_id);
                self.stats.cache_hit.fetch_add(1, Ordering::Relaxed);
                ENGINE_VECTOR_INDEX_CACHE_HIT.inc();
                return Some(cached.index_data.clone());
            } else {
                debug!("vector index cache expired, removing"; "file_id" => file_id);
                self.cache.remove(&file_id);
                self.stats.evicted.fetch_add(1, Ordering::Relaxed);
                ENGINE_VECTOR_INDEX_CACHE_MISS.inc();
                return None;
            }
        }
        debug!("vector index cache miss"; "file_id" => file_id);
        self.stats.cache_miss.fetch_add(1, Ordering::Relaxed);
        None
    }

    pub fn insert(&self, file_id: u64, index_data: Arc<IndexData>, file_ref: Arc<dyn File>) {
        let cached = CachedIndexData {
            index_data,
            file_ref,
            cached_at: Instant::now(),
        };

        self.cache.insert(file_id, cached);
    }

    pub fn evict(&self, file_id: u64) {
        if self.cache.remove(&file_id).is_some() {
            self.stats.evicted.fetch_add(1, Ordering::Relaxed);
        }
    }

    pub fn stats(&self) -> Arc<VectorIndexCacheStats> {
        self.stats.clone()
    }

    fn start_cleanup_task(&self) {
        let cache = self.cache.clone();
        let stats = self.stats.clone();
        let cache_ttl = self.config.cache_ttl;
        let interval = self.config.cache_cleanup_interval;
        let handle = self.handle.spawn(async move {
            let mut interval = tokio::time::interval(tokio::time::Duration::from_secs(interval));
            loop {
                interval.tick().await;
                Self::cleanup_invalid_entries(&cache, &stats, cache_ttl).await;
            }
        });

        if let Ok(mut guard) = self.cleanup_handle.try_write() {
            *guard = Some(handle);
        }
    }

    async fn cleanup_invalid_entries(
        cache: &Cache<u64, CachedIndexData, IndexDataWeighter>,
        stats: &VectorIndexCacheStats,
        cache_ttl: u64,
    ) {
        let start_time = Instant::now();
        let mut expired_count = 0;

        for (file_id, cached) in cache.iter() {
            let should_remove = !Self::is_file_valid(&cached, cache_ttl);
            if should_remove {
                cache.remove(&file_id);
                stats.expired.fetch_add(1, Ordering::Relaxed);
                expired_count += 1;
            }
        }

        let cleanup_duration = start_time.elapsed();
        if expired_count > 0 {
            info!(
                "vector index cache cleanup completed";
                "expired_count" => expired_count,
                "duration_ms" => cleanup_duration.as_millis(),
                "cache_len" => cache.len(),
                "cache_weight" => cache.weight()
            );
        }
    }

    fn is_file_valid(cached: &CachedIndexData, cache_ttl: u64) -> bool {
        if cached.file_ref.is_sync() {
            cached.cached_at.elapsed() < tokio::time::Duration::from_secs(cache_ttl)
        } else {
            Arc::strong_count(&cached.file_ref) > 1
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
    pub expired: AtomicU64,
    pub evicted: AtomicU64,
    pub cache_hit: AtomicU64,
    pub cache_miss: AtomicU64,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
#[serde(default)]
#[serde(rename_all = "kebab-case")]
pub struct VectorIndexConfig {
    pub cache_size: usize,
    pub cache_cap: ReadableSize,
    pub cache_shards: usize,
    pub cache_ttl: u64,
    pub cache_cleanup_interval: u64,
}

impl Default for VectorIndexConfig {
    fn default() -> Self {
        Self {
            cache_size: 1024,
            cache_cap: ReadableSize::gb(5),
            cache_shards: 4,
            cache_ttl: 300,
            cache_cleanup_interval: 60,
        }
    }
}
