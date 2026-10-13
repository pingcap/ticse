// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2026 PingCAP, Inc.

use std::{
    convert::TryFrom,
    sync::{Arc, Mutex},
    time::Duration,
};

use async_trait::async_trait;
use bytes::Bytes;
use quick_cache::{Weighter, sync::Cache};
use tikv_util::{
    memory::{MemoryQuota, OwnedAllocated},
    time::Instant,
};
use tokio::runtime::Runtime;

use super::{
    Dfs, FileType, GetObjectOptions, KVENGINE_CACHEFS_REQ_COUNTER_VEC,
    KVENGINE_CACHEFS_RESIDENT_BYTES, ListObjectContent, MultipartUploadPart, Options, Result,
    StorageClass, Tagging,
};

#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
struct CacheKey {
    file_id: u64,
    file_type: FileType,
}

enum ReadResult {
    Full(Bytes),
    Ranged(Bytes),
}

#[derive(Clone, Copy)]
struct CacheWeighter;

impl Weighter<CacheKey, Bytes> for CacheWeighter {
    fn weight(&self, _key: &CacheKey, value: &Bytes) -> u64 {
        std::mem::size_of::<CacheKey>() as u64 + value.len() as u64
    }
}

/// A bounded, process-local whole-object cache layered over a DFS.
///
/// Cache residents, downloads and evicted-but-referenced files share one byte
/// quota. The reservation belongs to the backing `Bytes`, not to a request.
/// `quick_cache` coalesces concurrent misses by file id and type. Partial reads
/// of oversized objects bypass the whole-object cache.
pub struct CacheFs {
    inner: Arc<dyn Dfs>,
    cache: Cache<CacheKey, Bytes, CacheWeighter>,
    capacity: u64,
    memory_quota: Arc<MemoryQuota>,
    quota_timeout: Duration,
    eviction_lock: Mutex<()>,
}

// A partial miss may abandon a full-object response at its headers and issue
// a range GET. No full-file buffer or quota is acquired for that response.
struct CacheLoadQuota<'a> {
    cache: &'a CacheFs,
    partial: bool,
}

#[async_trait]
impl super::FileQuota for CacheLoadQuota<'_> {
    fn memory_quota(&self) -> &Arc<MemoryQuota> {
        &self.cache.memory_quota
    }
    async fn reserve(&self, size: usize) -> Result<OwnedAllocated> {
        if self.partial && size as u64 > self.cache.full_read_limit() {
            return Err(super::Error::FullFileReadTooLarge {
                file_size: size as u64,
            });
        }
        self.cache.reserve_bytes(size).await
    }
}

#[async_trait]
impl super::FileQuota for CacheFs {
    fn memory_quota(&self) -> &Arc<MemoryQuota> {
        &self.memory_quota
    }
    async fn reserve(&self, size: usize) -> Result<OwnedAllocated> {
        self.reserve_bytes(size).await
    }
}

impl CacheFs {
    /// Creates a cache with a byte-weighted resident capacity.
    pub fn new(
        capacity: u64,
        inner: Arc<dyn Dfs>,
        memory_quota: Arc<MemoryQuota>,
        quota_timeout: Duration,
    ) -> Result<Self> {
        if capacity == 0 || memory_quota.capacity() == 0 {
            return Err(super::Error::Other(
                "cachefs capacity and file quota must be greater than zero".to_string(),
            ));
        }
        let estimated_items = usize::try_from(capacity / (1024 * 1024))
            .unwrap_or(usize::MAX)
            .max(1);
        let cache = Cache::with_options(
            quick_cache::OptionsBuilder::new()
                .weight_capacity(capacity)
                .estimated_items_capacity(estimated_items)
                .build()
                .map_err(|err| super::Error::Other(format!("build cachefs cache: {err}")))?,
            CacheWeighter,
            quick_cache::DefaultHashBuilder::default(),
            quick_cache::sync::DefaultLifecycle::default(),
        );
        Ok(Self {
            inner,
            cache,
            capacity,
            memory_quota,
            quota_timeout,
            eviction_lock: Mutex::new(()),
        })
    }

    fn update_resident_metric(&self) {
        // `quick_cache` maintains the aggregate weight per shard. Reading it
        // avoids walking every resident object on each insert/remove.
        KVENGINE_CACHEFS_RESIDENT_BYTES.set(self.cache.weight() as i64);
    }

    async fn read_full(
        &self,
        key: CacheKey,
        opts: Options,
        size_hint: Option<u64>,
    ) -> Result<ReadResult> {
        match self.cache.get_value_or_guard_async(&key).await {
            Ok(value) => {
                KVENGINE_CACHEFS_REQ_COUNTER_VEC
                    .with_label_values(&["hit"])
                    .inc();
                Ok(ReadResult::Full(value))
            }
            Err(guard) => {
                KVENGINE_CACHEFS_REQ_COUNTER_VEC
                    .with_label_values(&["miss"])
                    .inc();
                let full_opts = Options {
                    start_off: 0,
                    end_off: None,
                    ..opts
                };
                let partial = opts.start_off != 0 || opts.end_off.is_some();
                if partial && size_hint.is_some_and(|size| size > self.full_read_limit()) {
                    return self
                        .read_range(key, opts, None)
                        .await
                        .map(ReadResult::Ranged);
                }
                let admission = CacheLoadQuota {
                    cache: self,
                    partial,
                };
                let value = match self
                    .inner
                    .read_file_with_quota(key.file_id, size_hint, full_opts, &admission)
                    .await
                {
                    Ok(value) => value,
                    Err(super::Error::FullFileReadTooLarge { .. }) if partial => {
                        return self
                            .read_range(key, opts, None)
                            .await
                            .map(ReadResult::Ranged);
                    }
                    Err(err) => return Err(err),
                };
                let _ = guard.insert(value.clone());
                self.update_resident_metric();
                Ok(ReadResult::Full(value))
            }
        }
    }

    async fn read_cached(
        &self,
        key: CacheKey,
        opts: Options,
        size_hint: Option<u64>,
        share_range: bool,
    ) -> Result<Bytes> {
        match self.read_full(key, opts, size_hint).await? {
            ReadResult::Full(value) => {
                let range = Self::range(value.len() as u64, opts)?;
                if share_range || range.len() == value.len() {
                    return Ok(value.slice(range));
                }
                // IA metadata caches account for the small range, not the full
                // object. Copy there to avoid pinning whole files indefinitely.
                if let Some(quota) = self.try_reserve_bytes(range.len()) {
                    let bytes = Bytes::copy_from_slice(&value[range]);
                    return Ok(Bytes::from_owner(super::FileWithQuota {
                        bytes,
                        _quota: quota,
                    }));
                }
                // Do not wait while holding a full file needed to make space
                // for this copy. A range GET can proceed after resident eviction.
                let size = range.len();
                drop(value);
                self.read_range(key, opts, Some(size)).await
            }
            ReadResult::Ranged(value) => Ok(value),
        }
    }

    fn full_read_limit(&self) -> u64 {
        self.capacity.min(self.memory_quota.capacity() as u64)
    }

    async fn read_range(&self, key: CacheKey, opts: Options, size: Option<usize>) -> Result<Bytes> {
        let bytes = self
            .inner
            .read_file_with_quota(key.file_id, None, opts, self)
            .await?;
        if size.is_some_and(|size| bytes.len() != size) {
            return Err(super::Error::Io(
                "cachefs range response length mismatch".into(),
            ));
        }
        Ok(bytes)
    }

    fn try_reserve_bytes(&self, size: usize) -> Option<OwnedAllocated> {
        let mut guard = OwnedAllocated::new(self.memory_quota.clone());
        if guard.alloc(size).is_ok() {
            return Some(guard);
        }
        if size > self.memory_quota.capacity() {
            return None;
        }
        // Insertion cannot make space while downloads wait for resident memory.
        // Evict through QuickCache's policy, serializing capacity changes. Limit
        // each attempt so concurrent insertions cannot keep this lock forever.
        // Resizing also trims QuickCache's nonresident eviction history.
        let _lock = self.eviction_lock.lock().unwrap();
        if guard.alloc(size).is_ok() {
            return Some(guard);
        }
        let weight = self.cache.weight();
        if weight == 0 {
            return None;
        }
        let needed = self
            .memory_quota
            .in_use()
            .saturating_add(size)
            .saturating_sub(self.memory_quota.capacity());
        self.cache
            .set_capacity(weight.saturating_sub(needed as u64));
        if self.cache.weight() >= weight {
            // Per-shard capacity rounding may prevent a small reduction.
            self.cache.set_capacity(weight / 2);
        }
        self.cache.set_capacity(self.capacity);
        self.update_resident_metric();
        // Eviction does not release reservations still held by readers.
        guard.alloc(size).ok().map(|()| guard)
    }

    async fn reserve_bytes(&self, size: usize) -> Result<OwnedAllocated> {
        let start = Instant::now_coarse();
        let mut prev = Duration::ZERO;
        loop {
            if let Some(guard) = self.try_reserve_bytes(size) {
                super::STRICT_FILE_MEMORY_QUOTA_WAIT_SECONDS
                    .observe(start.saturating_elapsed_secs());
                return Ok(guard);
            }
            let elapsed = start.saturating_elapsed();
            let remaining = self.quota_timeout.saturating_sub(elapsed);
            if size > self.memory_quota.capacity() || remaining.is_zero() {
                super::STRICT_FILE_MEMORY_QUOTA_WAIT_TIMEOUT.inc();
                super::STRICT_FILE_MEMORY_QUOTA_WAIT_SECONDS.observe(elapsed.as_secs_f64());
                return Err(super::Error::MemoryQuotaWaitTimeout {
                    requested_size: size as u64,
                    waited_ms: elapsed.as_millis() as u64,
                });
            }
            let sleep = super::next_quota_backoff(prev, remaining);
            tokio::time::sleep(sleep).await;
            prev = sleep;
        }
    }

    fn range(object_size: u64, opts: Options) -> Result<std::ops::Range<usize>> {
        let start = usize::try_from(opts.start_off)
            .map_err(|_| super::Error::Io("cachefs range start overflows usize".to_string()))?;
        let end = usize::try_from(opts.end_off.unwrap_or(object_size))
            .map_err(|_| super::Error::Io("cachefs range end overflows usize".to_string()))?;
        if start > end || end as u64 > object_size {
            return Err(super::Error::Io(format!(
                "cachefs range [{start}, {end}) exceeds object length {object_size}"
            )));
        }
        Ok(start..end)
    }
}

#[async_trait]
impl Dfs for CacheFs {
    async fn exists(&self, file_id: u64, opts: Options) -> Result<bool> {
        self.inner.exists(file_id, opts).await
    }

    async fn size(&self, file_id: u64, opts: Options) -> Result<u64> {
        self.inner.size(file_id, opts).await
    }

    async fn read_file(&self, file_id: u64, opts: Options) -> Result<Bytes> {
        let key = CacheKey {
            file_id,
            file_type: opts.file_type,
        };
        self.read_cached(key, opts, None, false).await
    }

    async fn read_file_with_size_hint(
        &self,
        file_id: u64,
        _file_size: u64,
        opts: Options,
    ) -> Result<Bytes> {
        let key = CacheKey {
            file_id,
            file_type: opts.file_type,
        };
        self.read_cached(key, opts, None, false).await
    }

    async fn read_file_with_quota(
        &self,
        file_id: u64,
        file_size: Option<u64>,
        opts: Options,
        quota: &dyn super::FileQuota,
    ) -> Result<Bytes> {
        // A worker installs one shared file budget. Using another budget here
        // would make shared hits disappear from the caller's accounting.
        if !Arc::ptr_eq(quota.memory_quota(), &self.memory_quota) {
            return Err(super::Error::Other(
                "cachefs file quota differs from caller quota".to_string(),
            ));
        }
        let key = CacheKey {
            file_id,
            file_type: opts.file_type,
        };
        self.read_cached(key, opts, file_size, true).await
    }

    async fn create(&self, file_id: u64, data: Bytes, opts: Options) -> Result<()> {
        self.inner.create(file_id, data, opts).await
    }

    async fn remove(&self, file_id: u64, file_len: Option<u64>, opts: Options) {
        self.cache.remove(&CacheKey {
            file_id,
            file_type: opts.file_type,
        });
        self.update_resident_metric();
        self.inner.remove(file_id, file_len, opts).await;
    }

    async fn permanently_remove(&self, file_id: u64, opts: Options) -> Result<()> {
        self.cache.remove(&CacheKey {
            file_id,
            file_type: opts.file_type,
        });
        self.update_resident_metric();
        self.inner.permanently_remove(file_id, opts).await
    }

    fn get_runtime(&self) -> &Runtime {
        self.inner.get_runtime()
    }

    fn get_prefix(&self) -> String {
        self.inner.get_prefix()
    }

    fn get_storage_name(&self) -> String {
        self.inner.get_storage_name()
    }

    async fn raw_copy_object(
        &self,
        source_key: &str,
        target_key: &str,
        target_tagging: Option<&Tagging>,
        target_storage_class: Option<&str>,
    ) -> Result<()> {
        self.inner
            .raw_copy_object(source_key, target_key, target_tagging, target_storage_class)
            .await
    }

    async fn list(
        &self,
        start_after: &str,
        prefix: Option<&str>,
        max_keys: Option<u32>,
    ) -> Result<(Vec<ListObjectContent>, bool, Option<String>)> {
        self.inner.list(start_after, prefix, max_keys).await
    }

    async fn get_object(
        &self,
        key: String,
        file_name: String,
        opts: GetObjectOptions,
    ) -> Result<Bytes> {
        self.inner.get_object(key, file_name, opts).await
    }

    async fn get_object_to_path(
        &self,
        key: String,
        file_name: String,
        opts: GetObjectOptions,
        path: &std::path::Path,
    ) -> Result<u64> {
        self.inner
            .get_object_to_path(key, file_name, opts, path)
            .await
    }

    async fn put_object(&self, key: String, data: Bytes, file_name: String) -> Result<()> {
        self.inner.put_object(key, data, file_name).await
    }

    async fn put_object_with_storage_class(
        &self,
        key: String,
        data: Bytes,
        file_name: String,
        storage_class: StorageClass,
    ) -> Result<()> {
        self.inner
            .put_object_with_storage_class(key, data, file_name, storage_class)
            .await
    }

    async fn exist(&self, key: String, file_name: String) -> Result<bool> {
        self.inner.exist(key, file_name).await
    }

    async fn retain_file(&self, file_key: &str) -> Result<()> {
        self.inner.retain_file(file_key).await
    }

    async fn delete_object(&self, key: String, file_name: String) -> Result<()> {
        self.inner.delete_object(key, file_name).await
    }

    async fn object_size(&self, key: String, file_name: String) -> Result<u64> {
        self.inner.object_size(key, file_name).await
    }

    async fn list_folders(&self, prefix: &str, delimiter: Option<&str>) -> Result<Vec<String>> {
        self.inner.list_folders(prefix, delimiter).await
    }

    async fn is_removed(&self, file_key: &str) -> Result<bool> {
        self.inner.is_removed(file_key).await
    }

    fn list_objects(
        &self,
        start_after: &str,
        prefix: Option<&str>,
        max_keys: Option<u32>,
    ) -> std::result::Result<(Vec<ListObjectContent>, Option<String>), String> {
        self.inner.list_objects(start_after, prefix, max_keys)
    }

    fn put_objects(&self, objects: Vec<(String, Bytes)>) -> std::result::Result<(), String> {
        self.inner.put_objects(objects)
    }

    async fn begin_upload(&self, key: &str) -> std::result::Result<String, String> {
        self.inner.begin_upload(key).await
    }

    async fn upload_part(
        &self,
        key: &str,
        upload_id: &str,
        part_number: u64,
        data: Bytes,
    ) -> std::result::Result<MultipartUploadPart, String> {
        self.inner
            .upload_part(key, upload_id, part_number, data)
            .await
    }

    async fn complete_multipart_upload(
        &self,
        key: &str,
        upload_id: &str,
        parts: Vec<MultipartUploadPart>,
    ) -> std::result::Result<(), String> {
        self.inner
            .complete_multipart_upload(key, upload_id, parts)
            .await
    }

    async fn abort_multipart_upload(
        &self,
        key: &str,
        upload_id: &str,
    ) -> std::result::Result<(), String> {
        self.inner.abort_multipart_upload(key, upload_id).await
    }
}

#[cfg(test)]
mod tests {
    use std::{
        sync::{
            Arc, Mutex,
            atomic::{AtomicUsize, Ordering},
        },
        time::Duration,
    };

    use super::*;
    use crate::dfs::InMemFs;

    #[test]
    fn test_range_reads_cache_the_full_object() {
        let inner = Arc::new(InMemFs::new());
        let runtime = inner.get_runtime().handle().clone();
        runtime.block_on(async {
            inner
                .create(7, Bytes::from_static(b"0123456789"), Options::default())
                .await
                .unwrap();
            let cache = CacheFs::new(
                1024,
                inner.clone(),
                Arc::new(MemoryQuota::new(4096)),
                Duration::from_millis(100),
            )
            .unwrap();
            let range = cache
                .read_file(7, Options::default().with_start_off(2).with_end_off(5))
                .await
                .unwrap();
            assert_eq!(&range[..], b"234");
            let full = cache.read_file(7, Options::default()).await.unwrap();
            assert_eq!(&full[..], b"0123456789");
            assert_eq!(cache.cache.iter().count(), 1);
        });
    }

    #[test]
    fn test_full_reads_share_the_cached_object() {
        let inner = Arc::new(InMemFs::new());
        let runtime = inner.get_runtime().handle().clone();
        runtime.block_on(async {
            inner
                .create(7, Bytes::from_static(b"0123456789"), Options::default())
                .await
                .unwrap();
            let cache = CacheFs::new(
                1024,
                inner.clone(),
                Arc::new(MemoryQuota::new(4096)),
                Duration::from_millis(100),
            )
            .unwrap();
            let first = cache.read_file(7, Options::default()).await.unwrap();
            let second = cache.read_file(7, Options::default()).await.unwrap();
            assert_eq!(first.as_ptr(), second.as_ptr());
        });
    }

    #[test]
    fn test_oversized_range_bypasses_whole_object_cache() {
        let inner = Arc::new(InMemFs::new());
        let runtime = inner.get_runtime().handle().clone();
        runtime.block_on(async {
            inner
                .create(7, Bytes::from_static(b"0123456789"), Options::default())
                .await
                .unwrap();
            let cache = CacheFs::new(
                4,
                inner.clone(),
                Arc::new(MemoryQuota::new(16)),
                Duration::from_millis(100),
            )
            .unwrap();
            let range = cache
                .read_file(7, Options::default().with_start_off(2).with_end_off(5))
                .await
                .unwrap();
            assert_eq!(&range[..], b"234");
            assert!(cache.cache.is_empty());
        });
    }

    struct CountingFs {
        inner: InMemFs,
        reads: Arc<AtomicUsize>,
        sizes: Arc<AtomicUsize>,
        storage_class: Arc<Mutex<Option<StorageClass>>>,
    }
    #[async_trait]
    impl Dfs for CountingFs {
        async fn exists(&self, id: u64, opts: Options) -> Result<bool> {
            self.inner.exists(id, opts).await
        }
        async fn size(&self, id: u64, opts: Options) -> Result<u64> {
            self.sizes.fetch_add(1, Ordering::SeqCst);
            self.inner.size(id, opts).await
        }
        async fn read_file(&self, id: u64, opts: Options) -> Result<Bytes> {
            self.reads.fetch_add(1, Ordering::SeqCst);
            tokio::time::sleep(Duration::from_millis(10)).await;
            self.inner.read_file(id, opts).await
        }
        async fn create(&self, id: u64, data: Bytes, opts: Options) -> Result<()> {
            self.inner.create(id, data, opts).await
        }
        async fn remove(&self, id: u64, len: Option<u64>, opts: Options) {
            self.inner.remove(id, len, opts).await
        }
        async fn permanently_remove(&self, id: u64, opts: Options) -> Result<()> {
            self.inner.permanently_remove(id, opts).await
        }
        async fn put_object_with_storage_class(
            &self,
            _key: String,
            _data: Bytes,
            _file_name: String,
            storage_class: StorageClass,
        ) -> Result<()> {
            *self.storage_class.lock().unwrap() = Some(storage_class);
            Ok(())
        }
        fn get_runtime(&self) -> &Runtime {
            self.inner.get_runtime()
        }
        fn get_prefix(&self) -> String {
            self.inner.get_prefix()
        }
    }

    #[test]
    fn test_shared_file_quota_survives_eviction_until_last_slice_drops() {
        let inner = Arc::new(InMemFs::new());
        let runtime = inner.get_runtime().handle().clone();
        runtime.block_on(async {
            inner
                .create(1, Bytes::from(vec![1; 32]), Options::default())
                .await
                .unwrap();
            let quota = Arc::new(MemoryQuota::new(32));
            let timeout = Duration::from_millis(30);
            let cache = CacheFs::new(128, inner.clone(), quota.clone(), timeout).unwrap();
            let first = cache
                .read_file_with_quota(
                    1,
                    Some(32),
                    Options::default(),
                    &crate::dfs::FileMemoryQuota::new(quota.clone(), timeout),
                )
                .await
                .unwrap();
            let second = cache
                .read_file_with_quota(
                    1,
                    Some(32),
                    Options::default(),
                    &crate::dfs::FileMemoryQuota::new(quota.clone(), timeout),
                )
                .await
                .unwrap();
            let slice = cache
                .read_file_with_quota(
                    1,
                    Some(32),
                    Options::default().with_start_off(2).with_end_off(5),
                    &crate::dfs::FileMemoryQuota::new(quota.clone(), timeout),
                )
                .await
                .unwrap();
            assert_eq!(first.as_ptr(), second.as_ptr());
            assert_eq!(slice.as_ptr(), first[2..].as_ptr());
            assert_eq!(quota.in_use(), 32);
            cache.cache.clear();
            drop(first);
            drop(second);
            assert_eq!(quota.in_use(), 32);
            drop(slice);
            assert_eq!(quota.in_use(), 0);
        });
    }

    #[test]
    fn test_quota_pressure_evicts_residents_but_preserves_pinned_charges() {
        let inner = Arc::new(InMemFs::new());
        let runtime = inner.get_runtime().handle().clone();
        runtime.block_on(async {
            for id in 1..=3 {
                inner
                    .create(id, Bytes::from(vec![id as u8; 32]), Options::default())
                    .await
                    .unwrap();
            }
            let quota = Arc::new(MemoryQuota::new(32));
            let cache =
                CacheFs::new(128, inner.clone(), quota.clone(), Duration::from_millis(30)).unwrap();
            drop(cache.read_file(1, Options::default()).await.unwrap());
            assert_eq!(quota.in_use(), 32);
            // No spare download capacity: making room must happen before GET.
            let pinned = cache.read_file(2, Options::default()).await.unwrap();
            assert_eq!(quota.in_use(), 32);
            assert_eq!(pinned[0], 2);
            let err = cache.read_file(3, Options::default()).await.unwrap_err();
            assert!(matches!(
                err,
                super::super::Error::MemoryQuotaWaitTimeout { .. }
            ));
            assert_eq!(quota.in_use(), 32);
            drop(pinned);
            assert_eq!(quota.in_use(), 0);
            assert_eq!(cache.read_file(3, Options::default()).await.unwrap()[0], 3);
        });
    }

    #[test]
    fn test_ia_range_copy_does_not_pin_full_file() {
        let inner = Arc::new(InMemFs::new());
        let runtime = inner.get_runtime().handle().clone();
        runtime.block_on(async {
            inner
                .create(1, Bytes::from(vec![1; 32]), Options::default())
                .await
                .unwrap();
            let quota = Arc::new(MemoryQuota::new(64));
            let cache =
                CacheFs::new(128, inner.clone(), quota.clone(), Duration::from_millis(30)).unwrap();
            let slice = cache
                .read_file(1, Options::default().with_start_off(2).with_end_off(5))
                .await
                .unwrap();
            assert_eq!(quota.in_use(), 35);
            cache.cache.clear();
            assert_eq!(quota.in_use(), 3);
            drop(slice);
            assert_eq!(quota.in_use(), 0);
        });
    }

    #[test]
    fn test_ia_range_copy_progresses_without_full_file_headroom() {
        let inner = Arc::new(InMemFs::new());
        let runtime = inner.get_runtime().handle().clone();
        runtime.block_on(async {
            inner
                .create(1, Bytes::from(vec![1; 32]), Options::default())
                .await
                .unwrap();
            let quota = Arc::new(MemoryQuota::new(32));
            let cache = CacheFs::new(
                128,
                inner.clone(),
                quota.clone(),
                Duration::from_millis(100),
            )
            .unwrap();
            let slice = cache
                .read_file(1, Options::default().with_start_off(2).with_end_off(5))
                .await
                .unwrap();
            assert_eq!(&slice[..], &[1; 3]);
            assert_eq!(quota.in_use(), 3);
            assert!(cache.cache.is_empty());
            drop(slice);
            assert_eq!(quota.in_use(), 0);
        });
    }

    #[test]
    fn test_concurrent_distinct_files_make_progress_under_quota_pressure() {
        let inner = Arc::new(InMemFs::new());
        let runtime = inner.get_runtime().handle().clone();
        runtime.block_on(async {
            for id in 1..=16 {
                inner
                    .create(id, Bytes::from(vec![id as u8; 32]), Options::default())
                    .await
                    .unwrap();
            }
            let quota = Arc::new(MemoryQuota::new(64));
            let cache = Arc::new(
                CacheFs::new(128, inner.clone(), quota.clone(), Duration::from_secs(2)).unwrap(),
            );
            let reads = (1..=16).map(|id| {
                let cache = cache.clone();
                tokio::spawn(async move {
                    let bytes = cache.read_file(id, Options::default()).await.unwrap();
                    assert_eq!(bytes[0], id as u8);
                    tokio::task::yield_now().await;
                    drop(bytes);
                })
            });
            for result in futures::future::join_all(reads).await {
                result.unwrap();
            }
            assert!(quota.in_use() <= 64);
            cache.cache.clear();
            assert_eq!(quota.in_use(), 0);
        });
    }

    #[test]
    fn test_failed_cancelled_and_oversized_loads_release_quota() {
        let inner = Arc::new(CountingFs {
            inner: InMemFs::new(),
            reads: Arc::new(AtomicUsize::new(0)),
            sizes: Arc::new(AtomicUsize::new(0)),
            storage_class: Arc::new(Mutex::new(None)),
        });
        let runtime = inner.get_runtime().handle().clone();
        runtime.block_on(async {
            inner
                .create(1, Bytes::from(vec![1; 16]), Options::default())
                .await
                .unwrap();
            inner
                .create(2, Bytes::from(vec![2; 128]), Options::default())
                .await
                .unwrap();
            let quota = Arc::new(MemoryQuota::new(32));
            let timeout = Duration::from_millis(30);
            let cache = CacheFs::new(256, inner.clone(), quota.clone(), timeout).unwrap();
            let admission = crate::dfs::FileMemoryQuota::new(quota.clone(), timeout);
            let mut read =
                Box::pin(cache.read_file_with_quota(1, Some(16), Options::default(), &admission));
            assert!(futures::poll!(&mut read).is_pending());
            assert_eq!(quota.in_use(), 16);
            drop(read);
            assert_eq!(quota.in_use(), 0);
            // Cancellation must also release the single-flight placeholder.
            let (first, second) = tokio::join!(
                cache.read_file_with_quota(1, Some(16), Options::default(), &admission),
                cache.read_file_with_quota(1, Some(16), Options::default(), &admission),
            );
            let first = first.unwrap();
            let second = second.unwrap();
            assert_eq!(first.as_ptr(), second.as_ptr());
            assert_eq!(quota.in_use(), 16);
            assert_eq!(inner.reads.load(Ordering::SeqCst), 2);
            drop((first, second));
            cache.cache.clear();
            cache
                .read_file_with_quota(999, Some(16), Options::default(), &admission)
                .await
                .unwrap_err();
            assert_eq!(quota.in_use(), 0);
            cache
                .read_file_with_quota(1, Some(8), Options::default(), &admission)
                .await
                .unwrap_err();
            assert_eq!(quota.in_use(), 0);
            let reads = inner.reads.load(Ordering::SeqCst);
            cache
                .read_file_with_quota(2, Some(128), Options::default(), &admission)
                .await
                .unwrap_err();
            assert_eq!(inner.reads.load(Ordering::SeqCst), reads);
            assert_eq!(quota.in_use(), 0);
            let slice = cache
                .read_file_with_quota(
                    2,
                    Some(128),
                    Options::default().with_start_off(4).with_end_off(12),
                    &admission,
                )
                .await
                .unwrap();
            assert_eq!(slice.len(), 8);
            assert_eq!(quota.in_use(), 8);
            drop(slice);
            assert_eq!(quota.in_use(), 0);
        });
    }

    #[test]
    fn test_data_section_hint_resolves_full_size_only_on_cache_miss() {
        let inner = Arc::new(CountingFs {
            inner: InMemFs::new(),
            reads: Arc::new(AtomicUsize::new(0)),
            sizes: Arc::new(AtomicUsize::new(0)),
            storage_class: Arc::new(Mutex::new(None)),
        });
        let runtime = inner.get_runtime().handle().clone();
        runtime.block_on(async {
            inner
                .create(1, Bytes::from(vec![1; 32]), Options::default())
                .await
                .unwrap();
            let quota = Arc::new(MemoryQuota::new(32));
            let timeout = Duration::from_millis(30);
            let cache = CacheFs::new(128, inner.clone(), quota.clone(), timeout).unwrap();
            let first = cache
                .read_file_with_size_hint(1, 24, Options::default())
                .await
                .unwrap();
            let warm = cache
                .read_file_with_quota(
                    1,
                    None,
                    Options::default(),
                    &crate::dfs::FileMemoryQuota::new(quota.clone(), timeout),
                )
                .await
                .unwrap();
            assert_eq!(first.len(), 32);
            assert_eq!(first.as_ptr(), warm.as_ptr());
            assert_eq!(quota.in_use(), 32);
            assert_eq!(inner.reads.load(Ordering::SeqCst), 1);
            assert_eq!(inner.sizes.load(Ordering::SeqCst), 1);
            let small_quota = Arc::new(MemoryQuota::new(24));
            let small_cache =
                CacheFs::new(128, inner.clone(), small_quota.clone(), timeout).unwrap();
            let err = small_cache
                .read_file_with_quota(
                    1,
                    None,
                    Options::default(),
                    &crate::dfs::FileMemoryQuota::new(small_quota.clone(), timeout),
                )
                .await
                .unwrap_err();
            assert!(matches!(
                err,
                super::super::Error::MemoryQuotaWaitTimeout {
                    requested_size: 32,
                    ..
                }
            ));
            assert_eq!(inner.reads.load(Ordering::SeqCst), 1);
            assert_eq!(small_quota.in_use(), 0);
        });
    }

    #[test]
    fn test_cache_eviction_and_single_flight() {
        let inner = Arc::new(CountingFs {
            inner: InMemFs::new(),
            reads: Arc::new(AtomicUsize::new(0)),
            sizes: Arc::new(AtomicUsize::new(0)),
            storage_class: Arc::new(Mutex::new(None)),
        });
        let runtime = inner.get_runtime().handle().clone();
        runtime.block_on(async {
            inner
                .create(1, Bytes::from(vec![1; 16]), Options::default())
                .await
                .unwrap();
            inner
                .create(2, Bytes::from(vec![2; 16]), Options::default())
                .await
                .unwrap();
            let cache = Arc::new(
                CacheFs::new(
                    48,
                    inner.clone(),
                    Arc::new(MemoryQuota::new(128)),
                    Duration::from_millis(100),
                )
                .unwrap(),
            );
            let (a, b) = tokio::join!(
                cache.read_file(1, Options::default()),
                cache.read_file(1, Options::default())
            );
            assert_eq!(a.unwrap(), b.unwrap());
            assert_eq!(inner.reads.load(Ordering::SeqCst), 1);
            cache.read_file(2, Options::default()).await.unwrap();
            assert_eq!(cache.cache.iter().count(), 1);

            cache.cache.clear();
            let before = inner.sizes.load(Ordering::SeqCst);
            cache
                .read_file_with_size_hint(1, 16, Options::default())
                .await
                .unwrap();
            assert_eq!(inner.sizes.load(Ordering::SeqCst), before + 1);
            cache
                .put_object_with_storage_class(
                    "key".to_string(),
                    Bytes::from_static(b"data"),
                    "file".to_string(),
                    StorageClass::GlacierInstantRetrieval,
                )
                .await
                .unwrap();
            assert_eq!(
                *inner.storage_class.lock().unwrap(),
                Some(StorageClass::GlacierInstantRetrieval)
            );
        });
    }
}
