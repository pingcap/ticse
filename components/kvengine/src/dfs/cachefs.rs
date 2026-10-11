// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2026 PingCAP, Inc.

use std::{convert::TryFrom, sync::Arc};

use async_trait::async_trait;
use bytes::Bytes;
use quick_cache::{Weighter, sync::Cache};
use tokio::{
    runtime::Runtime,
    sync::{OwnedSemaphorePermit, Semaphore},
};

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

const LOAD_UNIT_BYTES: u64 = 1024 * 1024;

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
/// `read_file` always loads the complete object on a miss, even when the
/// caller asks for a range. Returned ranges own their bytes so an escaped small
/// range cannot retain the complete cached object. The key includes the file
/// type because file ids are not a cross-type namespace. `quick_cache`
/// coordinates concurrent misses for one key, so only one request reaches the
/// wrapped DFS.
pub struct CacheFs {
    inner: Arc<dyn Dfs>,
    cache: Cache<CacheKey, Bytes, CacheWeighter>,
    capacity: u64,
    loading_bytes: Arc<Semaphore>,
    oversized_load: Arc<Semaphore>,
}

impl CacheFs {
    /// Creates a cache with a byte-weighted resident capacity.
    pub fn new(capacity: u64, inner: Arc<dyn Dfs>) -> Result<Self> {
        if capacity == 0 {
            return Err(super::Error::Other(
                "cachefs capacity must be greater than zero".to_string(),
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
        let load_units = capacity
            .div_ceil(LOAD_UNIT_BYTES)
            .min(Semaphore::MAX_PERMITS as u64) as usize;
        Ok(Self {
            inner,
            cache,
            capacity,
            loading_bytes: Arc::new(Semaphore::new(load_units.max(1))),
            oversized_load: Arc::new(Semaphore::new(1)),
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
                let object_size = match size_hint {
                    Some(size) => size,
                    None => self.inner.size(key.file_id, full_opts).await?,
                };
                if object_size > self.capacity && (opts.start_off != 0 || opts.end_off.is_some()) {
                    // A partial read of an object that cannot fit in CacheFs
                    // should not fetch and allocate the complete object just
                    // to discard most of it below.
                    return self
                        .inner
                        .read_file(key.file_id, opts)
                        .await
                        .map(ReadResult::Ranged);
                }
                let _load_permit = self.reserve_load(object_size).await?;
                let value = self.inner.read_file(key.file_id, full_opts).await?;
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
    ) -> Result<Bytes> {
        match self.read_full(key, opts, size_hint).await? {
            ReadResult::Full(value) => Self::slice(value, opts),
            ReadResult::Ranged(value) => Ok(value),
        }
    }

    async fn reserve_load(&self, object_size: u64) -> Result<OwnedSemaphorePermit> {
        if object_size > self.capacity {
            // Preserve whole-object miss semantics for oversized files, but
            // serialize them so multiple transient full-object buffers cannot
            // accumulate without bound. One such buffer may still exceed the
            // resident cache capacity by design.
            return self
                .oversized_load
                .clone()
                .acquire_owned()
                .await
                .map_err(|err| {
                    super::Error::Other(format!("CacheFs oversized load limiter closed: {err}"))
                });
        }
        let permits = object_size
            .div_ceil(LOAD_UNIT_BYTES)
            .max(1)
            .min(u64::from(u32::MAX)) as u32;
        self.loading_bytes
            .clone()
            .acquire_many_owned(permits)
            .await
            .map_err(|err| super::Error::Other(format!("CacheFs load limiter closed: {err}")))
    }

    fn slice(value: Bytes, opts: Options) -> Result<Bytes> {
        let start = usize::try_from(opts.start_off)
            .map_err(|_| super::Error::Io("cachefs range start overflows usize".to_string()))?;
        let end = opts
            .end_off
            .map(usize::try_from)
            .transpose()
            .map_err(|_| super::Error::Io("cachefs range end overflows usize".to_string()))?
            .unwrap_or(value.len());
        if start > end || end > value.len() {
            return Err(super::Error::Io(format!(
                "cachefs range [{start}, {end}) exceeds object length {}",
                value.len()
            )));
        }
        if start == 0 && end == value.len() {
            return Ok(value);
        }
        // Do not return a partial slice backed by the cached whole object. A
        // caller may retain the range after the cache evicts the object, so
        // copying keeps the escaped allocation proportional to the request.
        Ok(Bytes::copy_from_slice(&value[start..end]))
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
        self.read_cached(key, opts, None).await
    }

    async fn read_file_with_size_hint(
        &self,
        file_id: u64,
        file_size: u64,
        opts: Options,
    ) -> Result<Bytes> {
        let key = CacheKey {
            file_id,
            file_type: opts.file_type,
        };
        self.read_cached(key, opts, Some(file_size)).await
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
            let cache = CacheFs::new(1024, inner.clone()).unwrap();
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
            let cache = CacheFs::new(1024, inner.clone()).unwrap();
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
            let cache = CacheFs::new(4, inner.clone()).unwrap();
            let range = cache
                .read_file(7, Options::default().with_start_off(2).with_end_off(5))
                .await
                .unwrap();
            assert_eq!(&range[..], b"234");
            assert!(cache.cache.is_empty());
        });
    }

    #[test]
    fn test_cache_eviction_and_single_flight() {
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
            let cache = Arc::new(CacheFs::new(48, inner.clone()).unwrap());
            let (a, b) = tokio::join!(
                cache.read_file(1, Options::default()),
                cache.read_file(1, Options::default())
            );
            assert_eq!(a.unwrap(), b.unwrap());
            assert_eq!(inner.reads.load(Ordering::SeqCst), 1);
            cache.read_file(2, Options::default()).await.unwrap();
            assert_eq!(cache.cache.iter().count(), 1);

            let before = inner.sizes.load(Ordering::SeqCst);
            cache
                .read_file_with_size_hint(1, 16, Options::default())
                .await
                .unwrap();
            assert_eq!(inner.sizes.load(Ordering::SeqCst), before);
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
