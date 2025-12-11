// Copyright 2025 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    any::{Any, TypeId},
    borrow::Borrow,
    future::Future,
    hash::{Hash, Hasher},
    mem::size_of,
    sync::Arc,
};

use anyhow::{anyhow, Result};
use clara_fts::IndexReader as ClaraIndexReader;
use quick_cache::{sync::Cache, Equivalent, Weighter};
use tikv_util::{sys::SysQuota, warn};

use crate::table::fts::{
    packed_file::{EPackedFileLp, PackedFileDataBlockAccessor},
    HBlockAccessor, IntPk,
};

#[derive(Clone, PartialEq, Eq)]
enum CacheKey {
    DedicatedHBlock { file_id: u64, block_idx: u64 },
    DedicatedIndex { file_id: u64 },
    PackedLp { file_id: u64, lp_key: Vec<u8> },
    PackedDBlock { file_id: u64, block_idx: u64 },
    PackedIndex { file_id: u64, lp_key: Vec<u8> },
}

impl CacheKey {
    fn as_ref(&self) -> CacheKeyRef<'_> {
        match self {
            CacheKey::DedicatedHBlock { file_id, block_idx } => CacheKeyRef::DedicatedHBlock {
                file_id: *file_id,
                block_idx: *block_idx,
            },
            CacheKey::DedicatedIndex { file_id } => {
                CacheKeyRef::DedicatedIndex { file_id: *file_id }
            }
            CacheKey::PackedLp { file_id, lp_key } => CacheKeyRef::PackedLp {
                file_id: *file_id,
                lp_key: lp_key.as_slice(),
            },
            CacheKey::PackedDBlock { file_id, block_idx } => CacheKeyRef::PackedDBlock {
                file_id: *file_id,
                block_idx: *block_idx,
            },
            CacheKey::PackedIndex { file_id, lp_key } => CacheKeyRef::PackedIndex {
                file_id: *file_id,
                lp_key: lp_key.as_slice(),
            },
        }
    }
}

#[derive(Hash, PartialEq, Eq, Clone, Copy)]
pub enum CacheKeyRef<'a> {
    DedicatedHBlock { file_id: u64, block_idx: u64 },
    DedicatedIndex { file_id: u64 },
    PackedLp { file_id: u64, lp_key: &'a [u8] },
    PackedDBlock { file_id: u64, block_idx: u64 },
    PackedIndex { file_id: u64, lp_key: &'a [u8] },
}

impl CacheKeyRef<'_> {
    fn to_owned(&self) -> CacheKey {
        match self {
            CacheKeyRef::DedicatedHBlock { file_id, block_idx } => CacheKey::DedicatedHBlock {
                file_id: *file_id,
                block_idx: *block_idx,
            },
            CacheKeyRef::DedicatedIndex { file_id } => {
                CacheKey::DedicatedIndex { file_id: *file_id }
            }
            CacheKeyRef::PackedLp { file_id, lp_key } => CacheKey::PackedLp {
                file_id: *file_id,
                lp_key: lp_key.to_vec(),
            },
            CacheKeyRef::PackedDBlock { file_id, block_idx } => CacheKey::PackedDBlock {
                file_id: *file_id,
                block_idx: *block_idx,
            },
            CacheKeyRef::PackedIndex { file_id, lp_key } => CacheKey::PackedIndex {
                file_id: *file_id,
                lp_key: lp_key.to_vec(),
            },
        }
    }
}

impl CacheKey {
    fn key_weight(&self) -> u64 {
        const BASE: u64 = size_of::<CacheKey>() as u64;
        match self {
            Self::PackedIndex { lp_key, .. } => BASE + lp_key.len() as u64,
            Self::PackedLp { lp_key, .. } => BASE + lp_key.len() as u64,
            _ => BASE,
        }
    }

    fn value_weight(&self) -> u64 {
        match self {
            Self::DedicatedHBlock { .. } => size_of::<HBlockAccessor<IntPk>>() as u64,
            Self::DedicatedIndex { .. } => size_of::<ClaraIndexReader>() as u64,
            Self::PackedLp { .. } => size_of::<EPackedFileLp>() as u64,
            Self::PackedDBlock { .. } => size_of::<PackedFileDataBlockAccessor>() as u64,
            Self::PackedIndex { .. } => size_of::<ClaraIndexReader>() as u64,
        }
    }

    #[inline]
    fn total_weight(&self) -> u64 {
        self.key_weight() + self.value_weight()
    }
}

#[derive(Clone)]
pub struct FtsCache(Option<Arc<Cache<TypedKey, Arc<dyn Any + Send + Sync>, CacheWeighter>>>);

impl Default for FtsCache {
    #[inline]
    fn default() -> Self {
        Self(None)
    }
}

impl FtsCache {
    pub fn new(max_capacity_bytes: u64) -> Self {
        if max_capacity_bytes == 0 {
            return Self::disabled();
        }

        let cache_shards = (SysQuota::cpu_cores_quota() as usize).max(1) * 8;
        let estimated_items_capacity = (max_capacity_bytes as usize
            / (size_of::<TypedKey>() + size_of::<HBlockAccessor<IntPk>>()).max(1))
        .max(1);

        let opts = quick_cache::OptionsBuilder::new()
            .shards(cache_shards)
            .weight_capacity(max_capacity_bytes)
            .estimated_items_capacity(estimated_items_capacity)
            .build()
            .unwrap();
        let cache = Cache::with_options(
            opts,
            CacheWeighter,
            quick_cache::DefaultHashBuilder::default(),
            quick_cache::sync::DefaultLifecycle::default(),
        );
        Self(Some(Arc::new(cache)))
    }

    pub fn disabled() -> Self {
        Self(None)
    }

    #[inline]
    pub fn get<T>(&self, key: CacheKeyRef<'_>) -> Option<Arc<T>>
    where
        T: 'static + Send + Sync,
    {
        let cache_key = TypedKeyRef(TypeId::of::<T>(), key);
        match self.0.as_ref() {
            Some(cache) => cache
                .get::<dyn LendTypedKey>(&cache_key)
                .and_then(|value| Self::arc_downcast(value).ok()),
            None => None,
        }
    }

    #[inline]
    pub fn get_with<T>(
        &self,
        key: CacheKeyRef<'_>,
        init: impl FnOnce() -> Result<Arc<T>>,
    ) -> Result<Arc<T>>
    where
        T: 'static + Send + Sync,
    {
        let cache_key = TypedKeyRef(TypeId::of::<T>(), key);
        match self.0.as_ref() {
            Some(cache) => {
                let value = cache.get_or_insert_with::<dyn LendTypedKey, _>(&cache_key, || {
                    init().map(Self::arc_erase)
                })?;
                Self::arc_downcast(value)
            }
            None => init(),
        }
    }

    #[inline]
    pub async fn get_async<T>(
        &self,
        key: CacheKeyRef<'_>,
        init: impl Future<Output = Result<Arc<T>>>,
    ) -> Result<Arc<T>>
    where
        T: 'static + Send + Sync,
    {
        let cache_key = TypedKeyRef(TypeId::of::<T>(), key);
        match self.0.as_ref() {
            Some(cache) => {
                let value = cache
                    .get_or_insert_async::<dyn LendTypedKey, _>(&cache_key, async move {
                        init.await.map(Self::arc_erase)
                    })
                    .await?;
                Self::arc_downcast(value)
            }
            None => init.await,
        }
    }

    /// Unlike `get_async`, returning None in `init` will not cache any value.
    #[inline]
    pub async fn get_async_opt<T>(
        &self,
        key: CacheKeyRef<'_>,
        init: impl Future<Output = Result<Option<Arc<T>>>>,
    ) -> Result<Option<Arc<T>>>
    where
        T: 'static + Send + Sync,
    {
        let cache_key = TypedKeyRef(TypeId::of::<T>(), key);
        match self.0.as_ref() {
            Some(cache) => {
                match cache
                    .get_value_or_guard_async::<dyn LendTypedKey>(&cache_key)
                    .await
                {
                    Ok(value) => Self::arc_downcast(value).map(Some),
                    Err(g) => {
                        let v = init.await?;
                        match v {
                            None => Ok(None),
                            Some(typed_v) => {
                                let _ = g.insert(Self::arc_erase(typed_v.clone()));
                                Ok(Some(typed_v))
                            }
                        }
                    }
                }
            }
            None => init.await,
        }
    }

    #[inline]
    fn arc_downcast<T>(value: Arc<dyn Any + Send + Sync>) -> Result<Arc<T>>
    where
        T: 'static + Send + Sync,
    {
        value.downcast::<T>().map_err(|_| {
            warn!(
                "fts cache entry type mismatch, dropping cached value";
                "expected" => std::any::type_name::<T>()
            );
            anyhow!(
                "cached value type mismatch for {}",
                std::any::type_name::<T>()
            )
        })
    }

    #[inline]
    fn arc_erase<T>(value: Arc<T>) -> Arc<dyn Any + Send + Sync>
    where
        T: 'static + Send + Sync,
    {
        value as Arc<dyn Any + Send + Sync>
    }
}

#[derive(Clone)]
struct CacheWeighter;

impl Weighter<TypedKey, Arc<dyn Any + Send + Sync>> for CacheWeighter {
    #[inline]
    fn weight(&self, key: &TypedKey, _val: &Arc<dyn Any + Send + Sync>) -> u64 {
        key.1.total_weight()
    }
}

/// The actual cache key, which carries the type id to be type safe.
#[derive(Clone, PartialEq, Eq)]
struct TypedKey(TypeId, CacheKey);

/// The actual cache key to query with. No need to own the key data.
#[derive(Hash, PartialEq, Eq, Clone, Copy)]
struct TypedKeyRef<'a>(TypeId, CacheKeyRef<'a>);

// Below are using tricks from https://quinedot.github.io/rust-learning/dyn-trait-borrow.html

trait LendTypedKey: Send + Sync {
    fn lend(&self) -> TypedKeyRef<'_>;
}

impl Hash for TypedKey {
    #[inline]
    fn hash<H: Hasher>(&self, state: &mut H) {
        let r = TypedKeyRef(self.0, self.1.as_ref());
        r.hash(state);
    }
}

impl ToOwned for dyn LendTypedKey + '_ {
    type Owned = TypedKey;
    #[inline]
    fn to_owned(&self) -> TypedKey {
        let lended = self.lend();
        TypedKey(lended.0, lended.1.to_owned())
    }
}

impl LendTypedKey for TypedKey {
    #[inline]
    fn lend(&self) -> TypedKeyRef<'_> {
        TypedKeyRef(self.0, self.1.as_ref())
    }
}

impl<'a> LendTypedKey for TypedKeyRef<'a> {
    #[inline]
    fn lend(&self) -> TypedKeyRef<'_> {
        TypedKeyRef(self.0, self.1)
    }
}

impl<'a> Borrow<dyn LendTypedKey + 'a> for TypedKey {
    #[inline]
    fn borrow(&self) -> &(dyn LendTypedKey + 'a) {
        self
    }
}

impl<'a, 'b: 'a> Borrow<dyn LendTypedKey + 'a> for TypedKeyRef<'b> {
    #[inline]
    fn borrow(&self) -> &(dyn LendTypedKey + 'a) {
        self
    }
}

impl Hash for dyn LendTypedKey + '_ {
    #[inline]
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.lend().hash(state);
    }
}

impl Equivalent<TypedKey> for dyn LendTypedKey + '_ {
    #[inline]
    fn equivalent(&self, key: &TypedKey) -> bool {
        let lended = self.lend();
        lended.0 == key.0 && lended.1 == key.1.as_ref()
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use anyhow::Result;
    use futures::executor::block_on;

    use super::*;

    #[derive(Debug)]
    struct Foo(u32);

    #[derive(Debug)]
    struct Bar(u32);

    #[test]
    fn cache_entries_are_type_isolated() -> Result<()> {
        let cache = FtsCache::new(256 * 1024);
        let key = CacheKeyRef::DedicatedIndex { file_id: 7 };
        let inits = AtomicUsize::new(0);

        let cached = cache.get_with::<Foo>(key, || {
            inits.fetch_add(1, Ordering::SeqCst);
            Ok(Arc::new(Foo(42)))
        })?;
        assert_eq!(inits.load(Ordering::SeqCst), 1);

        let cached_again = cache.get::<Foo>(key).expect("entry should exist");
        assert!(Arc::ptr_eq(&cached, &cached_again));

        // Different value type with the same logical key should result in a miss.
        assert!(cache.get::<Bar>(key).is_none());

        // Re-fetching shouldn't invoke the initializer again.
        let cached_third = cache.get_with::<Foo>(key, || panic!("should not reinitialize"))?;
        assert!(Arc::ptr_eq(&cached, &cached_third));
        assert_eq!(inits.load(Ordering::SeqCst), 1);
        Ok(())
    }

    #[test]
    fn borrowed_slice_keys_can_lookup() -> Result<()> {
        let cache = FtsCache::new(256 * 1024);
        let owned_key = b"lp-key".to_vec();
        let first_key = CacheKeyRef::PackedIndex {
            file_id: 10,
            lp_key: owned_key.as_slice(),
        };

        let cached = cache.get_with::<Foo>(first_key, || Ok(Arc::new(Foo(7))))?;
        drop(owned_key);

        // Lookup using a different borrowed slice that matches in content.
        let lookup_key = CacheKeyRef::PackedIndex {
            file_id: 10,
            lp_key: b"lp-key",
        };
        let cached_again = cache.get::<Foo>(lookup_key).expect("entry should exist");
        assert!(Arc::ptr_eq(&cached, &cached_again));
        Ok(())
    }

    #[test]
    fn disabled_cache_bypasses_storage() -> Result<()> {
        let cache = FtsCache::disabled();
        let key = CacheKeyRef::DedicatedHBlock {
            file_id: 3,
            block_idx: 5,
        };
        let inits = AtomicUsize::new(0);

        for _ in 0..2 {
            let _ = cache.get_with::<Foo>(key, || {
                inits.fetch_add(1, Ordering::SeqCst);
                Ok(Arc::new(Foo(1)))
            })?;
        }

        assert_eq!(inits.load(Ordering::SeqCst), 2);
        assert!(cache.get::<Foo>(key).is_none());
        Ok(())
    }

    #[test]
    fn async_initializer_runs_once() -> Result<()> {
        let cache = FtsCache::new(256 * 1024);
        let key = CacheKeyRef::PackedDBlock {
            file_id: 55,
            block_idx: 2,
        };
        let inits = Arc::new(AtomicUsize::new(0));

        let first = block_on(cache.get_async::<Foo>(key, {
            let inits = Arc::clone(&inits);
            async move {
                inits.fetch_add(1, Ordering::SeqCst);
                Ok(Arc::new(Foo(8)))
            }
        }))?;

        let second = block_on(cache.get_async::<Foo>(key, {
            let inits = Arc::clone(&inits);
            async move {
                inits.fetch_add(1, Ordering::SeqCst);
                Ok(Arc::new(Foo(9)))
            }
        }))?;

        assert!(Arc::ptr_eq(&first, &second));
        assert_eq!(inits.load(Ordering::SeqCst), 1);
        Ok(())
    }

    #[test]
    fn async_optional_insertion() -> Result<()> {
        let cache = FtsCache::new(256 * 1024);
        let key_some = CacheKeyRef::PackedIndex {
            file_id: 88,
            lp_key: b"some",
        };
        let key_none = CacheKeyRef::PackedIndex {
            file_id: 88,
            lp_key: b"none",
        };
        let inits = Arc::new(AtomicUsize::new(0));

        // Insert an entry with Some(..) and make sure subsequent calls reuse it.
        let first = block_on(cache.get_async_opt::<Foo>(key_some, {
            let inits = Arc::clone(&inits);
            async move {
                inits.fetch_add(1, Ordering::SeqCst);
                Ok(Some(Arc::new(Foo(11))))
            }
        }))?
        .expect("should insert value");

        let second = block_on(cache.get_async_opt::<Foo>(key_some, async {
            panic!("init must not run for cached value");
        }))?
        .expect("cached value should be returned");
        assert!(Arc::ptr_eq(&first, &second));
        assert_eq!(inits.load(Ordering::SeqCst), 1);

        // Returning None should skip insertion entirely.
        let none_result = block_on(cache.get_async_opt::<Foo>(key_none, {
            let inits = Arc::clone(&inits);
            async move {
                inits.fetch_add(1, Ordering::SeqCst);
                Ok(None)
            }
        }))?;
        assert!(none_result.is_none());
        assert!(cache.get::<Foo>(key_none).is_none());

        // A later attempt that returns Some should now insert successfully.
        let inserted = block_on(cache.get_async_opt::<Foo>(key_none, {
            let inits = Arc::clone(&inits);
            async move {
                inits.fetch_add(1, Ordering::SeqCst);
                Ok(Some(Arc::new(Foo(12))))
            }
        }))?
        .expect("value should be inserted now");
        assert_eq!(inserted.0, 12);
        assert_eq!(inits.load(Ordering::SeqCst), 3);
        Ok(())
    }
}
