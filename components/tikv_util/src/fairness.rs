// Copyright 2026 PingCAP, Inc.

use std::{
    collections::HashMap,
    hash::Hash,
    marker::PhantomData,
    sync::{
        RwLock, atomic,
        atomic::{AtomicU64, Ordering},
    },
};
use crate::time::Instant;

/// Key type used by [`FairRegistry`].
pub trait FairRegistryKey: Eq + Hash + Copy + Send + Sync {}

impl<T> FairRegistryKey for T where T: Eq + Hash + Copy + Send + Sync {}

/// Value type stored in [`FairRegistry`].
pub trait FairRegistryValue: Send + Sync {}

impl<T> FairRegistryValue for T where T: Send + Sync {}

struct FairRegistryEntry<K, V> {
    key: K,
    val: V,
    virtual_time: AtomicU64,
}

impl<K, V> FairRegistryEntry<K, V> {
    #[inline]
    fn new(key: K, val: V, initial_vt: u64) -> Self {
        Self {
            key,
            val,
            virtual_time: AtomicU64::new(initial_vt),
        }
    }

    fn virtual_time(&self) -> u64 {
        self.virtual_time.load(Ordering::Acquire)
    }
}

/// A registry that tracks entries by virtual time and picks the fairest one.
pub struct FairRegistry<K, V> {
    max_vt_lag: u64,
    entries: RwLock<HashMap<K, FairRegistryEntry<K, V>>>,
    max_vt: AtomicU64,
}

impl<K, V> FairRegistry<K, V>
where
    K: FairRegistryKey,
    V: FairRegistryValue,
{
    #[inline]
    pub fn new(max_vt_lag: u64) -> Self {
        FairRegistry {
            max_vt_lag,
            entries: RwLock::new(HashMap::new()),
            max_vt: AtomicU64::new(0),
        }
    }

    #[inline]
    pub fn contains_key(&self, key: K) -> bool {
        self.entries.read().unwrap().contains_key(&key)
    }

    #[inline]
    pub fn keys(&self) -> Vec<K> {
        self.entries.read().unwrap().keys().cloned().collect()
    }

    pub fn ensure_entry_with_op<R>(
        &self,
        key: K,
        create: impl FnOnce() -> V,
        operate: impl FnOnce(&V) -> R,
    ) -> R {
        if let Some(entry) = self.entries.read().unwrap().get(&key) {
            return operate(&entry.val);
        }

        let mut entries = self.entries.write().unwrap();
        if let Some(entry) = entries.get(&key) {
            return operate(&entry.val);
        }

        let entry = entries
            .entry(key)
            .or_insert_with(|| self.new_entry(key, create()));
        operate(&entry.val)
    }

    pub fn operate_entry<R>(&self, key: K, operate: impl FnOnce(&V) -> R) -> Option<R> {
        self.entries
            .read()
            .unwrap()
            .get(&key)
            .map(|entry| operate(&entry.val))
    }

    pub fn operate_min_vt_entry<R>(
        &self,
        cond: impl Fn(K, &V) -> bool,
        operate: impl FnOnce(K, &V) -> R,
    ) -> Option<R> {
        let guard = self.entries.read().unwrap();
        Self::find_entry_with_min_vt(&guard, &cond).map(|(entry, _)| operate(entry.key, &entry.val))
    }

    pub fn increase_entry_vt(&self, key: K, inc: u64) -> bool {
        let guard = self.entries.read().unwrap();
        match guard.get(&key) {
            Some(entry) => {
                self.increase_entry_ref_vt(entry, inc);
                true
            }
            None => false,
        }
    }

    /// Removes an entry from the registry.
    pub fn remove_if(&self, key: K, cond: impl Fn(&V) -> bool) -> Option<V> {
        let mut guard = self.entries.write().unwrap();
        if let Some(entry) = guard.get(&key) && cond(&entry.val) {
            return guard.remove(&key);
        }
        None
    }

    #[inline]
    fn new_entry(&self, key: K, val: V) -> FairRegistryEntry<K, V> {
        FairRegistryEntry::new(
            key,
            val,
            self.max_vt
                .load(Ordering::Acquire)
                .saturating_sub(self.max_vt_lag),
        )
    }

    #[inline]
    fn find_entry_with_min_vt(
        entries: &HashMap<K, FairRegistryEntry<K, V>>,
        cond: impl Fn(K, &V) -> bool,
    ) -> Option<(&FairRegistryEntry<K, V>, u64)> {
        entries
            .values()
            .filter(|s| cond(s.key, &s.val))
            .map(|s| (s, s.virtual_time()))
            .min_by_key(|(_, vt)| *vt)
    }

    fn increase_entry_ref_vt(&self, entry: &FairRegistryEntry<K, V>, inc: u64) {
        loop {
            let old_vt = entry.virtual_time.load(Ordering::Acquire);
            let max_vt = self.max_vt.load(Ordering::Acquire);
            let min_vt = max_vt.saturating_sub(self.max_vt_lag);
            let new_vt = old_vt.saturating_add(inc).max(min_vt);
            if entry
                .virtual_time
                .compare_exchange(old_vt, new_vt, Ordering::AcqRel, Ordering::Acquire)
                .is_ok()
            {
                if new_vt > max_vt {
                    self.max_vt.fetch_max(new_vt, Ordering::AcqRel);
                }
                return;
            }
        }
    }
}

pub trait FairnessRecorder<K: FairRegistryKey> {
    fn increase_vt(&self, k: K, vt: u64);
}

pub trait GroupInnerQueue<T> {
    fn push(&self, t: T);
    fn pop(&self) -> Option<T>;
    fn len(&self) -> usize;
}

struct FairGroup<T, Q> {
    queue: Q,
    last_access_secs: AtomicU64,
    _phantom: PhantomData<fn() -> T>,
}

impl<T, Q: GroupInnerQueue<T>> FairGroup<T, Q> {
    pub fn new(queue: Q) -> Self {
        Self {
            queue,
            last_access_secs: AtomicU64::new(Instant::now().elapsed().as_secs()),
            _phantom: PhantomData,
        }
    }

    #[inline]
    pub fn push(&self, t: T) {
        self.update_last_access_secs();
        self.queue.push(t)
    }

    #[inline]
    pub fn pop(&self) -> Option<T> {
        self.update_last_access_secs();
        self.queue.pop()
    }

    #[inline]
    pub fn len(&self) -> usize {
        self.queue.len()
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.queue.is_empty()
    }

    #[inline]
    pub fn secs_since_last_access(&self) -> u64 {
        self.now_seconds().saturating_sub(self.last_access_secs.load(Ordering::Relaxed))
    }

    #[inline]
    fn update_last_access_secs(&self) {
        self.last_access_secs.fetch_max(Instant::now().elapsed().as_secs(), Ordering::Relaxed);
    }

    #[inline]
    fn now_seconds(&self) -> u64 {
        Instant::now_coarse().second().max(0) as u64
    }
}

pub struct MultiGroupFairQueue<K, T, Q> {
    registry: FairRegistry<K, FairGroup<T, Q>>,
    len: atomic::AtomicUsize,
    create_group_queue: Box<dyn Fn() -> Q + Send + Sync>,
}

impl<K, T, Q> MultiGroupFairQueue<K, T, Q>
where
    K: FairRegistryKey,
    Q: GroupInnerQueue<T> + Send + Sync,
{
    pub fn new(
        max_vt_lag: u64,
        create_group_queue: impl Fn() -> Q + Send + Sync + 'static,
    ) -> Self {
        Self {
            registry: FairRegistry::new(max_vt_lag),
            len: atomic::AtomicUsize::new(0),
            create_group_queue: Box::new(create_group_queue),
        }
    }

    pub fn push(&self, key: K, task: T) {
        self.registry.ensure_entry_with_op(
            key,
            || FairGroup::new(self.create_group_queue.as_ref()()),
            |g| {
                self.len.fetch_add(1, Ordering::AcqRel);
                g.push(task);
            },
        );
    }

    pub fn pop(&self) -> Option<T> {
        if self.is_empty() {
            return None;
        }
        loop {
            let popped = self
                .registry
                .operate_min_vt_entry(|_, g| !g.is_empty(), |_, g| g.pop())?;
            if let Some(task) = popped {
                self.len.fetch_sub(1, Ordering::AcqRel);
                return Some(task);
            }
        }
    }

    #[inline]
    pub fn len(&self) -> usize {
        self.len.load(Ordering::Acquire)
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn drain(&self) {
        for key in self.registry.keys() {
            self.registry.operate_entry(key, |group| {
                while group.pop().is_some() {
                    self.len.fetch_sub(1, Ordering::AcqRel);
                }
            });
        }
    }

    pub fn remove_inactive_groups(&self, inactive_secs: u64) {
        let is_group_expired = |group: &FairGroup<T, Q>| {
            group.is_empty() && group.secs_since_last_access() > inactive_secs
        };
        for key in self.registry.keys() {
            let inactive = self.registry.operate_entry(key, is_group_expired).unwrap_or(false);
            if inactive {
                self.registry.remove_if(key, is_group_expired);
            }
        }
    }
}
