// Copyright 2025 TiKV Project Authors. Licensed under Apache-2.0.

use std::sync::{
    atomic::{AtomicU64, AtomicUsize},
    Arc,
};

use bstr::ByteSlice;
use bytes::Bytes;

use crate::{
    table,
    table::{is_deleted, InnerKey},
    WriteBatch, LOCK_CF,
};

/// LockSet contains lock keys that can be used to efficiently check if lock not
/// exist. Note that txn file locks are not stored in the lock set, it can only
/// be used when the txn file locks are empty.
#[derive(Default, Clone)]
pub(crate) struct LockSet {
    pub(crate) core: Arc<LockSetCore>,
}

#[derive(Default)]
pub(crate) struct LockSetCore {
    pub(crate) locks: papaya::HashMap<Bytes, ()>,
    pub(crate) switched_mem_table_version: AtomicU64,
    pub(crate) len: AtomicUsize,
}

impl LockSet {
    pub(crate) fn load(
        &self,
        mut lock_iter: Box<dyn table::Iterator>,
        inner_start: InnerKey<'_>,
        inner_end: InnerKey<'_>,
    ) {
        let locks = self.core.locks.pin();
        let mut current = self.len();
        lock_iter.seek(inner_start);
        while lock_iter.valid() {
            if lock_iter.key() >= inner_end {
                break;
            }
            if lock_iter.value().value_len() > 0 {
                let key_bytes = Bytes::copy_from_slice(lock_iter.key().as_bytes());
                let old = locks.insert(key_bytes, ());
                debug_assert!(old.is_none());
                current += 1;
            }
        }
        self.core
            .len
            .store(current, std::sync::atomic::Ordering::SeqCst);
    }

    pub(crate) fn put_write_batch(&self, wb: &WriteBatch) {
        let lock_wb = wb.get_cf(LOCK_CF);
        let locks = self.core.locks.pin();
        let mut current_len = self.len();
        for i in 0..lock_wb.entries.len() {
            let entry = &lock_wb.entries[i];
            if is_deleted(entry.meta) {
                if locks.remove(entry.key(&lock_wb.buf)).is_some() {
                    current_len -= 1;
                }
            } else {
                let new_key = Bytes::copy_from_slice(entry.key(&lock_wb.buf));
                if locks.insert(new_key, ()).is_none() {
                    current_len += 1;
                }
            }
        }
        self.core
            .len
            .store(current_len, std::sync::atomic::Ordering::SeqCst);
    }

    pub(crate) fn contains(&self, key: InnerKey<'_>, snap_version: u64) -> Option<bool> {
        self.valid_for_snap(snap_version).then(|| {
            if self.len() == 0 {
                return false;
            }
            self.core.locks.pin().contains_key(key.as_bytes())
        })
    }

    fn len(&self) -> usize {
        self.core.len.load(std::sync::atomic::Ordering::SeqCst)
    }

    pub(crate) fn lock_empty_in_range(
        &self,
        lower_bound: InnerKey<'_>,
        upper_bound: InnerKey<'_>,
        snap_version: u64,
    ) -> bool {
        if !self.valid_for_snap(snap_version) {
            return false;
        }
        if self.len() == 0 {
            return true;
        }
        if self.len() > 16 {
            // If the lock set is large, verify the range is expensive, fall back to
            // lock iterator.
            return false;
        }
        let locks = self.core.locks.pin();
        for (key, _) in locks.iter() {
            if key >= lower_bound.as_bytes() && key < upper_bound.as_bytes() {
                return false;
            }
        }
        true
    }

    pub(crate) fn on_switch_mem_table(&self, version: u64) {
        self.core
            .switched_mem_table_version
            .store(version, std::sync::atomic::Ordering::SeqCst);
    }

    pub(crate) fn split(&self, end_keys: &[InnerKey<'_>]) -> Vec<Self> {
        let mut sets = Vec::with_capacity(end_keys.len());
        let mut pined_sets = Vec::with_capacity(end_keys.len());
        for _ in 0..end_keys.len() {
            sets.push(Self::default());
        }
        for set in &sets {
            pined_sets.push(set.core.locks.pin());
        }
        let locks = self.core.locks.pin();
        for (k, _) in locks.iter() {
            for (i, end_key) in end_keys.iter().enumerate() {
                if k < end_key.as_bytes() {
                    pined_sets[i].insert(k.clone(), ());
                    break;
                }
            }
        }
        drop(pined_sets);
        for set in &sets {
            set.core.len.store(
                set.core.locks.pin().len(),
                std::sync::atomic::Ordering::SeqCst,
            );
        }
        sets
    }

    // If the mem table has been switched, the snap may not see the newly committed
    // value so we are not sure if the lock exists for the snap. The
    // snap should fall back to read the lock CF data.
    fn valid_for_snap(&self, snap_version: u64) -> bool {
        let last_switched_version = self
            .core
            .switched_mem_table_version
            .load(std::sync::atomic::Ordering::SeqCst);
        last_switched_version <= snap_version
    }
}
