// Copyright 2021 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2022 PingCAP, Inc.

use std::{
    mem,
    ops::{Bound::Included, Deref},
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, AtomicUsize, Ordering},
    },
};

use arc_swap::ArcSwap;
use bytes::{Buf, Bytes, BytesMut};
use crossbeam_skiplist::{SkipMap, map::Entry};

use crate::{
    SnapAccess,
    table::{
        InnerKey, is_deleted,
        table::{Iterator, VALUE_VERSION_LEN, VALUE_VERSION_OFF, Value},
    },
};

const AVG_NODE_SIZE: usize = 56;
const MAX_RETAINED_WRITE_BATCH_CAPACITY: usize = 16 * 1024 * 1024;

pub struct WriteBatch {
    pub(crate) entries: Vec<WriteBatchEntry>,
    pub(crate) buf: BytesMut,
}

impl Default for WriteBatch {
    fn default() -> Self {
        Self::new()
    }
}

impl WriteBatch {
    pub fn new() -> Self {
        Self {
            entries: Vec::new(),
            buf: BytesMut::new(),
        }
    }

    pub fn put(&mut self, key: InnerKey<'_>, meta: u8, user_meta: &[u8], version: u64, val: &[u8]) {
        let offset = self.buf.len();
        let entry = WriteBatchEntry {
            buf_off: offset as u32,
            meta,
            user_meta_len: user_meta.len() as u8,
            key_len: key.len() as u16,
            version,
            val_len: val.len() as u32,
        };
        self.buf.extend_from_slice(key.deref());
        self.buf.extend_from_slice(user_meta);
        self.buf.extend_from_slice(val);
        self.entries.push(entry);
    }

    pub fn get(&self, idx: usize) -> WriteBatchEntry {
        self.entries[idx]
    }

    pub fn len(&self) -> usize {
        self.entries.len()
    }

    pub fn size(&self) -> usize {
        self.entries
            .iter()
            .map(|entry| entry.encoded_full_size())
            .sum()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn reset(&mut self) {
        self.entries.clear();
        if self.buf.capacity() > MAX_RETAINED_WRITE_BATCH_CAPACITY {
            self.buf = BytesMut::new();
        } else {
            self.buf.clear();
        }
    }

    pub fn iterate_mut<F>(&mut self, f: F)
    where
        F: Fn(&mut WriteBatchEntry, &[u8]),
    {
        for entry in &mut self.entries {
            f(entry, self.buf.chunk())
        }
    }

    pub fn iterate<F>(&self, mut f: F)
    where
        F: FnMut(&WriteBatchEntry, &[u8]),
    {
        for entry in &self.entries {
            f(entry, self.buf.chunk())
        }
    }
}

#[derive(Clone, Copy, Default)]
pub struct WriteBatchEntry {
    buf_off: u32,
    pub meta: u8,
    pub user_meta_len: u8,
    key_len: u16,
    pub version: u64,
    pub val_len: u32,
}

impl WriteBatchEntry {
    pub fn key(self, buf: &[u8]) -> &[u8] {
        let start = self.buf_off as usize;
        let end = start + self.key_len as usize;
        &buf[start..end]
    }

    pub fn user_meta(self, buf: &[u8]) -> &[u8] {
        let start = self.buf_off as usize + self.key_len as usize;
        let end = start + self.user_meta_len as usize;
        &buf[start..end]
    }

    pub fn value(self, buf: &[u8]) -> &[u8] {
        let start = self.buf_off as usize + self.key_len as usize + self.user_meta_len as usize;
        let end = start + self.val_len as usize;
        &buf[start..end]
    }

    pub fn encoded_val_size(self) -> usize {
        VALUE_VERSION_OFF + VALUE_VERSION_LEN + self.user_meta_len as usize + self.val_len as usize
    }

    pub fn encoded_full_size(self) -> usize {
        2 + self.key_len as usize
            + VALUE_VERSION_OFF
            + VALUE_VERSION_LEN
            + self.user_meta_len as usize
            + self.val_len as usize
    }
}

struct ValueNode {
    encoded: Bytes,
    version: u64,
    older: Option<Arc<ValueNode>>,
}

impl ValueNode {
    fn new(buf: &[u8], entry: &WriteBatchEntry, older: Option<Arc<ValueNode>>) -> Self {
        let mut encoded = Vec::with_capacity(entry.encoded_val_size());
        encoded.push(entry.meta);
        encoded.push(entry.user_meta_len);
        encoded.extend_from_slice(&entry.version.to_le_bytes());
        encoded.extend_from_slice(entry.user_meta(buf));
        encoded.extend_from_slice(entry.value(buf));
        Self {
            encoded: encoded.into(),
            version: entry.version,
            older,
        }
    }

    fn value(&self) -> Value {
        Value::decode(&self.encoded)
    }
}

struct VersionChain {
    head: ArcSwap<ValueNode>,
}

impl VersionChain {
    fn new(buf: &[u8], entry: &WriteBatchEntry) -> Self {
        Self {
            head: ArcSwap::from_pointee(ValueNode::new(buf, entry, None)),
        }
    }

    fn put(&self, buf: &[u8], entry: &WriteBatchEntry) {
        let older = self.head.load_full();
        if entry.version <= older.version {
            // Restore can contain duplicate or out-of-order versions.
            return;
        }
        self.head
            .store(Arc::new(ValueNode::new(buf, entry, Some(older))));
    }

    fn get(&self, version: u64) -> Value {
        let head = self.head.load_full();
        let mut node = Some(head.as_ref());
        while let Some(value) = node {
            if value.version <= version {
                return value.value();
            }
            node = value.older.as_deref();
        }
        Value::new()
    }
}

type MapEntry = Entry<'static, Bytes, VersionChain>;

#[derive(Clone)]
pub struct SkipList {
    core: Arc<SkipListCore>,
}

impl Deref for SkipList {
    type Target = SkipListCore;

    fn deref(&self) -> &Self::Target {
        &self.core
    }
}

impl SkipList {
    pub fn new() -> Self {
        Self {
            core: Arc::new(SkipListCore::new()),
        }
    }

    pub fn new_iterator(&self, reversed: bool) -> SkIterator {
        SkIterator {
            entry: None,
            list: self.clone(),
            key: Bytes::new(),
            value_node: None,
            reversed,
        }
    }

    pub fn has_over_bound_data(&self, start: InnerKey<'_>, end: InnerKey<'_>) -> bool {
        let mut iter = self.new_iterator(false);
        iter.rewind();
        if iter.valid() && iter.key() < start {
            return true;
        }
        let mut rev_iter = self.new_iterator(true);
        rev_iter.rewind();
        rev_iter.valid() && rev_iter.key() >= end
    }
}

impl Default for SkipList {
    fn default() -> Self {
        Self::new()
    }
}

pub struct SkipListCore {
    data: SkipMap<Bytes, VersionChain>,
    data_max_ts: AtomicU64,
    // Writes are serialized today. Keep that property so publishing a new version
    // only needs one atomic pointer update.
    write_lock: Mutex<()>,
    // Values returned by this module contain raw pointers. Deleted version chains
    // therefore have to remain alive until the memtable itself is dropped.
    retired_values: Mutex<Vec<Arc<ValueNode>>>,
    user_data_size: AtomicU64,
    user_data_entries: AtomicUsize,
}

impl SkipListCore {
    fn new() -> Self {
        Self {
            data: SkipMap::new(),
            data_max_ts: AtomicU64::new(0),
            write_lock: Mutex::new(()),
            retired_values: Mutex::new(Vec::new()),
            user_data_size: AtomicU64::new(0),
            user_data_entries: AtomicUsize::new(0),
        }
    }

    pub fn put_batch(&self, batch: &mut WriteBatch, snap: Option<&SnapAccess>, cf: usize) {
        self.put_batch_impl(batch, snap, cf);
    }

    fn put_batch_impl(&self, batch: &mut WriteBatch, snap: Option<&SnapAccess>, cf: usize) {
        let _write_guard = self.write_lock.lock().unwrap();
        let data_max_ts = self.data_max_ts.load(Ordering::Acquire);
        let mut batch_max_ts = 0;
        for entry in &batch.entries {
            if is_deleted(entry.meta) {
                let key = entry.key(&batch.buf);
                // Do not call `contains_in_older_table` for async table as it is expensive and
                // requires async execution.
                if snap
                    .map(|snap| {
                        !snap.is_cf_sync(cf)
                            || snap.contains_in_older_table(InnerKey::from_inner_buf(key), cf)
                    })
                    .unwrap_or_default()
                {
                    self.put_entry(&batch.buf, entry);
                } else {
                    self.delete(key);
                }
            } else {
                batch_max_ts = batch_max_ts.max(entry.version);
                self.put_entry(&batch.buf, entry);
            }
        }
        let data_size = batch.buf.len() + batch.entries.len() * AVG_NODE_SIZE;
        let entries = batch.entries.len();
        // NOTE: user_data_size is not accurate when there are delete entries. So there
        // is a possibility of `self.is_empty() == true` but `self.size() > 0`.
        self.user_data_size
            .fetch_add(data_size as u64, Ordering::AcqRel);
        self.user_data_entries.fetch_add(entries, Ordering::AcqRel);
        if batch_max_ts > data_max_ts {
            self.data_max_ts.store(batch_max_ts, Ordering::Release);
        }
    }

    #[cfg(test)]
    fn put(&self, buf: &[u8], entry: &WriteBatchEntry) {
        self.put_entry(buf, entry)
    }

    fn put_entry(&self, buf: &[u8], entry: &WriteBatchEntry) {
        let key = entry.key(buf);
        if let Some(existing) = self.data.get(key) {
            existing.value().put(buf, entry);
            return;
        }
        self.data
            .insert(Bytes::copy_from_slice(key), VersionChain::new(buf, entry));
    }

    pub fn get_with_hint(&self, key: &[u8], version: u64, _hint: &mut Hint) -> Value {
        self.get(key, version)
    }

    pub fn get(&self, key: &[u8], version: u64) -> Value {
        self.data
            .get(key)
            .map_or_else(Value::new, |entry| entry.value().get(version))
    }

    pub fn get_newer(&self, key: &[u8], version: u64) -> Value {
        if self.data_max_ts.load(Ordering::Acquire) <= version {
            return Value::new();
        }
        let value = self.get(key, u64::MAX);
        if value.version > version {
            return value;
        }
        Value::new()
    }

    pub fn is_empty(&self) -> bool {
        self.data.is_empty()
    }

    pub fn size(&self) -> u64 {
        self.user_data_size.load(Ordering::Acquire)
    }

    pub fn entries(&self) -> usize {
        self.user_data_entries.load(Ordering::Acquire)
    }

    pub(crate) fn data_max_ts(&self) -> u64 {
        self.data_max_ts.load(Ordering::Acquire)
    }

    fn delete(&self, key: &[u8]) -> bool {
        let Some(entry) = self.data.remove(key) else {
            return false;
        };
        let head = entry.value().head.load_full();
        self.retired_values.lock().unwrap().push(head);
        true
    }
}

// Hint is kept in the public memtable API. Crossbeam's skip list already
// maintains the write search path, so callers no longer need to hold one.
#[derive(Debug, Default)]
pub struct Hint;

impl Hint {
    pub fn new() -> Self {
        Self
    }
}

pub struct SkIterator {
    // `entry` must be dropped before `list`; see `own_entry`.
    entry: Option<MapEntry>,
    list: SkipList,
    key: Bytes,
    value_node: Option<Arc<ValueNode>>,
    reversed: bool,
}

// Crossbeam's owning Entry is reference-counted and all operations re-pin the
// current thread before dereferencing its node. The iterator also owns the map
// and current value, so moving the whole iterator between threads is safe.
unsafe impl Send for SkIterator {}

impl Drop for SkIterator {
    fn drop(&mut self) {
        self.entry.take();
    }
}

impl SkIterator {
    fn load_entry(&mut self, entry: Option<MapEntry>) {
        let Some(current) = entry else {
            self.entry = None;
            self.key = Bytes::new();
            self.value_node = None;
            return;
        };
        self.key = current.key().clone();
        self.value_node = Some(current.value().head.load_full());
        self.entry = Some(current);
    }

    fn seek_to_first(&mut self) {
        let entry = self.list.data.front().map(own_entry);
        self.load_entry(entry);
    }

    fn seek_to_last(&mut self) {
        let entry = self.list.data.back().map(own_entry);
        self.load_entry(entry);
    }

    fn seek_for_next(&mut self, key: &[u8]) {
        let entry = self.list.data.lower_bound(Included(key)).map(own_entry);
        self.load_entry(entry);
    }

    fn seek_for_prev(&mut self, key: &[u8]) {
        let entry = self.list.data.upper_bound(Included(key)).map(own_entry);
        self.load_entry(entry);
    }

    fn next_forward(&mut self) {
        let entry = self.entry.as_ref().and_then(Entry::next);
        self.load_entry(entry);
    }

    fn next_backward(&mut self) {
        let entry = self.entry.as_ref().and_then(Entry::prev);
        self.load_entry(entry);
    }
}

// Crossbeam entries own a reference to their node, but the public API ties the
// entry lifetime to the map borrow. SkIterator owns an Arc to the map through
// `list`, and explicitly drops the entry before that Arc, so extending this
// lifetime to the iterator is safe.
fn own_entry(entry: Entry<'_, Bytes, VersionChain>) -> MapEntry {
    // SAFETY: `SkIterator` keeps the map alive and drops `entry` before `list`.
    unsafe { mem::transmute(entry) }
}

impl Iterator for SkIterator {
    fn next(&mut self) {
        if self.reversed {
            self.next_backward()
        } else {
            self.next_forward()
        }
    }

    fn next_version(&mut self) -> bool {
        let Some(older) = self
            .value_node
            .as_ref()
            .and_then(|value| value.older.clone())
        else {
            return false;
        };
        self.value_node = Some(older);
        true
    }

    fn rewind(&mut self) {
        if self.reversed {
            self.seek_to_last()
        } else {
            self.seek_to_first()
        }
    }

    fn seek(&mut self, key: InnerKey<'_>) {
        if self.reversed {
            self.seek_for_prev(key.deref())
        } else {
            self.seek_for_next(key.deref())
        }
    }

    fn key(&self) -> InnerKey<'_> {
        InnerKey::from_inner_buf(&self.key)
    }

    fn value(&self) -> Value {
        self.value_node
            .as_ref()
            .map_or_else(Value::new, |value| value.value())
    }

    fn valid(&self) -> bool {
        self.entry.is_some() && self.value_node.is_some()
    }

    #[cfg(debug_assertions)]
    fn tag(&self) -> String {
        "skl".to_string()
    }
}

#[cfg(test)]
mod tests {
    use std::{ops::Deref, sync::Arc};

    use super::*;
    use crate::table::{BIT_BLOB_REF, BIT_DELETE, memtable::WriteBatch};

    fn put(list: &SkipList, key: &[u8], version: u64, value: &[u8]) {
        let mut batch = WriteBatch::new();
        batch.put(
            InnerKey::from_inner_buf(key),
            0,
            &[version as u8],
            version,
            value,
        );
        list.put_batch_impl(&mut batch, None, 0);
    }

    #[test]
    fn test_empty() {
        let list = SkipList::new();
        assert!(list.get(b"key", 1).is_empty());
        assert!(list.is_empty());

        let mut iter = list.new_iterator(false);
        iter.rewind();
        assert!(!iter.valid());
        iter.seek(InnerKey::from_inner_buf(b"key"));
        assert!(!iter.valid());
    }

    #[test]
    fn test_get_versions_and_ignore_out_of_order_restore_value() {
        let list = SkipList::new();
        put(&list, b"key", 1, b"v1");
        put(&list, b"key", 3, b"v3");
        put(&list, b"key", 2, b"ignored");

        assert!(list.get(b"key", 0).is_empty());
        assert_eq!(list.get(b"key", 1).get_value(), b"v1");
        assert_eq!(list.get(b"key", 2).get_value(), b"v1");
        assert_eq!(list.get(b"key", 3).get_value(), b"v3");
        assert_eq!(list.get(b"key", u64::MAX).get_value(), b"v3");
    }

    #[test]
    fn test_iterator_order_seek_and_versions() {
        let list = SkipList::new();
        put(&list, b"k1", 1, b"k1-v1");
        put(&list, b"k1", 2, b"k1-v2");
        put(&list, b"k3", 3, b"k3-v3");
        put(&list, b"k5", 5, b"k5-v5");

        let mut iter = list.new_iterator(false);
        iter.rewind();
        assert_eq!(iter.key().deref(), b"k1");
        assert_eq!(iter.value().get_value(), b"k1-v2");
        assert!(iter.next_version());
        assert_eq!(iter.value().get_value(), b"k1-v1");
        assert!(!iter.next_version());
        iter.next();
        assert_eq!(iter.key().deref(), b"k3");

        iter.seek(InnerKey::from_inner_buf(b"k2"));
        assert_eq!(iter.key().deref(), b"k3");
        iter.seek(InnerKey::from_inner_buf(b"k6"));
        assert!(!iter.valid());

        let mut reverse = list.new_iterator(true);
        reverse.rewind();
        assert_eq!(reverse.key().deref(), b"k5");
        reverse.seek(InnerKey::from_inner_buf(b"k4"));
        assert_eq!(reverse.key().deref(), b"k3");
        reverse.next();
        assert_eq!(reverse.key().deref(), b"k1");
    }

    #[test]
    fn test_delete_and_reinsert() {
        let list = SkipList::new();
        put(&list, b"key", 1, b"old");
        let old_value = list.get(b"key", u64::MAX);

        let mut batch = WriteBatch::new();
        batch.put(InnerKey::from_inner_buf(b"key"), BIT_DELETE, &[], 2, &[]);
        list.put_batch_impl(&mut batch, None, 0);
        assert!(list.get(b"key", u64::MAX).is_empty());
        assert!(list.is_empty());

        put(&list, b"key", 3, b"new");
        assert_eq!(list.get(b"key", u64::MAX).get_value(), b"new");
        assert!(list.get(b"key", 2).is_empty());
        // A Value carries a raw pointer, so deleting and reinserting its key
        // must not invalidate it while the memtable remains alive.
        assert_eq!(old_value.get_value(), b"old");
    }

    #[test]
    fn test_has_over_bound_data() {
        let list = SkipList::new();
        assert!(!list.has_over_bound_data(
            InnerKey::from_inner_buf(b"0"),
            InnerKey::from_inner_buf(b"1"),
        ));
        put(&list, b"k10", 1, b"value");
        put(&list, b"k19", 1, b"value");

        let cases = [
            (b"k00".as_slice(), b"k99".as_slice(), false),
            (b"k10".as_slice(), b"k20".as_slice(), false),
            (b"k11".as_slice(), b"k20".as_slice(), true),
            (b"k10".as_slice(), b"k19".as_slice(), true),
            (b"k11".as_slice(), b"k19".as_slice(), true),
        ];
        for (start, end, expected) in cases {
            assert_eq!(
                list.has_over_bound_data(
                    InnerKey::from_inner_buf(start),
                    InnerKey::from_inner_buf(end),
                ),
                expected
            );
        }
    }

    #[test]
    fn test_concurrent_reads_and_version_updates() {
        let list = Arc::new(SkipList::new());
        put(&list, b"key", 0, b"value");

        let readers: Vec<_> = (0..4)
            .map(|_| {
                let list = list.clone();
                std::thread::spawn(move || {
                    for _ in 0..10_000 {
                        let value = list.get(b"key", u64::MAX);
                        assert!(value.is_valid());
                        assert_eq!(value.get_value(), b"value");
                    }
                })
            })
            .collect();

        for version in 1..=1_000 {
            put(&list, b"key", version, b"value");
        }
        for reader in readers {
            reader.join().unwrap();
        }
    }

    #[test]
    fn test_value_larger_than_legacy_arena_limit() {
        const VALUE_SIZE: usize = 20 * 1024 * 1024;

        let list = SkipList::new();
        let value = vec![b'x'; VALUE_SIZE];
        let mut batch = WriteBatch::new();
        batch.put(InnerKey::from_inner_buf(b"large-key"), 0, &[], 1, &value);
        list.put_batch_impl(&mut batch, None, 0);

        let stored = list.get(b"large-key", u64::MAX);
        assert_eq!(stored.get_value().len(), VALUE_SIZE);
        assert_eq!(stored.get_value()[0], b'x');
        assert_eq!(stored.get_value()[VALUE_SIZE - 1], b'x');

        let mut iter = list.new_iterator(false);
        iter.rewind();
        assert_eq!(iter.value().get_value().len(), VALUE_SIZE);

        assert!(batch.buf.capacity() >= VALUE_SIZE);
        batch.reset();
        assert_eq!(batch.buf.capacity(), 0);
    }

    #[test]
    fn test_get_with_hint_version() {
        let list = SkipList::new();
        let mut batch = WriteBatch::new();
        batch.put(InnerKey::from_inner_buf(b"key"), 0, &[], 2, b"value");
        let entry = batch.get(0);
        list.put(&batch.buf, &entry);

        let mut hint = Hint::new();
        assert!(list.get_with_hint(b"key", 1, &mut hint).is_empty());
        assert_eq!(
            list.get_with_hint(b"key", 2, &mut hint).get_value(),
            b"value"
        );
    }

    #[test]
    fn test_preserves_blob_ref_meta() {
        let list = SkipList::new();
        let mut batch = WriteBatch::new();
        batch.put(
            InnerKey::from_inner_buf(b"key"),
            BIT_BLOB_REF,
            &[],
            1,
            b"blob-ref",
        );
        list.put_batch_impl(&mut batch, None, 0);

        let value = list.get(b"key", u64::MAX);
        assert!(value.is_blob_ref());
        assert_eq!(value.get_value(), b"blob-ref");
    }
}
