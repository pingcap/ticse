// Copyright 2023 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    ops::Deref,
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc, Mutex,
    },
};

use crate::{
    table::{
        memtable::{Hint, SkipList, WriteBatch},
        new_merge_iterator,
        txn_file::{TxnFile, TxnFileId, TxnFileIterator},
        InnerKey, Value,
    },
    Iterator, SnapAccess,
};

#[derive(Clone)]
pub struct SkipListExt {
    skl: SkipList,
    txn_file_size: Arc<AtomicUsize>,
    txn_files: Arc<Mutex<Vec<(TxnFile, usize)>>>,
}

impl SkipListExt {
    pub fn new(skl: SkipList) -> Self {
        Self {
            skl,
            txn_file_size: Arc::new(AtomicUsize::new(0)),
            txn_files: Arc::new(Mutex::new(vec![])),
        }
    }

    fn has_txn_file(&self) -> bool {
        self.txn_file_size.load(Ordering::SeqCst) > 0
    }

    pub fn add_txn_file(&self, txn_file: TxnFile, size: usize) {
        let mut guard = self.txn_files.lock().unwrap();
        guard.push((txn_file, size));
        self.txn_file_size.fetch_add(size, Ordering::SeqCst);
    }

    pub fn remove_txn_file(&self, id: TxnFileId) {
        let mut guard = self.txn_files.lock().unwrap();
        for i in 0..guard.len() {
            let txn_file = &guard[i].0;
            if txn_file.id() == id {
                let (_, size) = guard.remove(i);
                self.txn_file_size.fetch_sub(size, Ordering::SeqCst);
                break;
            }
        }
    }

    pub fn size(&self) -> usize {
        self.skl.size() as usize + self.txn_file_size.load(Ordering::SeqCst)
    }

    pub fn is_empty(&self) -> bool {
        self.size() == 0
    }

    pub fn put_batch(&self, batch: &mut WriteBatch, snap: Option<&SnapAccess>, cf: usize) {
        self.skl.put_batch(batch, snap, cf);
    }

    pub fn new_iterator(&self, reverse: bool) -> Box<dyn Iterator> {
        if !self.has_txn_file() {
            return Box::new(self.skl.new_iterator(reverse));
        }
        let mut iters: Vec<Box<dyn Iterator>> = vec![];
        let txn_files = self.txn_files.lock().unwrap().clone();
        for (txn_file, _) in txn_files {
            let iter = TxnFileIterator::new(txn_file, reverse);
            iters.push(Box::new(iter));
        }

        iters.push(Box::new(self.skl.new_iterator(reverse)));
        new_merge_iterator(iters, reverse)
    }

    fn get_txn_files(&self) -> Vec<(TxnFile, usize)> {
        self.txn_files.lock().unwrap().clone()
    }

    pub fn get_with_hint(
        &self,
        key: InnerKey<'_>,
        version: u64,
        h: &mut Hint,
        outer_owner: &mut Vec<u8>,
    ) -> Value {
        if self.has_txn_file() {
            let v = self.get_from_txn_files(key, outer_owner);
            if v.is_valid() {
                return v;
            }
        }
        let v = self.skl.get_with_hint(key.deref(), version, h);
        if v.is_valid() {
            return Self::encode_val_to_outer_val_owner(v, outer_owner);
        }
        Value::new()
    }

    fn encode_val_to_outer_val_owner(v: Value, outer_val_owner: &mut Vec<u8>) -> Value {
        outer_val_owner.resize(v.encoded_size(), 0);
        v.encode(outer_val_owner.as_mut_slice());
        Value::decode(outer_val_owner)
    }

    fn get_from_txn_files(&self, key: InnerKey<'_>, outer_val_owner: &mut Vec<u8>) -> Value {
        let txn_files = self.get_txn_files();
        for (txn_file, _) in txn_files {
            let mut iter = TxnFileIterator::new(txn_file, false);
            iter.seek(key);
            if iter.valid() && iter.key() == key {
                return Self::encode_val_to_outer_val_owner(iter.value(), outer_val_owner);
            }
        }
        Value::new()
    }

    pub fn get(&self, key: InnerKey<'_>, version: u64, outer_owner: &mut Vec<u8>) -> Value {
        if self.has_txn_file() {
            let val = self.get_from_txn_files(key, outer_owner);
            if val.is_valid() {
                return val;
            }
        }
        let v = self.skl.get(key.deref(), version);
        if v.is_valid() {
            return Self::encode_val_to_outer_val_owner(v, outer_owner);
        }
        Value::new()
    }

    pub fn get_newer(&self, key: InnerKey<'_>, version: u64, outer_owner: &mut Vec<u8>) -> Value {
        if self.has_txn_file() {
            let val = self.get_from_txn_files(key, outer_owner);
            if val.is_valid() && val.version > version {
                return val;
            }
        }
        let v = self.skl.get(key.deref(), version);
        if v.is_valid() && v.version > version {
            return Self::encode_val_to_outer_val_owner(v, outer_owner);
        }
        Value::new()
    }

    pub fn data_max_ts(&self) -> u64 {
        let mut max_ts = self.skl.data_max_ts();
        if self.has_txn_file() {
            let guard = self.txn_files.lock().unwrap();
            for (txn_file, _) in guard.iter() {
                max_ts = std::cmp::max(max_ts, txn_file.version())
            }
        }
        max_ts
    }
}

#[cfg(test)]
mod tests {
    use std::ops::Deref;

    use bytes::Bytes;
    use txn_types::{LockType, TimeStamp};

    use crate::{
        table::{
            memtable::{skl_ext::SkipListExt, Hint, SkipList, WriteBatch},
            txn_file::{TxnCtx, TxnFile, TxnFileBuilder, TxnFileId},
            InnerKey,
        },
        UserMeta, LOCK_CF, WRITE_CF,
    };

    fn new_key(i: i32) -> String {
        format!("key{:05}", i)
    }

    fn new_val(i: i32) -> String {
        format!("val{:05}", i)
    }

    fn write_skl_lock_cf(skl: &SkipList, keys: Vec<i32>, ver: u64) {
        let mut wb = WriteBatch::new();
        for i in keys {
            let key = new_key(i);
            let val = new_val(i);
            wb.put(
                InnerKey::from_inner_buf(key.as_bytes()),
                0,
                &[],
                ver,
                val.as_bytes(),
            );
        }
        skl.put_batch(&mut wb, None, LOCK_CF);
    }

    fn write_skl_write_cf(skl: &SkipList, keys: Vec<i32>, start_ts: u64, commit_ts: u64) {
        let mut wb = WriteBatch::new();
        for i in keys {
            let key = new_key(i);
            let val = new_val(i);
            wb.put(
                InnerKey::from_inner_buf(key.as_bytes()),
                0,
                &UserMeta::new(start_ts, commit_ts).to_array(),
                commit_ts,
                val.as_bytes(),
            );
        }
        skl.put_batch(&mut wb, None, WRITE_CF);
    }

    fn build_txn_file_data(keys: Vec<i32>) -> Bytes {
        let mut batch_builder = TxnFileBuilder::new(10);
        for i in keys {
            let key = new_key(i);
            let val = new_val(i);
            batch_builder.add_entry(key.as_bytes(), val.as_bytes());
        }
        let mut data_buf = vec![];
        batch_builder.finish(&mut data_buf);
        data_buf.into()
    }

    #[test]
    fn test_skl_ext_lock_cf() {
        let skl = SkipList::new(None);
        let mut engine_version = 1;
        let txn_version = 100;
        write_skl_lock_cf(&skl, vec![5, 10, 15], engine_version);
        // lock CF skip list data will not overlap txn file data, that is ensured by
        // transaction logic.
        let txn_file_data = build_txn_file_data(vec![3, 7, 11]);
        let lock = txn_types::Lock::new(
            LockType::Put,
            new_key(3).as_bytes().to_vec(),
            TimeStamp::new(txn_version),
            100,
            None,
            TimeStamp::new(txn_version + 1),
            txn_file_data.len() as u64,
            TimeStamp::new(txn_version + 2),
        );
        let lock_val_prefix = lock.to_bytes();
        engine_version += 1;
        let txn_ctx = TxnCtx::new(vec![], lock_val_prefix, engine_version);
        let txn_file_id = TxnFileId::new(txn_version, 1);
        let txn_file = TxnFile::new(txn_file_id, txn_file_data, txn_ctx);
        let skl_ext = SkipListExt::new(skl);
        skl_ext.add_txn_file(txn_file, 255);

        // test find key in skl.
        let key = new_key(5);
        let mut outer_key_owner = vec![];
        let val = skl_ext.get(
            InnerKey::from_inner_buf(key.as_bytes()),
            u64::MAX,
            &mut outer_key_owner,
        );
        assert_eq!(val.get_value(), new_val(5).as_bytes());

        // test find key in txn file.
        let key = new_key(7);
        let val = skl_ext.get(
            InnerKey::from_inner_buf(key.as_bytes()),
            u64::MAX,
            &mut outer_key_owner,
        );
        let mut val_lock = txn_types::Lock::parse(val.get_value()).unwrap();
        assert_eq!(
            val_lock.short_value.take().unwrap().as_slice(),
            new_val(7).as_bytes()
        );
        assert_eq!(val_lock, lock);

        // test get_with_hint in skl.
        let mut hint = Hint::new();
        let key = new_key(10);
        let val = skl_ext.get_with_hint(
            InnerKey::from_inner_buf(key.as_bytes()),
            u64::MAX,
            &mut hint,
            &mut outer_key_owner,
        );
        assert_eq!(val.get_value(), new_val(10).as_bytes());

        // test get_with_hint in txn file.
        let key = new_key(11);
        let val = skl_ext.get_with_hint(
            InnerKey::from_inner_buf(key.as_bytes()),
            u64::MAX,
            &mut hint,
            &mut outer_key_owner,
        );
        let val_lock = txn_types::Lock::parse(val.get_value()).unwrap();
        assert_eq!(
            val_lock.short_value.unwrap().as_slice(),
            new_val(11).as_bytes()
        );

        // test get not found.
        let key = new_key(9);
        let val = skl_ext.get_with_hint(
            InnerKey::from_inner_buf(key.as_bytes()),
            u64::MAX,
            &mut hint,
            &mut outer_key_owner,
        );
        assert!(!val.is_valid());

        // test iterator.
        let mut iter = skl_ext.new_iterator(false);
        let mut count = 0;
        iter.rewind();
        let mut prev_key = vec![];
        while iter.valid() {
            count += 1;
            let key = iter.key();
            assert!(prev_key.as_slice() < key.deref());
            prev_key = key.to_vec();
            iter.next();
        }
        assert_eq!(count, 6);

        // test remove txn_file.

        skl_ext.remove_txn_file(TxnFileId::new(txn_version, 1));
        assert!(!skl_ext.has_txn_file());
        let key = new_key(11);
        let val = skl_ext.get_with_hint(
            InnerKey::from_inner_buf(key.as_bytes()),
            u64::MAX,
            &mut hint,
            &mut outer_key_owner,
        );
        assert!(!val.is_valid());
        let mut iter = skl_ext.new_iterator(false);
        let mut count = 0;
        iter.rewind();
        while iter.valid() {
            count += 1;
            iter.next();
        }
        assert_eq!(count, 3);
    }

    #[test]
    fn test_skl_ext_write_cf() {
        let skl = SkipList::new(None);
        write_skl_write_cf(&skl, vec![5, 10, 15], 100, 101);
        // write CF skip list data will always written before txn file data, because
        // mem-table will instantly switch after apply TxnFile commit.
        let txn_file_data = build_txn_file_data(vec![10, 12, 18]);
        let user_meta = UserMeta::new(102, 103).to_array().to_vec();
        let txn_ctx = TxnCtx::new(user_meta, vec![], 103);
        let txn_file_id = TxnFileId::new(102, 1);
        let txn_file = TxnFile::new(txn_file_id, txn_file_data, txn_ctx);
        let skl_ext = SkipListExt::new(skl);
        skl_ext.add_txn_file(txn_file, 255);

        // test find key in skl.
        let key = new_key(5);
        let mut outer_key_owner = vec![];
        let val = skl_ext.get(
            InnerKey::from_inner_buf(key.as_bytes()),
            u64::MAX,
            &mut outer_key_owner,
        );
        assert_eq!(val.get_value(), new_val(5).as_bytes());
        assert_eq!(val.user_meta(), &UserMeta::new(100, 101).to_array());
        assert_eq!(val.version, 101);

        // test find key in txn file.
        let key = new_key(10);
        let mut outer_key_owner = vec![];
        let val = skl_ext.get(
            InnerKey::from_inner_buf(key.as_bytes()),
            u64::MAX,
            &mut outer_key_owner,
        );
        assert_eq!(val.get_value(), new_val(10).as_bytes());
        assert_eq!(val.user_meta(), &UserMeta::new(102, 103).to_array());
        assert_eq!(val.version, 103);

        // test get newer.
        let key = new_key(10);
        let mut outer_key_owner = vec![];
        let val = skl_ext.get_newer(
            InnerKey::from_inner_buf(key.as_bytes()),
            102,
            &mut outer_key_owner,
        );
        assert!(val.is_valid());
        assert_eq!(val.version, 103);

        let key = new_key(10);
        let mut outer_key_owner = vec![];
        let val = skl_ext.get_newer(
            InnerKey::from_inner_buf(key.as_bytes()),
            103,
            &mut outer_key_owner,
        );
        assert!(!val.is_valid());

        // test iterator.
        let mut iter = skl_ext.new_iterator(false);
        let mut count = 0;
        iter.rewind();
        let mut prev_key = vec![];
        let mut prev_version = 0;
        while iter.valid() {
            count += 1;
            let key = iter.key();
            if prev_key.as_slice() == key.deref() {
                assert!(prev_version > iter.value().version)
            } else {
                assert!(prev_key.as_slice() < key.deref());
            }
            prev_key = key.to_vec();
            prev_version = iter.value().version;
            iter.next_all_version();
        }
        assert_eq!(count, 6);
    }
}
