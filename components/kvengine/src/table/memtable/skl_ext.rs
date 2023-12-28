// Copyright 2023 TiKV Project Authors. Licensed under Apache-2.0.

use std::{iter::Iterator as StdIterator, ops::Deref};

use crate::{
    table::{
        encode_val_to_outer_val_owner,
        memtable::{Hint, SkipList, WriteBatch},
        new_merge_iterator,
        txn_file::{TxnFile, TxnFileIterator},
        InnerKey, Value,
    },
    Iterator, SnapAccess,
};

/// SkipListExt integrates txn files with SkipList, committed TxnFiles are added
/// to the WriteCF, and then switched, so txn files data in a mem-table always
/// have higher commit version. The Lock CF TxnFiles are handled separately in
/// SnapData.
#[derive(Clone)]
pub struct SkipListExt {
    skl: SkipList,
    txn_file_size: usize,
    txn_files: Vec<TxnFile>,
}

impl SkipListExt {
    pub fn new(skl: SkipList) -> Self {
        Self {
            skl,
            txn_file_size: 0,
            txn_files: vec![],
        }
    }

    pub fn add_txn_files(&self, txn_files: Vec<TxnFile>) -> Self {
        for txn_file in &txn_files {
            info!(
                "add txn_file id: {:?}, smallest: {:?}, biggest: {:?}",
                txn_file.id(),
                txn_file.smallest(),
                txn_file.biggest()
            );
        }
        let txn_file_size = txn_files.iter().map(|x| x.size()).sum();
        Self {
            skl: self.skl.clone(),
            txn_file_size,
            txn_files,
        }
    }

    pub fn size(&self) -> usize {
        self.skl.size() as usize + self.txn_file_size
    }

    pub fn is_empty(&self) -> bool {
        self.size() == 0
    }

    pub fn put_batch(&self, batch: &mut WriteBatch, snap: Option<&SnapAccess>, cf: usize) {
        self.skl.put_batch(batch, snap, cf);
    }

    pub fn new_iterator(&self, reverse: bool) -> Box<dyn Iterator> {
        let mut iters: Vec<Box<dyn Iterator>> = vec![];
        for txn_file in &self.txn_files {
            let iter = TxnFileIterator::new(txn_file.clone(), reverse);
            iters.push(Box::new(iter));
        }

        iters.push(Box::new(self.skl.new_iterator(reverse)));
        new_merge_iterator(iters, reverse)
    }

    pub fn get_with_hint(
        &self,
        key: InnerKey<'_>,
        version: u64,
        h: &mut Hint,
        outer_owner: &mut Vec<u8>,
    ) -> Value {
        for txn_file in &self.txn_files {
            let val = txn_file.get_value(key, outer_owner);
            if val.is_valid() {
                return val;
            }
        }
        let v = self.skl.get_with_hint(key.deref(), version, h);
        if v.is_valid() {
            return encode_val_to_outer_val_owner(v, outer_owner);
        }
        Value::new()
    }

    pub fn get(&self, key: InnerKey<'_>, version: u64, outer_owner: &mut Vec<u8>) -> Value {
        for txn_file in &self.txn_files {
            let val = txn_file.get_value(key, outer_owner);
            if val.is_valid() {
                return val;
            }
        }
        let v = self.skl.get(key.deref(), version);
        if v.is_valid() {
            return encode_val_to_outer_val_owner(v, outer_owner);
        }
        Value::new()
    }

    pub fn get_newer(&self, key: InnerKey<'_>, version: u64, outer_owner: &mut Vec<u8>) -> Value {
        for txn_file in &self.txn_files {
            let val = txn_file.get_value(key, outer_owner);
            if val.is_valid() && val.version > version {
                return val;
            }
        }
        let v = self.skl.get(key.deref(), version);
        if v.is_valid() && v.version > version {
            return encode_val_to_outer_val_owner(v, outer_owner);
        }
        Value::new()
    }

    pub fn data_max_ts(&self) -> u64 {
        let mut max_ts = self.skl.data_max_ts();
        for txn_file in &self.txn_files {
            max_ts = std::cmp::max(max_ts, txn_file.version())
        }
        max_ts
    }
}

#[cfg(test)]
mod tests {
    use std::ops::Deref;

    use bytes::Bytes;

    use crate::{
        table::{
            memtable::{skl_ext::SkipListExt, SkipList, WriteBatch},
            txn_file::{TxnCtx, TxnFile, TxnFileBuilder, TxnFileId},
            InnerKey,
        },
        UserMeta, WRITE_CF,
    };

    fn new_key(i: i32) -> String {
        format!("key{:05}", i)
    }

    fn new_val(i: i32) -> String {
        format!("val{:05}", i)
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
    fn test_skl_ext_write_cf() {
        let skl = SkipList::new(None);
        write_skl_write_cf(&skl, vec![5, 10, 15], 100, 101);
        // write CF skip list data will always written before txn file data, because
        // mem-table will instantly switch after apply TxnFile commit.
        let txn_file_data = build_txn_file_data(vec![10, 12, 18]);
        let user_meta = UserMeta::new(102, 103).to_array().to_vec();
        let txn_ctx = TxnCtx::new(user_meta.into(), Bytes::new(), 103, 1);
        let txn_file_id = TxnFileId::new(102, 1);
        let txn_file = TxnFile::new(txn_file_id, txn_file_data, txn_ctx);
        let skl_ext = SkipListExt::new(skl).add_txn_files(vec![txn_file]);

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
