// Copyright 2022 TiKV Project Authors. Licensed under Apache-2.0.

use std::{borrow::Cow, marker::PhantomData};

use bytes::{Buf, Bytes};
use kvengine::{add_snap_to_history, read, Item, SnapAccess, SnapHistoryItem, UserMeta};
use kvproto::kvrpcpb::IsolationLevel;
use tikv_kv::{Snapshot, Statistics};
use txn_types::{is_short_value, Key, Lock, OldValue, TimeStamp, TsSet, Value, Write, WriteType};

use crate::storage::{
    mvcc,
    mvcc::NewerTsCheckState,
    txn::{Error, ErrorInner, Result, TxnEntry, TxnEntryStore},
    REQUEST_EXCEED_BOUND,
};

pub struct CloudStore<S: Snapshot> {
    marker: PhantomData<S>,
    snapshot: kvengine::SnapAccess,
    start_ts: u64,
    bypass_locks: TsSet,
    fill_cache: bool,
    stats: Statistics,
}

const WRITE_CF: usize = 0;
const LOCK_CF: usize = 1;

impl<S: Snapshot> super::Store for CloudStore<S> {
    type Scanner = CloudStoreScanner;

    fn get(&self, user_key: &Key, statistics: &mut Statistics) -> Result<Option<Value>> {
        let item = Self::get_inner(
            user_key,
            &self.snapshot,
            self.start_ts,
            &self.bypass_locks,
            statistics,
        )?;
        if item.value_len() > 0 {
            Ok(Some(item.get_value().to_vec()))
        } else {
            Ok(None)
        }
    }

    fn incremental_get(&mut self, user_key: &Key) -> Result<Option<Value>> {
        let stat = &mut self.stats;
        let item = Self::get_inner(
            user_key,
            &self.snapshot,
            self.start_ts,
            &self.bypass_locks,
            stat,
        )?;
        if item.value_len() > 0 {
            Ok(Some(item.get_value().to_vec()))
        } else {
            Ok(None)
        }
    }

    fn incremental_get_take_statistics(&mut self) -> Statistics {
        std::mem::take(&mut self.stats)
    }

    fn incremental_get_met_newer_ts_data(&self) -> NewerTsCheckState {
        NewerTsCheckState::Unknown
    }

    fn batch_get(
        &self,
        keys: &[Key],
        statistics: &mut Vec<Statistics>,
    ) -> Result<Vec<Result<Option<Value>>>> {
        let mut res_vec = Vec::with_capacity(keys.len());
        for key in keys {
            let mut stats = Statistics::default();
            let res = self.get(key, &mut stats);
            res_vec.push(res);
            statistics.push(stats);
        }
        Ok(res_vec)
    }

    fn scanner(
        &self,
        desc: bool,
        _key_only: bool,
        _check_has_newer_ts_data: bool,
        lower_bound: Option<Key>,
        upper_bound: Option<Key>,
    ) -> Result<Self::Scanner> {
        self.scanner_inner(desc, lower_bound, upper_bound, false)
    }

    fn get_kvengine_snap(&self) -> Option<kvengine::SnapAccess> {
        Some(self.snapshot.clone())
    }

    fn get_read_ts(&self) -> u64 {
        self.start_ts
    }
}

impl<S: Snapshot> CloudStore<S> {
    pub fn new(snapshot: S, start_ts: u64, bypass_locks: TsSet, fill_cache: bool) -> Self {
        Self {
            marker: PhantomData,
            snapshot: snapshot.get_kvengine_snap().unwrap().clone(),
            start_ts,
            bypass_locks,
            fill_cache,
            stats: Statistics::default(),
        }
    }

    fn get_inner<'a>(
        user_key: &Key,
        snap: &'a kvengine::SnapAccess,
        start_ts: u64,
        bypass_locks: &TsSet,
        statistics: &mut Statistics,
    ) -> mvcc::Result<Item<'a>> {
        tikv_util::set_current_region(snap.get_id());

        let raw_key = user_key.to_raw()?;
        let item = snap.get(LOCK_CF, &raw_key, snap.get_mem_table_version());
        statistics.lock.get += 1;
        statistics.lock.flow_stats.read_keys += 1;
        statistics.lock.flow_stats.read_bytes += raw_key.len() + item.value_len();
        statistics.lock.processed_keys += 1;
        if item.value_len() > 0 {
            let lock = Lock::parse(item.get_value()).unwrap();
            Lock::check_ts_conflict(
                Cow::Borrowed(&lock),
                user_key,
                TimeStamp::new(start_ts),
                bypass_locks,
                IsolationLevel::Si,
            )?;
        }
        if snap.get_start_key() > raw_key.as_slice() || snap.get_end_key() <= raw_key.as_slice() {
            error!(
                "get key {:?} out of snap range {:?}, {:?}, {}:{}",
                raw_key.as_slice(),
                snap.get_start_key(),
                snap.get_end_key(),
                snap.get_id(),
                snap.get_version()
            );
            return Ok(Item::default());
        }
        let item = snap.get(WRITE_CF, &raw_key, start_ts);

        if item.value_len() > 0 && !item.user_meta().is_empty() {
            let um = UserMeta::from_slice(item.user_meta());
            if um.commit_ts > start_ts {
                snap.print_write_cf(start_ts);
                panic!(
                    "get_inner: commit_ts > start_ts, key {}, user_meta {:?}, val {}, start_ts {}",
                    &log_wrappers::Value::key(&raw_key),
                    um,
                    &log_wrappers::Value::value(item.get_value()),
                    start_ts,
                );
            }
        }

        statistics.write.get += 1;
        statistics.write.flow_stats.read_keys += 1;
        statistics.write.flow_stats.read_bytes += user_key.len() + item.value_len();
        statistics.write.processed_keys += 1;
        statistics.processed_size += user_key.len() + item.value_len();
        Ok(item)
    }

    pub fn check_locks_in_range(&self, lower_bound: &[u8], upper_bound: &[u8]) -> Result<()> {
        let lower_bound = Some(Key::from_raw(lower_bound));
        let upper_bound = Some(Key::from_raw(upper_bound));
        let (lower_bound, upper_bound) = verify_range(&self.snapshot, lower_bound, upper_bound)?;
        let mut stats = Statistics::default();
        let mut iter = self.snapshot.new_iterator(
            LOCK_CF,
            false,
            false,
            Some(self.snapshot.get_mem_table_version()),
            self.fill_cache,
        );
        if iter.set_range(lower_bound, upper_bound) {
            stats.lock.seek += 1;
        }
        check_locks(&mut iter, &self.bypass_locks, self.start_ts, &mut stats)?;
        Ok(())
    }

    pub fn new_memtable_iterator(&self) -> kvengine::read::Iterator {
        self.snapshot
            .new_memtable_iterator(WRITE_CF, false, false, Some(self.start_ts))
    }

    fn scanner_inner(
        &self,
        desc: bool,
        lower_bound: Option<Key>,
        upper_bound: Option<Key>,
        output_delete: bool,
    ) -> Result<CloudStoreScanner> {
        tikv_util::set_current_region(self.snapshot.get_id());
        CloudStoreScanner::new(
            self.snapshot.clone(),
            desc,
            self.fill_cache,
            self.bypass_locks.clone(),
            self.start_ts,
            lower_bound,
            upper_bound,
            output_delete,
        )
    }
}

pub fn check_locks(
    lock_iter: &mut read::Iterator,
    bypass_locks: &TsSet,
    start_ts: u64,
    stats: &mut Statistics,
) -> mvcc::Result<()> {
    while lock_iter.valid() {
        let raw_key = lock_iter.key();
        let key = Key::from_raw(raw_key);
        let raw_key_len = raw_key.len();
        let val = lock_iter.val();
        stats.lock.next += 1;
        stats.lock.flow_stats.read_keys += 1;
        stats.lock.flow_stats.read_bytes += raw_key_len + val.len();
        stats.lock.processed_keys += 1;
        let lock = Lock::parse(val)?;
        Lock::check_ts_conflict(
            Cow::Borrowed(&lock),
            &key,
            start_ts.into(),
            bypass_locks,
            IsolationLevel::Si,
        )?;
        lock_iter.next();
    }
    Ok(())
}

fn verify_range(
    snap: &SnapAccess,
    lower_bound: Option<Key>,
    upper_bound: Option<Key>,
) -> Result<(Bytes, Bytes)> {
    let lower = if let Some(lower_key) = &lower_bound {
        let lower = Bytes::from(lower_key.to_raw()?);
        if lower.chunk() < snap.get_start_key() {
            range_error(snap, &lower_bound, &upper_bound)?;
        }
        lower
    } else {
        snap.get_start_key().to_vec().into()
    };
    let upper = if let Some(upper_key) = &upper_bound {
        let upper = Bytes::from(upper_key.to_raw()?);
        if upper.chunk() > snap.get_end_key() {
            range_error(snap, &lower_bound, &upper_bound)?;
        }
        upper
    } else {
        snap.get_end_key().to_vec().into()
    };
    Ok((lower, upper))
}

fn range_error(
    snap: &SnapAccess,
    lower_bound: &Option<Key>,
    upper_bound: &Option<Key>,
) -> Result<()> {
    REQUEST_EXCEED_BOUND.inc();
    let start = lower_bound.as_ref().map(|k| k.as_encoded().clone());
    let end = upper_bound.as_ref().map(|k| k.as_encoded().clone());
    let snap_start = Key::from_raw(snap.get_start_key());
    let snap_end = Key::from_raw(snap.get_end_key());
    Err(Error::from(ErrorInner::InvalidReqRange {
        start,
        end,
        lower_bound: Some(snap_start.into_encoded()),
        upper_bound: Some(snap_end.into_encoded()),
    }))
}

pub struct CloudStoreScanner {
    snap: SnapAccess,
    lock_iter: kvengine::read::Iterator,
    bypass_locks: TsSet,
    start_ts: u64,
    iter: kvengine::read::Iterator,
    stats: Statistics,
    is_started: bool,
    lower_bound: Bytes,
    upper_bound: Bytes,
    output_delete: bool,
}

impl CloudStoreScanner {
    pub fn new(
        snap: SnapAccess,
        desc: bool,
        fill_cache: bool,
        bypass_locks: TsSet,
        start_ts: u64,
        lower_bound: Option<Key>,
        upper_bound: Option<Key>,
        output_delete: bool,
    ) -> Result<Self> {
        let stats = Statistics::default();
        let lock_iter = snap.new_iterator(
            LOCK_CF,
            desc,
            false,
            Some(snap.get_mem_table_version()),
            fill_cache,
        );
        let iter = snap.new_iterator(WRITE_CF, desc, false, Some(start_ts), fill_cache);
        let (lower_bound, upper_bound) = verify_range(&snap, lower_bound, upper_bound)?;
        Ok(Self {
            snap,
            lock_iter,
            bypass_locks,
            start_ts,
            iter,
            stats,
            is_started: false,
            lower_bound,
            upper_bound,
            output_delete,
        })
    }
    fn init(&mut self) -> Result<()> {
        if self
            .lock_iter
            .set_range(self.lower_bound.clone(), self.upper_bound.clone())
        {
            self.stats.lock.seek += 1;
        };
        check_locks(
            &mut self.lock_iter,
            &self.bypass_locks,
            self.start_ts,
            &mut self.stats,
        )?;
        if self
            .iter
            .set_range(self.lower_bound.clone(), self.upper_bound.clone())
        {
            self.stats.write.seek += 1;
        }
        Ok(())
    }

    fn next_inner(&mut self) -> Result<Option<(Key, UserMeta, Value)>> {
        if self.is_started {
            self.iter.next();
        } else {
            self.init()?;
            self.is_started = true;

            add_snap_to_history(SnapHistoryItem {
                read_ts: self.start_ts,
                lower_bound: self.lower_bound.clone(),
                upper_bound: self.upper_bound.clone(),
                bypass_locks: self.bypass_locks.clone(),
                snap: self.snap.clone(),
            });
        }
        loop {
            if !self.iter.valid() {
                return Ok(None);
            }
            let iter_key = self.iter.key();
            let key_len = iter_key.len();
            let key = Key::from_raw(iter_key);
            let user_meta = UserMeta::from_slice(self.iter.user_meta());
            let val = self.iter.val();
            self.stats.write.next += 1;
            self.stats.write.flow_stats.read_keys += 1;
            self.stats.write.flow_stats.read_bytes += key_len + val.len();
            self.stats.write.processed_keys += 1;
            self.stats.processed_size += key_len + val.len();
            if !val.is_empty() || self.output_delete {
                let val = val.to_vec();

                if user_meta.commit_ts > self.start_ts {
                    self.snap.print_write_cf(self.start_ts);
                    panic!(
                        "next_inner: commit_ts > start_ts, key {}, user_meta {:?}, val {}, start_ts {}, iter {:?}",
                        &log_wrappers::Value::key(self.iter.key()),
                        user_meta,
                        &log_wrappers::Value::value(&val),
                        self.start_ts,
                        self.iter
                    );
                }

                return Ok(Some((key, user_meta, val)));
            }
            self.stats.write.next_tombstone += 1;
            // Skip delete record.
            self.iter.next();
            continue;
        }
    }

    pub fn next_with_user_meta(&mut self) -> Result<Option<(Key, UserMeta, Value)>> {
        self.next_inner()
    }
}

impl super::Scanner for CloudStoreScanner {
    fn next(&mut self) -> Result<Option<(Key, Value)>> {
        Ok(self.next_inner()?.map(|(key, _user_meta, val)| (key, val)))
    }

    fn met_newer_ts_data(&self) -> NewerTsCheckState {
        NewerTsCheckState::Unknown
    }

    fn take_statistics(&mut self) -> Statistics {
        std::mem::take(&mut self.stats)
    }

    fn reset_range(
        &mut self,
        desc: bool,
        lower_bound: Option<Key>,
        upper_bound: Option<Key>,
    ) -> Result<bool> {
        if self.iter.is_reverse() != desc {
            return Ok(false);
        }
        let (lower_bound, upper_bound) = verify_range(&self.snap, lower_bound, upper_bound)?;
        self.lower_bound = lower_bound;
        self.upper_bound = upper_bound;
        self.is_started = false;
        Ok(true)
    }
}

impl super::TxnEntryScanner for CloudStoreScanner {
    fn next_entry(&mut self) -> Result<Option<TxnEntry>> {
        Ok(self.next_inner()?.map(|(key, user_meta, val)| {
            let write_key = key.append_ts(TimeStamp::new(user_meta.commit_ts));
            let write_type = if val.is_empty() {
                WriteType::Delete
            } else {
                WriteType::Put
            };
            let (write, default_key, default_val) = if is_short_value(&val) {
                (
                    Write::new(write_type, user_meta.start_ts.into(), Some(val)),
                    vec![],
                    vec![],
                )
            } else {
                let default_key = write_key
                    .clone()
                    .truncate_ts()
                    .unwrap()
                    .append_ts(user_meta.start_ts.into());
                (
                    Write::new(write_type, user_meta.start_ts.into(), None),
                    default_key.into_encoded(),
                    val,
                )
            };
            TxnEntry::Commit {
                default: (default_key, default_val),
                write: (write_key.into_encoded(), write.as_ref().to_bytes()),
                old_value: OldValue::None,
            }
        }))
    }

    fn take_statistics(&mut self) -> Statistics {
        std::mem::take(&mut self.stats)
    }
}

impl<S: Snapshot> TxnEntryStore for CloudStore<S> {
    type Scanner = CloudStoreScanner;
    fn entry_scanner(
        &self,
        lower_bound: Option<Key>,
        upper_bound: Option<Key>,
        _after_ts: TimeStamp,
        output_delete: bool,
    ) -> Result<Self::Scanner> {
        self.scanner_inner(false, lower_bound, upper_bound, output_delete)
    }
}

#[cfg(test)]
mod cse_tests {
    use std::sync::Arc;

    use api_version::api_v2::KEYSPACE_PREFIX_LEN;
    use bytes::Bytes;
    use cloud_encryption::MasterKey;
    use futures_executor::block_on;
    use kvengine::{
        dfs,
        dfs::{Dfs, InMemFs},
        options, table,
        table::{
            file::InMemFile,
            memtable::{CfTable, WriteBatch},
            sstable::{L0Builder, L0Table, SsTable},
            ChecksumType, InnerKey, NoPrefixKey, TxnChunk, TxnChunkBuilder, TxnCtx, TxnFile,
            TxnFileId, Value, LZ4_COMPRESSION, OP_PUT,
        },
        util::test_util::KeyBuilder,
        Shard, ShardDataBuilder, ShardRange, SnapAccess, LOCK_CF,
    };
    use rfstore::store::RegionSnapshot;
    use test_util::init_log_for_test;
    use tikv_kv::Statistics;
    use txn_types::{Key, LockType, TimeStamp, TsSet};

    use crate::storage::{
        mvcc, txn,
        txn::{ErrorInner, Result},
        CloudStore, Store,
    };

    const KEYSPACE_ID: u32 = 1;

    #[test]
    fn test_check_locks() {
        init_log_for_test();

        let enable_inner_key_off = false;
        let table_id: i64 = 0x66;
        let shard_outer_start = hex::decode("780000017480000000000000665F72").unwrap();
        let shard_outer_end = hex::decode("78000001748000000000000067").unwrap();
        let lower_bound = hex::decode("780000017480000000000000665F728000000000000005").unwrap();
        let upper_bound = hex::decode("780000017480000000000000665F72FFFFFFFFFFFFFFFF00").unwrap();
        let start_ts: u64 = 451814633721823237;
        let base_ver: u64 = 500;
        let write_seq: u64 = 3152;

        let mut kb = KeyBuilder::new(KEYSPACE_ID, enable_inner_key_off, "t_");
        kb.set_table_id(table_id);
        let dfs: Arc<dyn Dfs> = Arc::new(InMemFs::new());

        let lower_bound_key = Key::from_raw(&lower_bound);
        let upper_bound_key = Key::from_raw(&upper_bound);

        let lock_txn_file = build_lock_txn_file(
            dfs.clone(),
            &kb,
            &shard_outer_start,
            &shard_outer_end,
            enable_inner_key_off,
        );
        let l0_table = build_l0_table(dfs.clone(), &kb);
        let l1_table = build_l1_table(&kb, dfs.clone());
        let shard = build_shard(
            &shard_outer_start,
            &shard_outer_end,
            enable_inner_key_off,
            base_ver,
            write_seq,
        );

        let data = ShardDataBuilder::new(shard.range.clone())
            .lock_txn_files(vec![lock_txn_file])
            .l0_tbls(vec![l0_table])
            .lv_tbls(LOCK_CF, 1, vec![l1_table])
            .build();
        shard.set_data(data);

        let snap = shard.new_snap_access();
        let mem_tbl = build_mem_tbl(&kb, &snap);
        let data = ShardDataBuilder::from_data(shard.get_data())
            .mem_tbls(vec![mem_tbl.clone()])
            .build();
        shard.set_data(data.clone());
        let snap = shard.new_snap_access();

        let mut stats = Statistics::default();
        let key7 = kb.i_to_outer_table_key(7);
        let key7_ts: u64 = 451814633721823237;

        // Check txn file lock.
        {
            let store = CloudStore::new(
                RegionSnapshot::from_snapshot(snap.clone()),
                start_ts,
                TsSet::default(),
                false,
            );

            let res = store.get(&Key::from_raw(&key7), &mut stats);
            assert_is_txn_file_locked(res, &key7, key7_ts, "get");

            let res = store.check_locks_in_range(&lower_bound, &upper_bound);
            assert_is_txn_file_locked(res, &key7, key7_ts, "check_locks_in_range");

            let mut scanner = store
                .scanner(
                    false,
                    false,
                    false,
                    Some(lower_bound_key.clone()),
                    Some(upper_bound_key.clone()),
                )
                .unwrap();
            let res = scanner.init();
            assert_is_txn_file_locked(res, &key7, key7_ts, "scan");
        }

        // Write more locks to mem table.
        write_more_mem_data(&kb, &snap, &mem_tbl, start_ts);
        let snap = shard.new_snap_access();

        // Should get the same txn file lock as the new locks are newer than mem table
        // version.
        {
            let store = CloudStore::new(
                RegionSnapshot::from_snapshot(snap.clone()),
                start_ts,
                TsSet::default(),
                false,
            );

            let res = store.get(&Key::from_raw(&key7), &mut stats);
            assert_is_txn_file_locked(res, &key7, key7_ts, "more-get");

            let res = store.check_locks_in_range(&lower_bound, &upper_bound);
            assert_is_txn_file_locked(res, &key7, key7_ts, "more-check_locks_in_range");

            let mut scanner = store
                .scanner(
                    false,
                    false,
                    false,
                    Some(lower_bound_key.clone()),
                    Some(upper_bound_key.clone()),
                )
                .unwrap();
            let res = scanner.init();
            assert_is_txn_file_locked(res, &key7, key7_ts, "more-scan");
        }

        // Commit the txn file, and change to larger mem table version.
        // `start_ts` is unchanged.
        // The normal locks should be ignored as `min_commit_ts` > `start_ts`.
        {
            let data = ShardDataBuilder::from_data(data)
                .lock_txn_files(vec![])
                .build();
            shard.set_data(data);
            shard.set_write_sequence(write_seq + 10000);
            let snap = shard.new_snap_access();

            let store = CloudStore::new(
                RegionSnapshot::from_snapshot(snap.clone()),
                start_ts,
                TsSet::default(),
                false,
            );

            store.get(&Key::from_raw(&key7), &mut stats).unwrap();
            store
                .check_locks_in_range(&lower_bound, &upper_bound)
                .unwrap();

            let mut scanner = store
                .scanner(
                    false,
                    false,
                    false,
                    Some(lower_bound_key.clone()),
                    Some(upper_bound_key.clone()),
                )
                .unwrap();
            scanner.init().unwrap();
        }
    }

    fn build_lock_txn_file(
        dfs: Arc<dyn Dfs>,
        kb: &KeyBuilder,
        outer_start: &[u8],
        outer_end: &[u8],
        enable_inner_key_off: bool,
    ) -> TxnFile {
        let keys = [3, 7];
        let ver = 3344;
        let chunk_id = 100;
        let start_ts = 451814633721823237;

        let mut builder =
            TxnChunkBuilder::new(chunk_id, 10, None, KEYSPACE_ID, enable_inner_key_off);
        for i in keys {
            builder.add_entry(
                NoPrefixKey(&kb.i_to_table_key(i)),
                OP_PUT,
                kb.i_to_val_with_ver(i, ver).as_bytes(),
            );
        }
        let mut chunk_data = vec![];
        builder.finish(&mut chunk_data);

        let opts = dfs::Options::default().with_type(dfs::FileType::TxnChunk);
        block_on(dfs.create(chunk_id, chunk_data.clone().into(), opts)).unwrap();

        let chunk_file = Arc::new(InMemFile::new(chunk_id, chunk_data.into()));
        let txn_chunk = TxnChunk::new(chunk_file, None, None).unwrap();

        let id = TxnFileId::new(1, 1, start_ts);
        let lower_bound = InnerKey::from_outer_key(
            outer_start,
            KEYSPACE_PREFIX_LEN * enable_inner_key_off as usize,
        );
        let upper_bound = InnerKey::from_outer_key(
            outer_end,
            KEYSPACE_PREFIX_LEN * enable_inner_key_off as usize,
        );
        let mut lock = i_to_lock(keys[0], ver, start_ts, kb);
        lock.is_txn_file = true;
        lock.min_commit_ts = TimeStamp::zero();
        let lock_val_prefix = lock.to_bytes();
        let txn_ctx = TxnCtx::new(
            Default::default(),
            lock_val_prefix.into(),
            ver,
            lower_bound,
            upper_bound,
        );
        TxnFile::new(id, vec![txn_chunk], txn_ctx).unwrap()
    }

    fn assert_is_txn_file_locked<T: std::fmt::Debug>(
        res: Result<T>,
        key: &[u8],
        start_ts: u64,
        msg: &str,
    ) {
        let Err(txn::Error(box ErrorInner::Mvcc(mvcc::Error(box mvcc::ErrorInner::KeyIsLocked(
            lock_info,
        ))))) = res
        else {
            panic!("{}: expect key is locked, but got {:?}", msg, res);
        };
        assert_eq!(lock_info.key.as_slice(), key);
        assert_eq!(lock_info.lock_version, start_ts);
        assert!(lock_info.is_txn_file);
    }

    fn build_mem_tbl(kb: &KeyBuilder, snap: &SnapAccess) -> CfTable {
        let data = [
            // i, ver, is_deleted, start_ts
            (5, 3342, true, 0),
            (9, 3342, true, 0),
            (9, 3348, false, 451814633761669130),
            (9, 3350, false, 451814633761669130),
            (9, 3353, true, 0),
        ];

        let mem_tbl = CfTable::new();
        write_mem_tbl(kb, snap, &mem_tbl, &data);
        mem_tbl
    }

    /// Write more mem data with:
    /// 1. Same keys with lock_txn_file, but bigger version.
    /// 2. Not deleted.
    /// 3. `min_commit_ts` > `start_ts.
    fn write_more_mem_data(kb: &KeyBuilder, snap: &SnapAccess, mem_tbl: &CfTable, start_ts: u64) {
        let data = [(3, 4000, false, start_ts), (7, 4000, false, start_ts)];
        write_mem_tbl(kb, snap, mem_tbl, &data);
    }

    fn write_mem_tbl(
        kb: &KeyBuilder,
        snap: &SnapAccess,
        mem_tbl: &CfTable,
        data: &[(
            usize, // i
            u64,   // ver
            bool,  // is_deleted
            u64,   // start_ts
        )],
    ) {
        let mut wb = WriteBatch::new();
        for &(i, ver, is_deleted, start_ts) in data {
            let key = kb.i_to_inner_table_key(i);
            if is_deleted {
                wb.put(key.as_ref(), table::BIT_DELETE, &[], ver, &[]);
            } else {
                let lock = i_to_lock(i, ver, start_ts, kb);
                wb.put(key.as_ref(), 0, &[], ver, &lock.to_bytes());
            }
        }
        mem_tbl
            .get_cf(LOCK_CF)
            .put_batch(&mut wb, Some(snap), LOCK_CF);
    }

    fn build_l0_table(dfs: Arc<dyn Dfs>, kb: &KeyBuilder) -> L0Table {
        let data = [
            (0, 3340, true, 0u64),
            (1, 3339, true, 0),
            (5, 3341, false, 451814633708716033),
            (9, 3341, false, 451814633708716033),
        ];
        let file_id = 1000;

        let mut builder = L0Builder::new(file_id, 1024, 3340, ChecksumType::Crc32, None);
        for (i, ver, is_deleted, start_ts) in data {
            let key = kb.i_to_inner_table_key(i);
            if is_deleted {
                let val = Value::new_tombstone(ver);
                builder.add(LOCK_CF, key.as_ref(), &val, None);
            } else {
                let lock = i_to_lock(i, ver, start_ts, kb);
                let val_buf = Value::encode_buf(0, &[], ver, &lock.to_bytes());
                let val = Value::decode(&val_buf);
                builder.add(LOCK_CF, key.as_ref(), &val, None);
            }
        }
        let (_, data) = builder.finish();
        let opts = dfs::Options::default();
        let runtime = dfs.get_runtime();
        runtime
            .block_on(dfs.create(file_id, data.clone(), opts))
            .unwrap();
        let file = Arc::new(InMemFile::new(file_id, data));
        L0Table::new(file, None, false, None).unwrap().unwrap()
    }

    fn build_l1_table(kb: &KeyBuilder, dfs: Arc<dyn Dfs>) -> SsTable {
        let data = [
            (0, 3294, false, 451814633590751237u64),
            (1, 3294, false, 451814633590751237),
            (2, 2906, true, 0),
            (3, 2732, true, 0),
            (4, 2820, true, 0),
            (5, 3247, true, 0),
            (6, 3189, true, 0),
            (7, 3113, true, 0),
            (8, 3255, true, 0),
            (9, 3286, true, 0),
        ];
        let file_id = 2000;

        let mut builder = table::sstable::builder::Builder::new(
            file_id,
            1024,
            LZ4_COMPRESSION,
            3,
            ChecksumType::Crc32,
            None,
        );
        for (i, ver, is_deleted, start_ts) in data {
            let key = kb.i_to_inner_table_key(i);
            if is_deleted {
                let val = table::Value::new_tombstone(ver);
                builder.add(key.as_ref(), &val, None);
            } else {
                let lock = i_to_lock(i, ver, start_ts, kb);
                let val_buf = Value::encode_buf(0, &[], ver, &lock.to_bytes());
                let val = Value::decode(&val_buf);
                builder.add(key.as_ref(), &val, None);
            }
        }
        let mut data_buf = Vec::new();
        builder.finish(0, &mut data_buf);
        let data = Bytes::from(data_buf);
        let opts = dfs::Options::default();
        let runtime = dfs.get_runtime();
        runtime
            .block_on(dfs.create(file_id, data.clone(), opts))
            .unwrap();
        let file = InMemFile::new(file_id, data);
        SsTable::new(Arc::new(file), None, true, None).unwrap()
    }

    fn build_shard(
        outer_start: &[u8],
        outer_end: &[u8],
        enable_inner_key_off: bool,
        base_ver: u64,
        write_seq: u64,
    ) -> Shard {
        let engine_id = 1;
        let shard_id = 1;
        let shard_ver = 10;

        let master_key = MasterKey::new(&[1u8; 32]);
        let range = ShardRange::new(
            outer_start,
            outer_end,
            KEYSPACE_PREFIX_LEN * enable_inner_key_off as usize,
        );
        let opt = Arc::new(options::Options::default());

        let props = kvenginepb::Properties {
            shard_id,
            ..Default::default()
        };
        let shard = Shard::new(engine_id, &props, shard_ver, range, opt, &master_key);
        shard.set_base_version(base_ver);
        shard.set_write_sequence(write_seq);
        shard
    }

    fn i_to_lock(i: usize, ver: u64, start_ts: u64, kb: &KeyBuilder) -> txn_types::Lock {
        txn_types::Lock::new(
            LockType::Put,
            kb.i_to_outer_table_key(i),
            TimeStamp::from(start_ts),
            3000,
            Some(kb.i_to_val_with_ver(i, ver).into_bytes()),
            TimeStamp::zero(),
            10,
            TimeStamp::from(start_ts + 1),
        )
    }
}
