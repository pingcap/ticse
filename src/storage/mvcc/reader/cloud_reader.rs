// Copyright 2022 TiKV Project Authors. Licensed under Apache-2.0.

use std::sync::Arc;

use bytes::Bytes;
use kvengine::{UserMeta, EXTRA_CF, LOCK_CF, WRITE_CF};
use kvproto::errorpb::{self, EpochNotMatch, StaleCommand};
use raftstore::store::TxnExt;
use txn_types::{Key, Lock, OldValue, TimeStamp, Value, Write, WriteType};

use crate::storage::{
    kv::Error as KvError,
    mvcc::{metrics::EXTRA_CF_SCAN_ITERATIONS, Result, TxnCommitRecord},
};

// context for scanning in-memory pessimistic locks.
#[derive(Clone)]
pub struct InMemoryLockContext {
    pub txn_ext: Arc<TxnExt>,
    pub term: u64,
    pub version: u64,
}

impl InMemoryLockContext {
    fn check_term_version_status(
        &self,
        locks: &raftstore::store::PeerPessimisticLocks,
    ) -> Result<()> {
        if self.term != 0 && locks.term != self.term {
            let mut err = errorpb::Error::default();
            err.set_stale_command(StaleCommand::default());
            return Err(KvError::from(err).into());
        }
        if self.version != 0 && locks.version != self.version {
            let mut err = errorpb::Error::default();
            err.set_epoch_not_match(EpochNotMatch::default());
            return Err(KvError::from(err).into());
        }
        Ok(())
    }
}

#[derive(Debug)]
pub(crate) struct LockSourceProbe {
    pub source: &'static str,
    pub source_file_id: Option<u64>,
    pub mem_table_checked: u8,
    pub l0_checked: u8,
    pub ln_checked: u8,
    pub has_visible_lock: bool,
    pub lock: Option<Lock>,
}

pub struct CloudReader {
    snapshot: kvengine::SnapAccess,
    fill_cache: bool,
    pub statistics: tikv_kv::Statistics,
    /// Cached EXTRA_CF iterator for reuse across multiple conflict checks
    cached_extra_cf_iter: Option<kvengine::read::Iterator>,
}

impl CloudReader {
    pub fn new(snapshot: kvengine::SnapAccess, fill_cache: bool) -> Self {
        Self {
            snapshot,
            fill_cache,
            statistics: tikv_kv::Statistics::default(),
            cached_extra_cf_iter: None,
        }
    }

    fn add_iter_phase_scan_stats(
        cf_stats: &mut tikv_kv::CfStatistics,
        stats: kvengine::table::IteratorScanStats,
        is_seek_phase: bool,
    ) {
        if is_seek_phase {
            cf_stats.seek_merged_next += stats.merged_next;
            cf_stats.seek_merged_next_version += stats.merged_next_version;
            cf_stats.seek_merge_child_next += stats.merge_child_next;
            cf_stats.seek_merge_child_next_version += stats.merge_child_next_version;
            cf_stats.seek_leaf_next += stats.leaf_next;
            cf_stats.seek_leaf_next_version += stats.leaf_next_version;
            cf_stats.seek_table_next += stats.table_next;
            cf_stats.seek_memtable_next += stats.memtable_next;
            cf_stats.seek_txn_file_next += stats.txn_file_next;
            cf_stats.seek_concat_table_switch += stats.concat_table_switch;
        } else {
            cf_stats.next_merged_next += stats.merged_next;
            cf_stats.next_merged_next_version += stats.merged_next_version;
            cf_stats.next_merge_child_next += stats.merge_child_next;
            cf_stats.next_merge_child_next_version += stats.merge_child_next_version;
            cf_stats.next_leaf_next += stats.leaf_next;
            cf_stats.next_leaf_next_version += stats.leaf_next_version;
            cf_stats.next_table_next += stats.table_next;
            cf_stats.next_memtable_next += stats.memtable_next;
            cf_stats.next_txn_file_next += stats.txn_file_next;
            cf_stats.next_concat_table_switch += stats.concat_table_switch;
        }
    }

    fn collect_lock_iter_scan_stats(&mut self, lock_iter: &mut kvengine::read::Iterator) {
        let iter_stats = lock_iter.take_scan_stats();
        let lock_stats = &mut self.statistics.lock;
        Self::add_iter_phase_scan_stats(lock_stats, iter_stats.next, false);
        Self::add_iter_phase_scan_stats(lock_stats, iter_stats.seek, true);
        lock_stats.next_tombstone += iter_stats.next_tombstone;
        lock_stats.seek_tombstone += iter_stats.seek_tombstone;
        lock_stats.next_invisible_version += iter_stats.next_invisible_version;
        lock_stats.seek_invisible_version += iter_stats.seek_invisible_version;
    }

    fn get_commit_by_item(
        user_meta: &UserMeta,
        value: &[u8],
        start_ts: TimeStamp,
    ) -> Option<TxnCommitRecord> {
        if user_meta.start_ts == start_ts.into_inner() {
            let (write_type, short_value) = if value.is_empty() {
                (WriteType::Delete, None)
            } else {
                (WriteType::Put, Some(value.to_vec()))
            };
            let write = Write::new(write_type, TimeStamp::new(user_meta.start_ts), short_value);
            return Some(TxnCommitRecord::SingleRecord {
                commit_ts: TimeStamp::new(user_meta.commit_ts),
                write,
            });
        }
        None
    }

    fn classify_lock_source(
        path: &kvengine::read::AccessPath,
        access_details: &kvengine::read::AccessDetails,
        parsed_lock: Option<&Lock>,
    ) -> (&'static str, Option<u64>) {
        if path.ln > 0 {
            ("sst_ln", access_details.ln_file_id)
        } else if path.l0 > 0 {
            ("sst_l0", access_details.l0_file_id)
        } else if path.mem_table > 0 {
            ("memtable", None)
        } else if parsed_lock.map(|l| l.is_txn_file).unwrap_or(false) {
            ("txn_file", None)
        } else {
            ("unknown", None)
        }
    }

    pub(crate) fn probe_lock_source(&self, key: &Key) -> Result<LockSourceProbe> {
        let raw_key = key.to_raw()?;
        let item = self.snapshot.get(LOCK_CF, &raw_key, 0);
        let has_visible_lock = !item.is_deleted() && item.value_len() > 0;
        let parsed_lock = if has_visible_lock {
            Some(Lock::parse(item.get_value())?)
        } else {
            None
        };
        let access_details = self
            .snapshot
            .get_access_details(LOCK_CF, &raw_key, &item.path);
        let (source, source_file_id) =
            Self::classify_lock_source(&item.path, &access_details, parsed_lock.as_ref());
        Ok(LockSourceProbe {
            source,
            source_file_id,
            mem_table_checked: item.path.mem_table,
            l0_checked: item.path.l0,
            ln_checked: item.path.ln,
            has_visible_lock,
            lock: parsed_lock,
        })
    }

    /// Note: This method is also used by resolving locks during restoring
    /// keyspace.
    #[maybe_async::both]
    pub async fn get_txn_commit_record(
        &mut self,
        key: &Key,
        start_ts: TimeStamp,
    ) -> Result<TxnCommitRecord> {
        let raw_key = key.to_raw()?;
        let item = self.snapshot.get(WRITE_CF, &raw_key, 0).await;
        if item.user_meta_len() > 0 {
            let user_meta = UserMeta::from_slice(item.user_meta());
            if let Some(record) = Self::get_commit_by_item(&user_meta, item.get_value(), start_ts) {
                return Ok(record);
            }
        }
        let mut data_iter = self
            .snapshot
            .new_iterator(WRITE_CF, false, true, None, self.fill_cache)
            .await;
        let mut next_key = Vec::with_capacity(raw_key.len() + 1);
        next_key.extend_from_slice(&raw_key);
        next_key.push(0);
        data_iter
            .set_range(Bytes::from(raw_key), Bytes::from(next_key))
            .await;
        while data_iter.valid() {
            debug_assert!(!kvengine::table::is_deleted(data_iter.meta()));
            // TODO: remove this check, iterator should not return deleted records.
            if kvengine::table::is_deleted(data_iter.meta()) {
                break;
            }

            let user_meta = UserMeta::from_slice(data_iter.user_meta());
            if user_meta.commit_ts < start_ts.into_inner() {
                // A transaction's commit_ts must be greater than start_ts, if current commit_ts
                // is already smaller than the start_ts, we don't need to look for older
                // version.
                break;
            }
            if let Some(record) = Self::get_commit_by_item(&user_meta, data_iter.val(), start_ts) {
                return Ok(record);
            }
            data_iter.next().await;
        }
        match self.get_extra(key, start_ts) {
            Some((commit_ts, write)) => Ok(TxnCommitRecord::SingleRecord { commit_ts, write }),
            None => Ok(TxnCommitRecord::None {
                overlapped_write: None,
            }),
        }
    }

    /// Find transaction status records using optimal strategy based on search
    /// criteria.
    /// Check for write conflicts in EXTRA_CF.
    /// Returns the first conflict found (either self-rollback or newer write).
    /// Always checks for self-rollback first (ExactMatch) before checking newer
    /// writes.
    ///
    /// # Parameters
    /// - `start_ts`: The start_ts of the transaction to be checked for
    ///   self-rollback
    /// - `max_allowed_write`: Exclusive threshold - any write with commit_ts >
    ///   this value is a conflict
    pub fn find_extra_cf_conflict_record(
        &mut self,
        key: &Key,
        start_ts: Option<TimeStamp>,
        max_allowed_write: Option<TimeStamp>,
    ) -> Result<Option<UserMeta>> {
        match (start_ts, max_allowed_write) {
            (Some(start_ts), None) => self.check_self_rollback(key, start_ts),
            _ => self.scan_extra_cf_for_write_conflict(key, start_ts, max_allowed_write),
        }
    }

    /// Check for self-rollback using point lookup optimization.
    ///
    /// Note: EXTRA_CF uses raw keys with encoded start_ts suffix (raw_key +
    /// reversed_start_ts), unlike WRITE_CF/LOCK_CF which use raw keys with
    /// timestamp as separate parameter. This encoding ensures consistent
    /// ordering across region splits/merges.
    fn check_self_rollback(&mut self, key: &Key, start_ts: TimeStamp) -> Result<Option<UserMeta>> {
        let raw_key = key.to_raw()?;
        let extra_key = kvengine::encode_extra_txn_status_key(&raw_key, start_ts.into_inner());
        let item = self.snapshot.get(EXTRA_CF, &extra_key, 0);

        // Check if key exists: non-existent keys return items with user_meta_len == 0
        if !item.exists() {
            return Ok(None);
        }

        let user_meta = UserMeta::from_slice(item.user_meta());
        Ok(Some(user_meta))
    }

    /// Scan EXTRA_CF for write conflicts.
    /// Returns immediately upon finding the first conflict.
    fn scan_extra_cf_for_write_conflict(
        &mut self,
        key: &Key,
        start_ts: Option<TimeStamp>,
        max_allowed_write: Option<TimeStamp>,
    ) -> Result<Option<UserMeta>> {
        let raw_key = key.to_raw()?;

        // Try to reuse cached iterator, otherwise create new one
        let mut extra_iter = self.cached_extra_cf_iter.take().unwrap_or_else(|| {
            self.snapshot
                .new_iterator(EXTRA_CF, false, false, None, self.fill_cache)
        });
        extra_iter.seek(&raw_key);

        let mut iterations = 0usize;
        // Raw keys can interleave in the EXTRA CF.
        // This loop handles it well by checking the prefix and the length match.
        // NOTE: raw keys in EXTRA CF must not interleave. This depends on the
        // property that all TiDB keys are mem-comparable, i.e. their order won't change
        // when appending a ts. In other words, no key can be a prefix of
        // another key.
        while extra_iter.valid() && extra_iter.key().starts_with(&raw_key) {
            // Protective check: find a key prefixed by raw_key with wrong
            // length (implies possible interleaving)
            if extra_iter.key().len() != raw_key.len() + 8 {
                error!(
                    "Key prefix violation implies possible interleaving in EXTRA CF! Found key prefixed by raw_key but with wrong length. Expected: raw_key({} bytes) + timestamp(8 bytes) = {} bytes, but found {} bytes. Raw key: {}, Found key: {}",
                    raw_key.len(),
                    raw_key.len() + 8,
                    extra_iter.key().len(),
                    log_wrappers::Value::key(raw_key.as_slice()),
                    log_wrappers::Value::value(extra_iter.key())
                );
            }

            let um = UserMeta::from_slice(extra_iter.user_meta());
            let record_start_ts = TimeStamp::new(um.start_ts);
            iterations += 1;

            // Priority 1: Check for self-rollback (exact match)
            // Note: Self-rollback does not necessarily precede newer writes
            if let Some(target_start_ts) = start_ts
                && um.is_rollback()
                && record_start_ts == target_start_ts
            {
                EXTRA_CF_SCAN_ITERATIONS.observe(iterations as f64);
                // Cache iterator for potential reuse
                self.cached_extra_cf_iter = Some(extra_iter);
                return Ok(Some(um));
            }

            // Priority 2: Check for newer conflicts (only `Op_Lock` records, not Rollbacks)
            if let Some(threshold) = max_allowed_write {
                if !um.is_rollback() && um.commit_ts > threshold.into_inner() {
                    EXTRA_CF_SCAN_ITERATIONS.observe(iterations as f64);
                    // Cache iterator for potential reuse
                    self.cached_extra_cf_iter = Some(extra_iter);
                    return Ok(Some(um));
                }
            }
            extra_iter.next();
        }
        EXTRA_CF_SCAN_ITERATIONS.observe(iterations as f64);
        // Cache iterator for potential reuse
        self.cached_extra_cf_iter = Some(extra_iter);
        Ok(None)
    }

    // do not use it for conflict check, use `check_write_conflict_in_extra_cf`
    // instead.
    fn get_extra(&mut self, key: &Key, start_ts: TimeStamp) -> Option<(TimeStamp, Write)> {
        let raw_key = key.to_raw().unwrap();
        let extra_key = kvengine::encode_extra_txn_status_key(&raw_key, start_ts.into_inner());
        let item = self.snapshot.get(EXTRA_CF, &extra_key, 0);
        if !item.exists() {
            return None;
        }
        let user_meta = UserMeta::from_slice(item.user_meta());
        Some(if user_meta.is_rollback() {
            (start_ts, Write::new(WriteType::Rollback, start_ts, None))
        } else {
            (
                user_meta.commit_ts.into(),
                Write::new(WriteType::Lock, start_ts, None),
            )
        })
    }

    pub fn load_lock(&mut self, key: &Key) -> Result<Option<Lock>> {
        let raw_key = key.to_raw().unwrap();
        let item = self.snapshot.get(LOCK_CF, &raw_key, 0);
        self.statistics.lock.get += 1;
        self.statistics.lock.flow_stats.read_keys += 1;
        self.statistics.lock.flow_stats.read_bytes += item.value_len();
        self.statistics.lock.processed_keys += 1;
        if item.value_len() == 0 {
            return Ok(None);
        }
        let lock = Lock::parse(item.get_value())?;
        Ok(Some(lock))
    }

    #[maybe_async::both]
    pub async fn get(
        &mut self,
        key: &Key,
        ts: TimeStamp,
        _gc_fence_limit: Option<TimeStamp>,
    ) -> Result<Option<Value>> {
        let raw_key = key.to_raw()?;
        let item = self.snapshot.get(WRITE_CF, &raw_key, ts.into_inner()).await;
        self.statistics.write.get += 1;
        self.statistics.write.flow_stats.read_bytes += raw_key.len() + item.value_len();
        self.statistics.write.flow_stats.read_keys += 1;
        self.statistics.write.processed_keys += 1;
        self.statistics.processed_size += raw_key.len() + item.value_len();
        if item.value_len() > 0 {
            return Ok(Some(item.get_value().to_vec()));
        }
        Ok(None)
    }

    #[maybe_async::both]
    pub async fn get_write(
        &mut self,
        key: &Key,
        ts: TimeStamp,
        _gc_fence_limit: Option<TimeStamp>,
    ) -> Result<Option<Write>> {
        self.seek_write(key, ts)
            .await
            .map(|opt| opt.map(|(_, write)| write))
    }

    #[maybe_async::both]
    pub async fn scan_write_for_key(
        &mut self,
        key: &Key,
        ts: TimeStamp,
    ) -> Result<Vec<(TimeStamp, Write)>> {
        let raw_key = key.to_raw()?;
        let mut res = vec![];
        let mut cursor = self
            .snapshot
            .new_iterator(WRITE_CF, false, true, None, self.fill_cache)
            .await;
        cursor.seek(&raw_key).await;

        while cursor.valid() {
            if cursor.key() != raw_key {
                break;
            }
            if !cursor.user_meta().is_empty() {
                let user_meta = UserMeta::from_slice(cursor.user_meta());
                // only keep the write whose commit ts less or equal than required ts.
                if user_meta.commit_ts <= ts.into_inner() {
                    let parsed = parse_write(&user_meta, cursor.val());
                    res.push(parsed);
                }
            }
            cursor.next().await;
        }
        Ok(res)
    }

    #[maybe_async::both]
    pub async fn seek_write(
        &mut self,
        key: &Key,
        ts: TimeStamp,
    ) -> Result<Option<(TimeStamp, Write)>> {
        let raw_key = key.to_raw()?;
        let item = self.snapshot.get(WRITE_CF, &raw_key, ts.into_inner()).await;
        self.statistics.write.seek += 1;
        self.statistics.write.flow_stats.read_keys += 1;
        self.statistics.write.flow_stats.read_bytes += raw_key.len() + item.value_len();
        self.statistics.write.processed_keys += 1;
        self.statistics.processed_size += raw_key.len() + item.value_len();
        if item.user_meta_len() > 0 {
            let user_meta = UserMeta::from_slice(item.user_meta());
            let (commit_ts, write) = parse_write(&user_meta, item.get_value());
            return Ok(Some((commit_ts, write)));
        }
        Ok(None)
    }

    #[maybe_async::both]
    #[inline(always)]
    pub async fn get_old_value(
        &mut self,
        key: &Key,
        start_ts: TimeStamp,
        prev_write: Option<Write>,
    ) -> Result<OldValue> {
        if let Some(write) = prev_write {
            if write.write_type == WriteType::Delete {
                return Ok(OldValue::None);
            }
            // Locks and Rolbacks are stored in extra CF, will not be seeked by seek_write.
            assert_eq!(write.write_type, WriteType::Put);
            return Ok(OldValue::value(write.short_value.unwrap()));
        }
        let raw_key = key.to_raw()?;
        let item = self
            .snapshot
            .get(WRITE_CF, &raw_key, start_ts.into_inner())
            .await;
        if item.value_len() > 0 {
            return Ok(OldValue::value(item.get_value().to_vec()));
        }
        Ok(OldValue::None)
    }

    fn create_lock_iter_on_range(
        &mut self,
        start: Option<&Key>,
        end: Option<&Key>,
    ) -> Result<kvengine::read::Iterator> {
        let mut lock_iter =
            self.snapshot
                .new_iterator(LOCK_CF, false, false, None, self.fill_cache);
        let lower_bound: Bytes = if let Some(start) = start {
            Bytes::from(start.to_raw()?)
        } else {
            self.snapshot.clone_start_key()
        };
        let upper_bound: Bytes = if let Some(end) = end {
            Bytes::from(end.to_raw()?)
        } else {
            self.snapshot.clone_end_key()
        };
        if lock_iter.set_range(lower_bound, upper_bound) {
            self.statistics.lock.seek += 1;
        }
        self.collect_lock_iter_scan_stats(&mut lock_iter);
        Ok(lock_iter)
    }

    /// Scan locks that satisfies `filter(lock)` returns true, from the given
    /// start key `start`. At most `limit` locks will be returned. If
    /// `limit` is set to `0`, it means unlimited.
    ///
    /// Note: This only scans locks persisted in storage (LOCK_CF), not
    /// in-memory pessimistic locks. Use `SnapshotReader::scan_locks` for
    /// scanning both.
    ///
    /// The return type is `(locks, is_remain)`. `is_remain` indicates whether
    /// there MAY be remaining locks that can be scanned.
    pub fn scan_locks_from_storage<F>(
        &mut self,
        start: Option<&Key>,
        end: Option<&Key>,
        filter: F,
        limit: usize,
    ) -> Result<(Vec<(Key, Lock)>, bool)>
    where
        F: Fn(&Lock) -> bool,
    {
        let mut locks = vec![];
        let mut lock_iter = self.create_lock_iter_on_range(start, end)?;
        while lock_iter.valid() {
            let key = Key::from_raw(lock_iter.key());
            self.statistics.lock.flow_stats.read_keys += 1;
            self.statistics.lock.flow_stats.read_bytes += key.len();
            if let Some(end) = end {
                if key >= *end {
                    self.collect_lock_iter_scan_stats(&mut lock_iter);
                    return Ok((locks, false));
                }
            }
            let val = lock_iter.val();
            self.statistics.lock.flow_stats.read_bytes += val.len();
            let lock = Lock::parse(val)?;
            if filter(&lock) {
                self.statistics.lock.processed_keys += 1;
                locks.push((key, lock));
                if limit > 0 && locks.len() == limit {
                    self.collect_lock_iter_scan_stats(&mut lock_iter);
                    return Ok((locks, true));
                }
            }
            lock_iter.next();
            self.statistics.lock.next += 1;
        }
        self.collect_lock_iter_scan_stats(&mut lock_iter);
        Ok((locks, false))
    }

    /// Scans locks from both storage and optionally in-memory pessimistic
    /// locks.
    pub fn scan_locks<F>(
        &mut self,
        in_memory_lock_ctx: Option<InMemoryLockContext>,
        start: Option<&Key>,
        end: Option<&Key>,
        filter: F,
        limit: usize,
    ) -> Result<(Vec<(Key, Lock)>, bool)>
    where
        F: Fn(&Lock) -> bool,
    {
        let (memory_locks, memory_has_remain) = match in_memory_lock_ctx {
            Some(ctx) => {
                let locks = ctx.txn_ext.pessimistic_locks.read();
                ctx.check_term_version_status(&locks)?;

                // Pass filter directly to scan_locks to avoid scanning unnecessary locks.
                // The filter is adapted to work with PessimisticLock by converting to Lock.
                locks.scan_locks(start, end, |_key, lock| filter(&lock.to_lock()), limit)
            }
            None => (Vec::new(), false),
        };

        if memory_locks.is_empty() {
            return self.scan_locks_from_storage(start, end, filter, limit);
        }

        let mut lock_iter = self.create_lock_iter_on_range(start, end)?;
        let mut storage_iteration_finished = false;
        let mut next_pair_from_storage = || -> Result<Option<(Key, Lock)>> {
            // In case the next key is greater than `end`, the flag avoid parsing and
            // comparing more than once.
            if storage_iteration_finished {
                return Ok(None);
            }

            while lock_iter.valid() {
                let key = Key::from_raw(lock_iter.key());
                self.statistics.lock.flow_stats.read_keys += 1;
                self.statistics.lock.flow_stats.read_bytes += key.len();

                if let Some(end) = end
                    && key >= *end
                {
                    storage_iteration_finished = true;
                    self.collect_lock_iter_scan_stats(&mut lock_iter);
                    return Ok(None);
                }

                let val = lock_iter.val();
                let lock = Lock::parse(val)?;
                self.statistics.lock.flow_stats.read_bytes += val.len();

                // The initial state of the iterator is on the first element, and we don't call
                // `next` before retrieving the value; instead, it should be called before
                // returning.
                lock_iter.next();
                self.statistics.lock.next += 1;

                if filter(&lock) {
                    self.statistics.lock.processed_keys += 1;
                    self.collect_lock_iter_scan_stats(&mut lock_iter);
                    return Ok(Some((key, lock)));
                }
            }
            storage_iteration_finished = true;
            self.collect_lock_iter_scan_stats(&mut lock_iter);
            Ok(None)
        };

        let mut locks: Vec<(Key, Lock)> = Vec::with_capacity(limit.min(memory_locks.len()));
        let mut memory_iter = memory_locks.into_iter();
        let mut memory_pair = memory_iter.next();
        let mut storage_pair = next_pair_from_storage()?;

        let has_remain = loop {
            let next_key = match (memory_pair.as_ref(), storage_pair.as_ref()) {
                (Some((memory_key, _)), Some((storage_key, _))) => {
                    if storage_key <= memory_key {
                        let next_key = storage_pair.take().unwrap();
                        storage_pair = next_pair_from_storage()?;
                        next_key
                    } else {
                        let next_key = memory_pair.take().unwrap();
                        memory_pair = memory_iter.next();
                        next_key
                    }
                }
                (Some(_), None) => {
                    let next_key = memory_pair.take().unwrap();
                    memory_pair = memory_iter.next();
                    next_key
                }
                (None, Some(_)) => {
                    let next_key = storage_pair.take().unwrap();
                    storage_pair = next_pair_from_storage()?;
                    next_key
                }
                (None, None) => break memory_has_remain,
            };
            // The same key could exist in both memory and storage when there is ongoing
            // leader transfer, split or merge on this region. In this case, duplicated
            // keys should be ignored.
            if locks.is_empty() || locks.last().unwrap().0 != next_key.0 {
                locks.push(next_key);
            }
            if limit > 0 && locks.len() >= limit {
                break memory_pair.is_some() || storage_pair.is_some() || memory_has_remain;
            }
        };
        Ok((locks, has_remain))
    }

    /// Returns an arbitrary write that is newer than `ts`, or None if no such
    /// write exists.
    #[maybe_async::both]
    pub async fn get_newer_from_write_cf(
        &mut self,
        key: &Key,
        ts: TimeStamp,
    ) -> Result<Option<(TimeStamp, Write)>> {
        let raw_key = key.to_raw()?;
        let item = self
            .snapshot
            .get_newer(WRITE_CF, &raw_key, ts.into_inner())
            .await;
        if item.user_meta_len() > 0 {
            let user_meta = UserMeta::from_slice(item.user_meta());
            let (commit_ts, write) = parse_write(&user_meta, item.get_value());
            return Ok(Some((commit_ts, write)));
        }
        Ok(None)
    }

    /// Return the first committed key for which `start_ts` equals to `ts`
    // TODO: support async.
    pub fn seek_ts(&mut self, ts: TimeStamp) -> Result<Option<Key>> {
        let mut it = self
            .snapshot
            .new_iterator(WRITE_CF, false, true, None, self.fill_cache);
        it.rewind();
        while it.valid() {
            debug_assert!(!kvengine::table::is_deleted(it.meta()));
            // TODO: remove this check, iterator should not return deleted records.
            if kvengine::table::is_deleted(it.meta()) {
                it.next();
                continue;
            }
            let user_meta = UserMeta::from_slice(it.user_meta());
            if user_meta.start_ts == ts.into_inner() {
                return Ok(Some(Key::from_raw(it.key())));
            }
            it.next()
        }
        Ok(None)
    }

    pub fn get_extras(&mut self, key: &Key) -> Vec<(TimeStamp, Write)> {
        let raw_key = key.to_raw().unwrap();
        let mut writes = vec![];
        let mut extra_iter = self
            .snapshot
            .new_iterator(EXTRA_CF, false, false, None, true);
        extra_iter.seek(&raw_key);
        while extra_iter.valid() {
            if !extra_iter.key().starts_with(&raw_key) {
                break;
            }
            // Protective check: find a key prefixed by raw_key with wrong
            // length (implies possible interleaving)
            if extra_iter.key().len() != raw_key.len() + 8 {
                error!(
                    "Key prefix violation implies possible interleaving in EXTRA CF! Found key prefixed by raw_key but with wrong length. Expected: raw_key({} bytes) + timestamp(8 bytes) = {} bytes, but found {} bytes. Raw key: {}, Found key: {}",
                    raw_key.len(),
                    raw_key.len() + 8,
                    extra_iter.key().len(),
                    log_wrappers::Value::key(raw_key.as_slice()),
                    log_wrappers::Value::value(extra_iter.key())
                );
            }

            let um = UserMeta::from_slice(extra_iter.user_meta());
            let (ts, write_type) = if um.is_rollback() {
                (um.start_ts, WriteType::Rollback)
            } else {
                (um.commit_ts, WriteType::Lock)
            };
            writes.push((ts.into(), Write::new(write_type, um.start_ts.into(), None)));
            extra_iter.next();
        }
        writes
    }
}

pub fn parse_write(user_meta: &UserMeta, value: &[u8]) -> (TimeStamp, Write) {
    let commit_ts = user_meta.commit_ts;
    let write_type: WriteType;
    let short_value: Option<Value>;
    if value.is_empty() {
        write_type = WriteType::Delete;
        short_value = None;
    } else {
        write_type = WriteType::Put;
        short_value = Some(value.to_vec())
    }
    (
        TimeStamp::new(commit_ts),
        Write::new(write_type, TimeStamp::new(user_meta.start_ts), short_value),
    )
}
