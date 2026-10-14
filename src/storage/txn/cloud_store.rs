// Copyright 2022 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2022 PingCAP, Inc.

use std::{collections::VecDeque, marker::PhantomData};

use bytes::{Buf, Bytes};
use kvengine::{Item, LOCK_CF, SnapAccess, UserMeta, ValueCacheValue, WRITE_CF, read};
use kvproto::kvrpcpb::IsolationLevel;
use tikv_kv::{Snapshot, Statistics};
use tikv_util::{Either, txn_debug};
use txn_types::{
    Key, Lock, LockType, OldValue, ReadLockAction, SHORT_VALUE_MAX_LEN, TimeStamp, TsSet, Value,
    ValueEntry, Write, WriteType, is_short_value,
};

use crate::storage::{
    REQUEST_EXCEED_BOUND,
    config::ReadRescheduleOptions,
    mvcc,
    mvcc::NewerTsCheckState,
    txn::{Error, ErrorInner, Result, TxnEntry, TxnEntryStore},
};

enum PointGetResult<'a> {
    CommittedLock(ValueEntry),
    Write(Item<'a>),
}

impl<'a> PointGetResult<'a> {
    fn into_value(self) -> Option<Value> {
        match self {
            Self::CommittedLock(entry) if !entry.value.is_empty() => Some(entry.value),
            Self::CommittedLock(_) => None,
            Self::Write(item) if item.value_len() > 0 => Some(item.get_value().to_vec()),
            Self::Write(_) => None,
        }
    }

    fn into_value_entry(self) -> Result<Option<ValueEntry>> {
        match self {
            Self::CommittedLock(entry) if !entry.value.is_empty() => Ok(Some(entry)),
            Self::CommittedLock(_) => Ok(None),
            Self::Write(item) if item.value_len() == 0 => Ok(None),
            Self::Write(item) => {
                if item.user_meta_len() == 0 {
                    return Err(ErrorInner::Other(box_err!(
                        "CloudStore visible value is missing user metadata"
                    ))
                    .into());
                }
                let commit_ts = TimeStamp::new(UserMeta::from_slice(item.user_meta()).commit_ts);
                Ok(Some(ValueEntry::new(
                    item.get_value().to_vec(),
                    Some(commit_ts),
                )))
            }
        }
    }
}

pub struct CloudStore<S: Snapshot> {
    marker: PhantomData<S>,
    snapshot: kvengine::SnapAccess,
    value_cache: Option<kvengine::ValueCache>,
    start_ts: u64,
    bypass_locks: TsSet,
    access_locks: TsSet,
    fill_cache: bool,
    stats: Statistics,
    incremental_get_met_newer_ts_data: NewerTsCheckState,
    check_has_newer_ts_data: bool,
    read_reschedule_options: ReadRescheduleOptions,
}

#[maybe_async::async_trait]
impl<S: Snapshot> super::Store for CloudStore<S> {
    type Scanner = CloudStoreScanner;

    #[maybe_async]
    async fn get(&self, user_key: &Key, statistics: &mut Statistics) -> Result<Option<Value>> {
        txn_debug!(
            trace_event::types::Category::ReadDetails,
            "CloudStore::get entry";
            "key" => log_wrappers::Value::key(user_key.as_encoded()),
            "start_ts" => ?self.start_ts,
            "keyspace_id" => self.snapshot.get_keyspace_id(),
            "region_id" => self.snapshot.get_id()
        );

        // No need check newer ts data for normal get.
        let mut disable_newer_ts_check = NewerTsCheckState::Unknown;
        let result = Self::get_inner(
            user_key,
            &self.snapshot,
            self.start_ts,
            &self.bypass_locks,
            &self.access_locks,
            false,
            statistics,
            self.value_cache.as_ref(),
            &mut disable_newer_ts_check,
        )
        .await?
        .into_value();

        txn_debug!(
            trace_event::types::Category::ReadDetails,
            "CloudStore::get result";
            "key" => log_wrappers::Value::key(user_key.as_encoded()),
            "start_ts" => ?self.start_ts,
            "keyspace_id" => self.snapshot.get_keyspace_id(),
            "region_id" => self.snapshot.get_id(),
            "result" => ?result.as_ref().map(|v| log_wrappers::Value::value(v))
        );

        Ok(result)
    }

    #[maybe_async]
    async fn incremental_get(&mut self, user_key: &Key) -> Result<Option<Value>> {
        txn_debug!(
            trace_event::types::Category::ReadDetails,
            "CloudStore::incremental_get entry";
            "key" => log_wrappers::Value::key(user_key.as_encoded()),
            "start_ts" => ?self.start_ts,
            "keyspace_id" => self.snapshot.get_keyspace_id(),
            "region_id" => self.snapshot.get_id()
        );

        let stat = &mut self.stats;
        let result = Self::get_inner(
            user_key,
            &self.snapshot,
            self.start_ts,
            &self.bypass_locks,
            &self.access_locks,
            false,
            stat,
            self.value_cache.as_ref(),
            &mut self.incremental_get_met_newer_ts_data,
        )
        .await?
        .into_value();

        txn_debug!(trace_event::types::Category::ReadDetails,
            "CloudStore::incremental_get result";
            "key" => log_wrappers::Value::key(user_key.as_encoded()),
            "start_ts" => ?self.start_ts,
            "keyspace_id" => self.snapshot.get_keyspace_id(),
            "region_id" => self.snapshot.get_id(),
            "result" => ?result.as_ref().map(|v| log_wrappers::Value::value(v))
        );

        Ok(result)
    }

    #[maybe_async]
    async fn incremental_get_entry(
        &mut self,
        user_key: &Key,
        load_commit_ts: bool,
    ) -> Result<Option<ValueEntry>> {
        txn_debug!(
            trace_event::types::Category::ReadDetails,
            "CloudStore::incremental_get_entry entry";
            "key" => log_wrappers::Value::key(user_key.as_encoded()),
            "start_ts" => ?self.start_ts,
            "keyspace_id" => self.snapshot.get_keyspace_id(),
            "region_id" => self.snapshot.get_id(),
            "load_commit_ts" => load_commit_ts
        );

        let point_get_result = Self::get_inner(
            user_key,
            &self.snapshot,
            self.start_ts,
            &self.bypass_locks,
            &self.access_locks,
            load_commit_ts,
            &mut self.stats,
            self.value_cache.as_ref(),
            &mut self.incremental_get_met_newer_ts_data,
        )
        .await?;
        let result = if load_commit_ts {
            point_get_result.into_value_entry()?
        } else {
            point_get_result.into_value().map(ValueEntry::from_value)
        };
        debug_assert!(
            !load_commit_ts
                || result
                    .as_ref()
                    .is_none_or(|entry| entry.commit_ts.is_some()),
            "incremental_get_entry must return commit_ts when it is requested"
        );

        txn_debug!(
            trace_event::types::Category::ReadDetails,
            "CloudStore::incremental_get_entry result";
            "key" => log_wrappers::Value::key(user_key.as_encoded()),
            "start_ts" => ?self.start_ts,
            "keyspace_id" => self.snapshot.get_keyspace_id(),
            "region_id" => self.snapshot.get_id(),
            "result" => ?result
                .as_ref()
                .map(|entry| log_wrappers::Value::value(&entry.value)),
            "commit_ts" => ?result.as_ref().and_then(|entry| entry.commit_ts)
        );

        Ok(result)
    }

    fn incremental_get_take_statistics(&mut self) -> Statistics {
        std::mem::take(&mut self.stats)
    }

    fn incremental_get_statistics(&self) -> Statistics {
        self.stats.clone()
    }

    fn incremental_get_met_newer_ts_data(&self) -> NewerTsCheckState {
        self.incremental_get_met_newer_ts_data
    }

    async fn batch_get(
        &self,
        keys: &[Key],
        statistics: &mut Vec<Statistics>,
    ) -> Result<Vec<Result<Option<Value>>>> {
        self.trace_batch_get_entry(keys);
        let res_vec = super::store::batch_get_with_reschedule(
            self,
            keys,
            statistics,
            self.read_reschedule_options
                .batch_get_fairness_checkpoint_keys,
        )
        .await?;
        self.trace_batch_get_result(keys, &res_vec);
        Ok(res_vec)
    }

    #[maybe_async]
    async fn scanner(
        &mut self,
        desc: bool,
        _key_only: bool,
        check_has_newer_ts_data: bool,
        load_commit_ts: bool,
        lower_bound: Option<Key>,
        upper_bound: Option<Key>,
    ) -> Result<Self::Scanner> {
        txn_debug!(trace_event::types::Category::ReadDetails,
            "CloudStore::scanner entry";
            "desc" => desc,
            "start_ts" => ?self.start_ts,
            "keyspace_id" => self.snapshot.get_keyspace_id(),
            "region_id" => self.snapshot.get_id(),
            "lower_bound" => ?lower_bound,
            "upper_bound" => ?upper_bound
        );

        self.scanner_inner(
            desc,
            lower_bound,
            upper_bound,
            false,
            check_has_newer_ts_data,
            load_commit_ts,
        )
        .await
    }

    fn get_kvengine_snap(&self) -> Option<kvengine::SnapAccess> {
        Some(self.snapshot.clone())
    }

    fn is_snapshot_sync(&self) -> bool {
        self.snapshot.is_sync()
    }

    fn get_read_ts(&self) -> u64 {
        self.start_ts
    }

    #[inline]
    fn is_check_has_newer_ts_data(&self) -> bool {
        self.check_has_newer_ts_data
    }
}

impl<S: Snapshot> CloudStore<S> {
    /// Creates a CloudStore over a region snapshot.
    ///
    /// `check_has_newer_ts_data` must only be enabled for coprocessor requests
    /// whose response may be returned as cacheable. A checked incremental
    /// point get starts from `NotMetYet` and switches to `Met` if the read
    /// observes MVCC state newer than `start_ts`.
    ///
    /// `access_locks` contains the start timestamps of committed transactions
    /// whose conflicting Put or Delete locks can be read through. Each read
    /// operation decides whether it can honor the hints. Reads that require an
    /// exact commit timestamp cannot because the hint contains only start_ts.
    pub fn new(
        snapshot: S,
        start_ts: u64,
        bypass_locks: TsSet,
        access_locks: TsSet,
        fill_cache: bool,
        check_has_newer_ts_data: bool,
        read_reschedule_options: ReadRescheduleOptions,
    ) -> Self {
        Self {
            marker: PhantomData,
            snapshot: snapshot.get_kvengine_snap().unwrap().clone(),
            value_cache: snapshot.get_value_cache().cloned(),
            start_ts,
            bypass_locks,
            access_locks,
            fill_cache,
            stats: Statistics::default(),
            incremental_get_met_newer_ts_data: if check_has_newer_ts_data {
                NewerTsCheckState::NotMetYet
            } else {
                NewerTsCheckState::Unknown
            },
            check_has_newer_ts_data,
            read_reschedule_options,
        }
    }

    fn trace_batch_get_entry(&self, keys: &[Key]) {
        txn_debug!(trace_event::types::Category::ReadDetails,
            "CloudStore::batch_get entry";
            "keys_count" => keys.len(),
            "keys" => ?keys,
            "start_ts" => ?self.start_ts,
            "keyspace_id" => self.snapshot.get_keyspace_id(),
            "region_id" => self.snapshot.get_id()
        );
    }

    fn trace_batch_get_result(&self, keys: &[Key], results: &[Result<Option<Value>>]) {
        txn_debug!(trace_event::types::Category::ReadDetails,
            "CloudStore::batch_get result";
            "keys_count" => keys.len(),
            "start_ts" => ?self.start_ts,
            "keyspace_id" => self.snapshot.get_keyspace_id(),
            "region_id" => self.snapshot.get_id(),
            "result" => ?results.iter().map(|r| {
                match r {
                    Ok(Some(value)) => Ok(log_wrappers::Value::value(value)),
                    Ok(None) => Ok(log_wrappers::Value::value(b"")),
                    Err(e) => Err(e)
                }
            }).collect::<Vec<_>>()
        );
    }

    #[maybe_async::both]
    async fn get_inner<'a>(
        user_key: &Key,
        snap: &'a kvengine::SnapAccess,
        start_ts: u64,
        bypass_locks: &TsSet,
        access_locks: &TsSet,
        require_commit_ts: bool,
        statistics: &mut Statistics,
        value_cache: Option<&'a kvengine::ValueCache>,
        met_newer_ts_data: &mut NewerTsCheckState,
    ) -> mvcc::Result<PointGetResult<'a>> {
        tikv_util::set_current_region(snap.get_id());

        let raw_key = user_key.to_raw()?;
        if !snap.key_is_in_range(&raw_key) {
            // This path should be unreachable during normal request routing.
            // PR #1018 appears to have fixed the underlying issue and changed this fallback
            // from panicking to returning an empty result:
            // PR: https://github.com/tidbcloud/cloud-storage-engine/pull/1018
            // Issue: https://github.com/tidbcloud/cloud-storage-engine/issues/1017
            // This implementation returns KeyNotInRegion instead because an out-of-range
            // snapshot cannot prove that the key is absent. Returning an empty result could
            // cause a correctness issue, while a region error allows the caller to re-route
            // and retry the request if this invariant is ever violated again.
            let err = engine_traits::Error::NotInRange {
                key: raw_key.to_vec(),
                region_id: snap.get_id(),
                start: snap.get_start_key().to_vec(),
                end: snap.get_end_key().to_vec(),
            };
            error!("get key out of snapshot range"; "err" => %err, "start_ts" => start_ts);
            return Err(mvcc::ErrorInner::Kv(err.into()).into());
        }
        let item = snap.get(
            LOCK_CF,
            &raw_key,
            snap.get_mem_table_snap_version().into_inner(),
        );
        statistics.lock.get += 1;
        statistics.lock.flow_stats.read_keys += 1;
        statistics.lock.flow_stats.read_bytes += raw_key.len() + item.value_len();
        statistics.lock.processed_keys += 1;
        let has_lock = item.value_len() > 0;
        if has_lock {
            let lock = txn_types::LockWithValueRef::parse(item.get_value())?;
            // A lock makes the response timestamp-dependent even when the
            // current read timestamp can bypass it. TiDB's coprocessor cache
            // key intentionally ignores the read timestamp, so a later request
            // with the same payload could observe the lock after it commits or
            // resolves. Marking it uncacheable preserves the data-version
            // contract: unchanged snapshot version is enough only when no
            // newer MVCC state was hidden by this read timestamp.
            mark_met_newer_ts_data(met_newer_ts_data);
            match txn_types::check_lock_for_read(
                lock,
                user_key,
                TimeStamp::new(start_ts),
                bypass_locks,
                access_locks,
                require_commit_ts,
                IsolationLevel::Si,
            )? {
                ReadLockAction::ReadThrough(entry) => {
                    statistics.lock.readthrough += 1;
                    statistics.lock.readthrough_used += 1;
                    statistics.total_size += raw_key.len() + item.value_len();
                    if !entry.value.is_empty() {
                        statistics.processed_size += user_key.len() + entry.value.len();
                    }
                    return Ok(PointGetResult::CommittedLock(entry));
                }
                ReadLockAction::Bypass(bypass) if bypass.by_resolved => {
                    statistics.lock.bypass_resolved += 1;
                }
                ReadLockAction::Bypass(_) => {}
            }
        }
        if *met_newer_ts_data == NewerTsCheckState::NotMetYet {
            // Point get normally seeks at `start_ts`, which hides versions with
            // larger commit_ts. Before returning the value visible at
            // `start_ts`, peek for any newer write on the same raw key. Newer
            // puts and deletes both mean a response for this timestamp cannot
            // be reused by a later timestamp just because the snapshot data
            // version still matches. `has_newer` intentionally does not resolve
            // a hidden blob value because only version existence matters here.
            if snap.has_newer(WRITE_CF, &raw_key, start_ts).await {
                mark_met_newer_ts_data(met_newer_ts_data);
            }
        }
        let item = if let Some(cache) = value_cache {
            if let Some(val) = cache.get(snap, &raw_key, start_ts, has_lock) {
                let hit_item = if cache.is_double_check() {
                    let origin_item = snap.get(WRITE_CF, &raw_key, start_ts).await;
                    if !cached_value_is_logically_equivalent(&origin_item, &val) {
                        error!(
                            "value cache mismatch: read missing or invalid";
                            "key" => log_wrappers::Value::key(&raw_key),
                            "region_id" => snap.get_id(),
                            "shard_ver" => snap.get_version(),
                            "keyspace_id" => snap.get_keyspace_id(),
                            "start_ts" => start_ts,
                            "cached_version" => val.version,
                            "read_version" => origin_item.version,
                        );
                        debug_assert!(false);
                    }
                    origin_item
                } else {
                    Item::from_cached_value(&val)
                };
                return Ok(PointGetResult::Write(hit_item));
            }
            // We use the u64::MAX to get first to fill the cache, if version is newer,
            // use start_ts to get again. If the we use start_ts first to get the value,
            // we do not know if the value can be cached, because the value may be updated
            // after the start_ts.
            let mut item = snap.get(WRITE_CF, &raw_key, u64::MAX).await;
            if item.version > start_ts {
                item = snap.get(WRITE_CF, &raw_key, start_ts).await;
            } else if item.user_meta_len() > 0 && !has_lock {
                let um = UserMeta::from_slice(item.user_meta());
                let val = ValueCacheValue::new(
                    Bytes::copy_from_slice(item.get_value()),
                    um.start_ts,
                    item.version,
                    snap.get_mem_table_snap_version(),
                );
                cache.set(snap, &raw_key, val);
            }
            item
        } else {
            snap.get(WRITE_CF, &raw_key, start_ts).await
        };
        statistics.write.get += 1;
        statistics.write.flow_stats.read_keys += 1;
        statistics.write.flow_stats.read_bytes += user_key.len() + item.value_len();
        if item.value_len() > 0 {
            statistics.write.processed_keys += 1;
            statistics.processed_size += user_key.len() + item.value_len();
        }
        statistics.total_size += user_key.len() + item.value_len();
        Ok(PointGetResult::Write(item))
    }

    pub fn check_locks_in_range(
        &self,
        lower_bound: &[u8],
        upper_bound: &[u8],
        check_new_ts: bool,
        read_through_require_commit_ts: bool,
    ) -> Result<()> {
        let lower_bound = Some(Key::from_raw(lower_bound));
        let upper_bound = Some(Key::from_raw(upper_bound));
        let (lower_bound, upper_bound) = verify_range(&self.snapshot, lower_bound, upper_bound)?;
        let mut stats = Statistics::default();
        let mut iter = self
            .snapshot
            .new_iterator(LOCK_CF, false, false, None, self.fill_cache);
        if iter.set_range(lower_bound, upper_bound) {
            stats.lock.seek += 1;
        }
        stats.lock.seek_tombstone += iter.take_skipped_tombstones();

        // A defense in depth, asserts that `check_locks_in_range` is not
        // called with `check_new_ts` enabled. As `check_locks_in_range` is only
        // used by `delegate_coprocessor` and the status server's dump-snapshot
        // API. Neither uses the coprocessor cache, checking newer-ts data
        // is unnecessary here.
        assert!(
            !check_new_ts,
            "check_locks_in_range should not check newer ts data"
        );
        let mut disable_newer_ts_check = NewerTsCheckState::Unknown;
        check_locks(
            &mut iter,
            &self.bypass_locks,
            &self.access_locks,
            read_through_require_commit_ts,
            self.start_ts,
            &mut stats,
            &mut disable_newer_ts_check,
        )?;
        Ok(())
    }

    pub fn new_memtable_iterator(&self) -> kvengine::read::Iterator {
        self.snapshot
            .new_memtable_iterator(WRITE_CF, false, false, Some(self.start_ts))
    }

    #[maybe_async::both]
    async fn scanner_inner(
        &self,
        desc: bool,
        lower_bound: Option<Key>,
        upper_bound: Option<Key>,
        output_delete: bool,
        check_has_newer_ts_data: bool,
        load_commit_ts: bool,
    ) -> Result<CloudStoreScanner> {
        tikv_util::set_current_region(self.snapshot.get_id());
        CloudStoreScanner::new(
            self.snapshot.clone(),
            desc,
            self.fill_cache,
            self.bypass_locks.clone(),
            self.access_locks.clone(),
            self.start_ts,
            lower_bound,
            upper_bound,
            output_delete,
            check_has_newer_ts_data,
            load_commit_ts,
            self.read_reschedule_options
                .cloud_store_fair_cpu_checkpoint_entries,
        )
        .await
    }

    #[cfg(test)]
    pub fn get_start_ts(&self) -> u64 {
        self.start_ts
    }

    #[cfg(test)]
    pub fn get_by_pass_locks(&self) -> TsSet {
        self.bypass_locks.clone()
    }

    #[cfg(test)]
    pub fn is_fill_cache(&self) -> bool {
        self.fill_cache
    }
}

/// Checks lock conflicts for the iterator's current range.
///
/// When `met_newer_ts_data` is provided, any observed lock is also recorded as
/// newer MVCC state for coprocessor cache validation. The response can depend
/// on whether the read timestamp bypasses that lock, while the coprocessor
/// cache key intentionally does not include the timestamp.
///
/// `access_locks` may make a conflicting Put or Delete lock readable. Callers
/// must ensure that the subsequent read honors the same set because this
/// function only validates locks and does not materialize their values.
/// `read_through_require_commit_ts` prevents a matching Put or Delete lock from
/// being accepted when the subsequent read requires a commit timestamp.
pub fn check_locks(
    lock_iter: &mut read::Iterator,
    bypass_locks: &TsSet,
    access_locks: &TsSet,
    read_through_require_commit_ts: bool,
    start_ts: u64,
    stats: &mut Statistics,
    met_newer_ts_data: &mut NewerTsCheckState,
) -> mvcc::Result<()> {
    while lock_iter.valid() {
        check_current_lock(
            lock_iter,
            bypass_locks,
            access_locks,
            start_ts,
            stats,
            met_newer_ts_data,
            read_through_require_commit_ts,
            true,
        )?;
        lock_iter.next();
        stats.lock.next_tombstone += lock_iter.take_skipped_tombstones();
    }
    Ok(())
}

#[inline]
fn mark_met_newer_ts_data(met_newer_ts_data: &mut NewerTsCheckState) {
    if *met_newer_ts_data == NewerTsCheckState::NotMetYet {
        *met_newer_ts_data = NewerTsCheckState::Met;
    }
}

fn check_current_lock(
    lock_iter: &mut read::Iterator,
    bypass_locks: &TsSet,
    access_locks: &TsSet,
    start_ts: u64,
    stats: &mut Statistics,
    met_newer_ts_data: &mut NewerTsCheckState,
    read_through_require_commit_ts: bool,
    count_lock_hints: bool,
) -> mvcc::Result<ReadLockAction> {
    let raw_key = lock_iter.key();
    let key = Key::from_raw(raw_key);
    let raw_key_len = raw_key.len();
    let val = lock_iter.val();
    stats.lock.flow_stats.read_keys += 1;
    stats.lock.flow_stats.read_bytes += raw_key_len + val.len();
    stats.lock.processed_keys += 1;
    let lock = txn_types::LockWithValueRef::parse(val)?;
    // Scans check the whole requested lock range before returning rows. Any
    // observed lock is newer MVCC state that the response may depend on, so
    // it disables coprocessor caching even if the lock check lets this
    // specific read timestamp continue.
    mark_met_newer_ts_data(met_newer_ts_data);
    let action = txn_types::check_lock_for_read(
        lock,
        &key,
        TimeStamp::new(start_ts),
        bypass_locks,
        access_locks,
        read_through_require_commit_ts,
        IsolationLevel::Si,
    )?;
    if count_lock_hints {
        match &action {
            ReadLockAction::ReadThrough(_) => stats.lock.readthrough += 1,
            ReadLockAction::Bypass(bypass) if bypass.by_resolved => {
                stats.lock.bypass_resolved += 1;
            }
            ReadLockAction::Bypass(_) => {}
        }
    }
    Ok(action)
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

fn cached_value_is_logically_equivalent(
    origin_item: &Item<'_>,
    cached_value: &ValueCacheValue,
) -> bool {
    // Version zero means the authoritative read found no physical item. An empty
    // cached tombstone has the same logical value, so only its bytes must match.
    (origin_item.version == 0 || origin_item.version == cached_value.version)
        && origin_item.get_value() == cached_value.value.chunk()
}

// DeltaScanner scans a key range and yields all MVCC versions of each key
/// after (but excluded) `start_ts` with representing:
/// - committed versions (from Write CF) as `TxnEntry::Commit` (including
///   deletes),
/// - uncommitted prewrite locks (from Lock CF) as `TxnEntry::Prewrite`.
pub struct CloudDeltaScanner {
    lock_iter: kvengine::read::Iterator,
    iter: kvengine::read::Iterator,
    start_ts: u64,
    pub stats: Statistics,
    lower_bound: Bytes,
    upper_bound: Bytes,
    filter_by_ts: bool,

    is_started: bool,
    current_raw_key: Vec<u8>,
    snap: SnapAccess,
}

pub enum DeltaEntry {
    Version {
        user_meta: UserMeta,
        value: Vec<u8>,
        encoded_key: Key,
        old_value: OldValue,
    },
    Lock {
        lock: Lock,
        raw_key: Vec<u8>,
        old_value: OldValue,
    },
}

impl std::fmt::Debug for DeltaEntry {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Version {
                user_meta,
                value,
                encoded_key,
                old_value,
            } => f
                .debug_struct("Version")
                .field("user_meta", user_meta)
                .field("value", &format_args!("<{} byte(s)>", value.len()))
                .field("encoded_key", encoded_key)
                .field("old_value", old_value)
                .finish(),
            Self::Lock {
                lock,
                raw_key,
                old_value,
            } => f
                .debug_struct("Lock")
                .field("lock", lock)
                .field("raw_key", &log_wrappers::Value::key(raw_key))
                .field("old_value", old_value)
                .finish(),
        }
    }
}

impl DeltaEntry {
    fn into_txn_entry(self) -> TxnEntry {
        match self {
            DeltaEntry::Version {
                user_meta,
                value,
                encoded_key,
                old_value,
            } => {
                let write_key = encoded_key.clone().append_ts(user_meta.commit_ts.into());
                let write_ty = if value.is_empty() {
                    WriteType::Delete
                } else {
                    WriteType::Put
                };
                let default_key = encoded_key.append_ts(user_meta.start_ts.into());
                if value.len() < SHORT_VALUE_MAX_LEN {
                    let write_record = Write::new(write_ty, user_meta.start_ts.into(), Some(value));
                    TxnEntry::Commit {
                        default: (vec![], vec![]),
                        write: (write_key.into_encoded(), write_record.as_ref().to_bytes()),
                        old_value,
                    }
                } else {
                    let write_record = Write::new(write_ty, user_meta.start_ts.into(), None);
                    let default_value = value;
                    TxnEntry::Commit {
                        default: (default_key.into_encoded(), default_value),
                        write: (write_key.into_encoded(), write_record.as_ref().to_bytes()),
                        old_value,
                    }
                }
            }
            DeltaEntry::Lock {
                mut lock,
                raw_key,
                old_value,
            } => {
                assert!(
                    lock.short_value.is_some() || lock.lock_type == LockType::Delete,
                    "lock value in cloud engine without short value; lock = {:?}, key = {}",
                    lock,
                    log_wrappers::Value::key(&raw_key)
                );
                let encoded_key = Key::from_raw(&raw_key).into_encoded();
                if lock.short_value.as_ref().map(|v| v.len()).unwrap_or(0) > SHORT_VALUE_MAX_LEN {
                    let val = lock.short_value.take().unwrap();
                    let default_key = Key::from_raw(&raw_key).append_ts(lock.ts);
                    return TxnEntry::Prewrite {
                        default: (default_key.into_encoded(), val),
                        lock: (encoded_key, lock.to_bytes()),
                        old_value,
                    };
                }

                TxnEntry::Prewrite {
                    default: (vec![], vec![]),
                    lock: (encoded_key, lock.to_bytes()),
                    old_value,
                }
            }
        }
    }
}

impl CloudDeltaScanner {
    #[maybe_async::both]
    pub async fn new(
        snap: SnapAccess,
        start_ts: u64,
        lower_bound: Option<Key>,
        upper_bound: Option<Key>,
        filter_by_ts: bool,
    ) -> Self {
        let stats = Statistics::default();
        let lock_iter = snap.new_iterator(LOCK_CF, false, false, None, false);
        let iter = if filter_by_ts {
            snap.new_delta_iterator(false, start_ts).await
        } else {
            snap.new_iterator(WRITE_CF, false, true, None, false)
        };
        let (lower_bound, upper_bound) =
            verify_range(&snap, lower_bound, upper_bound).unwrap_or((Bytes::new(), Bytes::new()));
        Self {
            lock_iter,
            start_ts,
            iter,
            lower_bound,
            upper_bound,
            stats,
            filter_by_ts,
            is_started: false,
            current_raw_key: vec![],
            snap,
        }
    }

    #[maybe_async::both]
    pub async fn init(&mut self) -> Result<()> {
        if self
            .lock_iter
            .set_range(self.lower_bound.clone(), self.upper_bound.clone())
        {
            self.stats.lock.seek += 1;
        }
        self.stats.lock.seek_tombstone += self.lock_iter.take_skipped_tombstones();
        if self
            .iter
            .set_range(self.lower_bound.clone(), self.upper_bound.clone())
        {
            self.stats.write.seek += 1;
        }
        self.is_started = true;
        if self.iter.valid() {
            self.current_raw_key = self.iter.key().to_vec();
        }
        Ok(())
    }

    #[maybe_async::both]
    async fn get_old_value(&self, key: &[u8], before_ts: u64) -> OldValue {
        let item = self.snap.get(WRITE_CF, key, before_ts - 1).await;
        let v = item.get_value();
        if v.is_empty() {
            OldValue::None
        } else {
            OldValue::value(v.to_vec())
        }
    }

    #[maybe_async::both]
    pub async fn next_inner(&mut self) -> Result<Option<DeltaEntry>> {
        if !self.is_started {
            self.init().await?;
        }

        loop {
            // As we assume the lock cf's kv count should be relatively small, we use
            // `get_old_value` instead of reusing the write cf's iterator to
            // simplify the code.
            if self.lock_iter.valid() {
                let raw_key_len = self.lock_iter.key().len();
                let val_len = self.lock_iter.val().len();
                if self.current_raw_key.is_empty() // Write iter reachs the end...
                    // or it exceeds the lock iter. (We should yield Prewrite records before Commits.)
                    || self.lock_iter.key() <= self.current_raw_key.as_slice()
                {
                    let lock = match txn_types::parse_lock(self.lock_iter.val())
                        .map_err(Error::from_mvcc)?
                    {
                        Either::Left(lock) => lock,
                        Either::Right(_) => {
                            self.lock_iter.next().await;
                            continue;
                        }
                    };
                    // ignore pessimistic or SELECT FOR UPDATE lock.
                    if lock.lock_type == LockType::Pessimistic || lock.lock_type == LockType::Lock {
                        self.lock_iter.next().await;
                        self.stats.lock.next_tombstone += self.lock_iter.take_skipped_tombstones();
                        self.stats.lock.next += 1;
                        self.stats.lock.flow_stats.read_keys += 1;
                        self.stats.lock.flow_stats.read_bytes += raw_key_len + val_len;
                        continue;
                    }

                    let lock_ts = std::cmp::max(lock.ts, lock.for_update_ts);
                    let entry = DeltaEntry::Lock {
                        lock,
                        raw_key: self.lock_iter.key().to_vec(),
                        // NOTE: maybe read it from the `WRITE_CF` state.
                        // if `lock.key == write.key` => old value is `write.val`
                        old_value: self
                            .get_old_value(self.lock_iter.key(), lock_ts.into_inner())
                            .await,
                    };

                    self.lock_iter.next().await;
                    self.stats.lock.next_tombstone += self.lock_iter.take_skipped_tombstones();
                    self.stats.lock.next += 1;
                    self.stats.lock.flow_stats.read_keys += 1;
                    self.stats.lock.flow_stats.read_bytes += raw_key_len + val_len;
                    self.stats.lock.processed_keys += 1;

                    return Ok(Some(entry));
                }
            }

            if self.iter.valid() {
                let iter_key = self.iter.key();
                let key_len = iter_key.len();
                let key = Key::from_raw(iter_key);
                let user_meta = UserMeta::from_slice(self.iter.user_meta());

                if user_meta.commit_ts <= self.start_ts {
                    debug!("delta scanner get a commit record less than start_ts";
                        "key" => log_wrappers::Value::key(key.as_encoded()),
                        "user_meta" => ?user_meta,
                        "start_ts" => ?self.start_ts,
                    );
                    self.iter.next().await;
                    if !self.iter.valid() || self.iter.key() != self.current_raw_key {
                        self.current_raw_key.truncate(0);
                        if self.iter.valid() {
                            self.current_raw_key.extend_from_slice(self.iter.key());
                        }
                    }
                    continue;
                }

                let val = self.iter.val();
                let val_len = val.len();
                let val_vec = val.to_vec();

                self.iter.next().await;
                self.stats.write.next += 1;
                self.stats.write.flow_stats.read_keys += 1;
                self.stats.write.flow_stats.read_bytes += key_len + val_len;
                let old_value = if !self.iter.valid() || self.iter.key() != self.current_raw_key {
                    let old_value = if self.filter_by_ts {
                        self.get_old_value(&self.current_raw_key, user_meta.commit_ts)
                            .await
                    } else {
                        OldValue::None
                    };
                    self.stats.write.processed_keys += 1;
                    self.current_raw_key.truncate(0);
                    if self.iter.valid() {
                        self.current_raw_key.extend_from_slice(self.iter.key());
                    }
                    old_value
                } else {
                    // Here we are in the previous version.
                    let prev = self.iter.val();
                    if prev.is_empty() {
                        OldValue::None
                    } else {
                        OldValue::value(prev.to_vec())
                    }
                };
                self.stats.processed_size += key_len + val_len;

                let entry = DeltaEntry::Version {
                    user_meta,
                    value: val_vec,
                    encoded_key: key,
                    old_value,
                };
                return Ok(Some(entry));
            }

            return Ok(None);
        }
    }
}

impl super::TxnEntryScanner for CloudDeltaScanner {
    fn next_entry(&mut self) -> Result<Option<TxnEntry>> {
        Ok(self.next_inner()?.map(DeltaEntry::into_txn_entry))
    }

    fn take_statistics(&mut self) -> Statistics {
        std::mem::take(&mut self.stats)
    }
}

struct IterRescheduler {
    fair_cpu_checkpoint_entries: Option<usize>,
    next_check_reschedule: usize,
    #[cfg(test)]
    checkpoint_counter: Option<std::sync::Arc<std::sync::atomic::AtomicUsize>>,
}

impl IterRescheduler {
    #[inline]
    pub fn new(fair_cpu_checkpoint_entries: usize) -> Self {
        let fair_cpu_checkpoint_entries = if fair_cpu_checkpoint_entries == 0 {
            None
        } else {
            Some(fair_cpu_checkpoint_entries)
        };
        Self {
            fair_cpu_checkpoint_entries,
            next_check_reschedule: fair_cpu_checkpoint_entries.unwrap_or(0),
            #[cfg(test)]
            checkpoint_counter: None,
        }
    }

    #[inline]
    pub fn on_current_reset(&mut self, from: usize, to: usize) {
        if self.fair_cpu_checkpoint_entries.is_some() {
            self.next_check_reschedule =
                to.saturating_add(self.next_check_reschedule.saturating_sub(from));
        }
    }

    #[inline]
    pub fn may_yield(&mut self, _: usize) {}

    pub async fn may_yield_async(&mut self, current: usize) {
        if let Some(entries) = self.fair_cpu_checkpoint_entries {
            if current >= self.next_check_reschedule {
                #[cfg(test)]
                if let Some(counter) = &self.checkpoint_counter {
                    counter.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                }
                tikv_util::cooperative_checkpoint().await;
                self.next_check_reschedule = entries.saturating_add(current);
            }
        }
    }
}

const MAX_READ_THROUGH_LOCK_CACHE_BYTES: usize = 1024 * 1024;
const MAX_CACHED_READ_THROUGH_VALUE_BYTES: usize = 128 * 1024;

/// Iterates over the locks whose values a snapshot read may read through.
///
/// A new iterator is invalid until `begin_scan` positions it. `begin_scan` and
/// `next_with_take_current_value` skip locks that do not conflict with the read
/// or are bypassed. A conflicting Put or Delete lock becomes the current
/// read-through value only when its start ts is in `access_locks` and the read
/// does not require a commit ts. Other conflicts are returned as errors.
///
/// At the end of the range or on an error, the current read-through value is
/// cleared, so `valid` becomes false. The underlying engine iterator is not
/// closed; a later `begin_scan` can position it again. `stop` clears the
/// current value without positioning the engine iterator.
struct LockReadThroughIter {
    iter: read::Iterator,
    bypass_locks: TsSet,
    access_locks: TsSet,
    start_ts: u64,
    load_commit_ts: bool,
    current_value: Option<ValueEntry>,
    // LockScanner sets this while revisiting an already checked suffix. Only
    // hint counts are suppressed; physical read statistics still accumulate.
    is_revisit: bool,
    rescheduler: IterRescheduler,
}

impl LockReadThroughIter {
    pub fn new(
        snap: &SnapAccess,
        desc: bool,
        fill_cache: bool,
        bypass_locks: TsSet,
        access_locks: TsSet,
        start_ts: u64,
        rescheduler: IterRescheduler,
    ) -> Self {
        Self {
            iter: snap.new_iterator(LOCK_CF, desc, false, None, fill_cache),
            bypass_locks,
            access_locks,
            start_ts,
            load_commit_ts: false,
            current_value: None,
            is_revisit: false,
            rescheduler,
        }
    }

    #[inline]
    pub fn valid(&self) -> bool {
        self.current_value.is_some()
    }

    #[inline]
    pub fn key(&self) -> &[u8] {
        if self.valid() { self.iter.key() } else { &[] }
    }

    /// Ends the current scan without closing the reusable engine iterator.
    /// Call `begin_scan` before reading again.
    #[inline]
    pub fn stop(&mut self) {
        self.current_value = None;
    }

    /// Positions at the first read-through lock in the given half-open range.
    /// Returns an error for the first conflicting lock that cannot be read
    /// through, leaving this iterator invalid.
    #[maybe_async::both]
    pub async fn begin_scan(
        &mut self,
        load_commit_ts: bool,
        lower_bound: Bytes,
        upper_bound: Bytes,
        statistics: &mut Statistics,
        met_newer_ts_data: &mut NewerTsCheckState,
    ) -> mvcc::Result<()> {
        self.stop();
        self.load_commit_ts = load_commit_ts;
        if self.iter.set_range(lower_bound, upper_bound).await {
            statistics.lock.seek += 1;
        }
        statistics.lock.seek_tombstone += self.iter.take_skipped_tombstones();
        self.seek_read_through(statistics, met_newer_ts_data).await
    }

    /// Takes the current value, advances, then positions at the next
    /// read-through lock. If advancing encounters a conflict, the error is
    /// returned and the former current value has already been consumed.
    #[maybe_async::both]
    pub async fn next_with_take_current_value(
        &mut self,
        statistics: &mut Statistics,
        met_newer_ts_data: &mut NewerTsCheckState,
    ) -> mvcc::Result<ValueEntry> {
        let entry = self.current_value.take().ok_or_else(|| {
            mvcc::ErrorInner::Other(box_err!(
                "LockReadThroughIter.next_with_take_current called when not valid"
            ))
        })?;
        self.iter.next().await;
        statistics.lock.next_tombstone += self.iter.take_skipped_tombstones();
        self.seek_read_through(statistics, met_newer_ts_data)
            .await?;
        Ok(entry)
    }

    #[inline]
    pub fn is_reverse(&self) -> bool {
        self.iter.is_reverse()
    }

    #[inline]
    pub fn scanned_entries(&self) -> usize {
        self.iter.iter_stats().keys
    }

    #[inline]
    pub fn take_iter_stats(&mut self) -> (usize, usize) {
        let stats = self.iter.take_iter_stats();
        self.rescheduler.on_current_reset(stats.keys, 0);
        (stats.keys, stats.total_size)
    }

    #[inline]
    pub fn iter_total_size(&self) -> usize {
        self.iter.iter_stats().total_size
    }

    #[maybe_async::both]
    async fn seek_read_through(
        &mut self,
        statistics: &mut Statistics,
        met_newer_ts_data: &mut NewerTsCheckState,
    ) -> mvcc::Result<()> {
        self.current_value = None;
        while self.iter.valid() {
            self.rescheduler.may_yield(self.scanned_entries()).await;
            let action = check_current_lock(
                &mut self.iter,
                &self.bypass_locks,
                &self.access_locks,
                self.start_ts,
                statistics,
                met_newer_ts_data,
                self.load_commit_ts,
                !self.is_revisit,
            )?;
            if let ReadLockAction::ReadThrough(value) = action {
                self.current_value = Some(value);
                return Ok(());
            }
            self.iter.next().await;
            statistics.lock.next_tombstone += self.iter.take_skipped_tombstones();
        }
        Ok(())
    }
}

/// Supplies committed-lock values to `CloudStoreScanner` in scan order.
///
/// Call `begin_scan` before reading. It checks the entire lock range for
/// conflicts while caching read-through entries up to a soft byte limit. An
/// entry larger than the per-value limit keeps only its key and is loaded from
/// the same snapshot when consumed. Once the total cache limit is exceeded, the
/// iterator is positioned on the uncached suffix only when its first entry is
/// consumed. `stop` clears this state; a later `begin_scan` may start a
/// different range.
struct LockScanner {
    snap: SnapAccess,
    // Limits are fields so tests can exercise cache boundaries with small values.
    max_read_through_lock_cache_bytes: usize,
    max_cached_read_through_value_bytes: usize,
    // A cached prefix in scan order. `None` retains only the key for an
    // oversized value; `Some` may contain an empty value for a committed Delete.
    cached_read_through_locks: VecDeque<(Vec<u8>, Option<ValueEntry>)>,
    // First and last uncached read-through keys in scan order. The first key
    // participates in merging before the suffix iterator is positioned.
    pending_uncached_range: Option<(Vec<u8>, Vec<u8>)>,
    // Invalid after validation. Positioned lazily when the first uncached
    // entry is consumed, then reused for the rest of the suffix.
    remain_read_through_locks: LockReadThroughIter,
}

// Interface used by `CloudStoreScanner`.
impl LockScanner {
    /// Creates an invalid scanner; `begin_scan` checks and positions a lock
    /// range.
    pub fn new(
        snap: &SnapAccess,
        desc: bool,
        fill_cache: bool,
        bypass_locks: TsSet,
        access_locks: TsSet,
        start_ts: u64,
        rescheduler: IterRescheduler,
    ) -> Self {
        Self {
            snap: snap.clone(),
            max_read_through_lock_cache_bytes: MAX_READ_THROUGH_LOCK_CACHE_BYTES,
            max_cached_read_through_value_bytes: MAX_CACHED_READ_THROUGH_VALUE_BYTES,
            cached_read_through_locks: VecDeque::new(),
            pending_uncached_range: None,
            remain_read_through_locks: LockReadThroughIter::new(
                snap,
                desc,
                fill_cache,
                bypass_locks,
                access_locks,
                start_ts,
                rescheduler,
            ),
        }
    }

    /// Checks every lock before any entry can be returned. Repeated calls
    /// replace the current range; a conflict leaves the scanner invalid.
    #[maybe_async::both]
    pub async fn begin_scan(
        &mut self,
        load_commit_ts: bool,
        lower_bound: Bytes,
        upper_bound: Bytes,
        statistics: &mut Statistics,
        met_newer_ts_data: &mut NewerTsCheckState,
    ) -> Result<()> {
        self.stop();
        let iter = &mut self.remain_read_through_locks;
        iter.is_revisit = false;
        iter.begin_scan(
            load_commit_ts,
            lower_bound,
            upper_bound,
            statistics,
            met_newer_ts_data,
        )
        .await?;

        // Publish the cache only after the entire range has been validated. An
        // error must not expose a partially collected read-through prefix.
        let mut cached_read_through_locks = VecDeque::new();
        let mut total_cached_size: usize = 0;
        // First and last uncached read-through keys in scan order.
        let mut uncached_range: Option<(Vec<u8>, Vec<u8>)> = None;
        while iter.valid() {
            let cache_key = if let Some((_, last_key)) = &mut uncached_range {
                last_key.clear();
                last_key.extend_from_slice(iter.key());
                None
            } else {
                Some(iter.key().to_vec())
            };

            let entry = iter
                .next_with_take_current_value(statistics, met_newer_ts_data)
                .await?;

            let Some(raw_key) = cache_key else {
                continue;
            };

            let cached_entry =
                (entry.value.len() <= self.max_cached_read_through_value_bytes).then_some(entry);
            total_cached_size +=
                raw_key.len() + cached_entry.as_ref().map_or(0, |entry| entry.value.len());
            cached_read_through_locks.push_back((raw_key, cached_entry));
            // Keep the entry that crosses the soft limit. The next entry starts
            // the uncached suffix, which is revisited only when consumed.
            if iter.valid() && total_cached_size > self.max_read_through_lock_cache_bytes {
                let key = iter.key().to_vec();
                uncached_range = Some((key.clone(), key));
            }
        }

        self.pending_uncached_range = uncached_range;
        self.cached_read_through_locks = cached_read_through_locks;
        Ok(())
    }

    /// Whether a cached or uncached read-through entry is available.
    #[inline]
    pub fn valid(&self) -> bool {
        !self.cached_read_through_locks.is_empty()
            || self.pending_uncached_range.is_some()
            || self.remain_read_through_locks.valid()
    }

    /// Returns the current key, or an empty slice when invalid.
    #[inline]
    pub fn key(&self) -> &[u8] {
        if let Some((key, _)) = self.cached_read_through_locks.front() {
            key
        } else if let Some((first_key, _)) = &self.pending_uncached_range {
            first_key
        } else {
            self.remain_read_through_locks.key()
        }
    }

    /// Consumes and returns the current entry, then advances to the next one.
    /// Oversized cached values are loaded from the same snapshot on demand.
    /// The uncached suffix is positioned only when its first entry is consumed.
    #[maybe_async::both]
    pub async fn next_read_through_with_take_current(
        &mut self,
        statistics: &mut Statistics,
        met_newer_ts_data: &mut NewerTsCheckState,
    ) -> mvcc::Result<(Vec<u8>, ValueEntry)> {
        if let Some((key, entry)) = self.cached_read_through_locks.pop_front() {
            let entry = match entry {
                Some(entry) => entry,
                None => {
                    let entry = self.read_through_from_snapshot(&key, statistics).await?;
                    statistics.lock.readthrough_reread += 1;
                    entry
                }
            };
            statistics.lock.readthrough_used += 1;
            return Ok((key, entry));
        }

        if let Some((mut first_key, mut last_key)) = self.pending_uncached_range.take() {
            let iter = &mut self.remain_read_through_locks;
            let (lower, upper) = if iter.is_reverse() {
                // The upper bound is exclusive; appending 0x00 includes `first_key`.
                first_key.push(0);
                (Bytes::from(last_key), Bytes::from(first_key))
            } else {
                // The upper bound is exclusive; appending 0x00 includes `last_key`.
                last_key.push(0);
                (Bytes::from(first_key), Bytes::from(last_key))
            };
            iter.is_revisit = true;
            iter.begin_scan(
                iter.load_commit_ts,
                lower,
                upper,
                statistics,
                met_newer_ts_data,
            )
            .await?;
        }

        let key = self.remain_read_through_locks.key().to_vec();
        let entry = self
            .remain_read_through_locks
            .next_with_take_current_value(statistics, met_newer_ts_data)
            .await?;
        // Count only the consumed entry, not the next lock read ahead by the
        // iterator or the initial suffix positioning.
        statistics.lock.readthrough_used += 1;
        statistics.lock.readthrough_reread += 1;
        Ok((key, entry))
    }

    #[maybe_async::both]
    async fn read_through_from_snapshot(
        &mut self,
        raw_key: &[u8],
        statistics: &mut Statistics,
    ) -> mvcc::Result<ValueEntry> {
        let item = self
            .snap
            .get(
                LOCK_CF,
                raw_key,
                self.snap.get_mem_table_snap_version().into_inner(),
            )
            .await;
        statistics.lock.get += 1;
        statistics.lock.flow_stats.read_keys += 1;
        statistics.lock.flow_stats.read_bytes += raw_key.len() + item.value_len();
        statistics.lock.processed_keys += 1;
        statistics.total_size += raw_key.len() + item.value_len();
        if item.value_len() == 0 {
            return Err(mvcc::ErrorInner::Other(box_err!(
                "cached read-through lock is missing from the snapshot"
            ))
            .into());
        }

        // The initial scan validated this lock in the same snapshot. Only its
        // value needs to be decoded again when the cached key is consumed.
        let lock = txn_types::parse_non_shared_lock(item.get_value())?;
        match lock.lock_type {
            LockType::Put => {
                let Some(value) = lock.short_value else {
                    return Err(mvcc::ErrorInner::Other(box_err!(
                        "cached read-through Put lock is missing its value"
                    ))
                    .into());
                };
                Ok(ValueEntry::from_value(value))
            }
            LockType::Delete => Ok(ValueEntry::from_value(Vec::new())),
            lock_type => Err(mvcc::ErrorInner::Other(box_err!(
                "cached read-through lock has unexpected type {:?}",
                lock_type
            ))
            .into()),
        }
    }

    /// Ends the current scan and discards cached entries. Call `begin_scan`
    /// before reading again.
    #[inline]
    pub fn stop(&mut self) {
        self.cached_read_through_locks.clear();
        self.pending_uncached_range = None;
        self.remain_read_through_locks.stop();
    }

    /// Returns the underlying lock iterator's visited-key count.
    #[inline]
    pub fn scanned_entries(&self) -> usize {
        self.remain_read_through_locks.scanned_entries()
    }

    /// Drains iterator statistics and rebases its reschedule checkpoint.
    #[inline]
    pub fn take_iter_stats(&mut self) -> (usize, usize) {
        self.remain_read_through_locks.take_iter_stats()
    }

    /// Returns the underlying lock iterator's visited byte count.
    #[inline]
    pub fn iter_total_size(&self) -> usize {
        self.remain_read_through_locks.iter_total_size()
    }
}

enum CloudStoreScanItem {
    CommittedLock {
        key: Key,
        entry: ValueEntry,
    },
    Write {
        key: Key,
        user_meta: UserMeta,
        value: Value,
    },
}

pub struct CloudStoreScanner {
    snap: SnapAccess,
    lock_scanner: LockScanner,
    start_ts: u64,
    iter: kvengine::read::Iterator,
    stats: Statistics,
    is_started: bool,
    // Defer advancing the write iterator until the caller requests another
    // item, avoiding unnecessary read-ahead when the scan stops early.
    advance_write_on_next: bool,
    lower_bound: Bytes,
    upper_bound: Bytes,
    output_delete: bool,
    met_newer_ts_data: NewerTsCheckState,
    load_commit_ts: bool,
    rescheduler: IterRescheduler,
}

impl CloudStoreScanner {
    #[maybe_async::both]
    pub async fn new(
        snap: SnapAccess,
        desc: bool,
        fill_cache: bool,
        bypass_locks: TsSet,
        _access_locks: TsSet,
        start_ts: u64,
        lower_bound: Option<Key>,
        upper_bound: Option<Key>,
        output_delete: bool,
        check_has_newer_ts_data: bool,
        load_commit_ts: bool,
        fair_cpu_checkpoint_entries: usize,
    ) -> Result<Self> {
        let stats = Statistics::default();
        let iter = snap
            .new_iterator(WRITE_CF, desc, false, Some(start_ts), fill_cache)
            .await;
        let (lower_bound, upper_bound) = verify_range(&snap, lower_bound, upper_bound)?;
        let lock_scanner = LockScanner::new(
            &snap,
            desc,
            fill_cache,
            bypass_locks,
            // Temporary workaround for https://github.com/tidbcloud/cloud-storage-engine/issues/6439:
            // a mutable memtable-backed Lock CF suffix iterator can become
            // inconsistent with the already-positioned Write CF iterator.
            // NOTICE: keep `TsSet::Empty` here until #6439 is fixed; only then should
            // this be changed back to the `access_locks` parameter.
            TsSet::Empty,
            start_ts,
            IterRescheduler::new(fair_cpu_checkpoint_entries),
        );
        Ok(Self {
            snap,
            lock_scanner,
            start_ts,
            iter,
            stats,
            is_started: false,
            advance_write_on_next: false,
            lower_bound,
            upper_bound,
            output_delete,
            met_newer_ts_data: if check_has_newer_ts_data {
                NewerTsCheckState::NotMetYet
            } else {
                NewerTsCheckState::Unknown
            },
            load_commit_ts,
            rescheduler: IterRescheduler::new(fair_cpu_checkpoint_entries),
        })
    }

    #[maybe_async::both]
    async fn init(&mut self) -> Result<()> {
        // Check the entire lock range before exposing any write row. A later
        // conflicting lock must fail the scan even if an earlier write exists.
        self.lock_scanner
            .begin_scan(
                self.load_commit_ts,
                self.lower_bound.clone(),
                self.upper_bound.clone(),
                &mut self.stats,
                &mut self.met_newer_ts_data,
            )
            .await?;
        if self
            .iter
            .set_range(self.lower_bound.clone(), self.upper_bound.clone())
            .await
        {
            self.stats.write.seek += 1;
        }
        // Positioning can discover a newer version before the first next().
        if self.iter.met_newer_ts() {
            mark_met_newer_ts_data(&mut self.met_newer_ts_data);
        }
        Ok(())
    }

    #[maybe_async::both]
    async fn write_iter_next(&mut self) {
        self.iter.next().await;
        // Advancing may find newer data even if it leaves the iterator invalid.
        if self.iter.met_newer_ts() {
            mark_met_newer_ts_data(&mut self.met_newer_ts_data);
        }
    }

    #[inline]
    fn scanned_entries(&self) -> usize {
        self.lock_scanner
            .scanned_entries()
            .saturating_add(self.iter.iter_stats().keys)
    }

    #[maybe_async::both]
    async fn next_inner(&mut self) -> Result<Option<CloudStoreScanItem>> {
        if !self.is_started {
            self.init().await?;
            self.is_started = true;
            self.advance_write_on_next = false;
        }

        loop {
            if !self.iter.valid() && !self.lock_scanner.valid() {
                return Ok(None);
            }

            if self.advance_write_on_next {
                // A returned write remains current until the caller asks for the
                // next item; advancing here avoids reading ahead on a short scan.
                self.write_iter_next().await;
                self.advance_write_on_next = false;
            }

            self.rescheduler.may_yield(self.scanned_entries()).await;
            if self.lock_scanner.valid() {
                // Merge the current lock and write keys in scan order. A lock
                // at the same key takes precedence over the write version.
                match self.try_read_through_from_lock().await? {
                    Some((_, val)) if val.value.is_empty() && !self.output_delete => {
                        // The matching write, if any, will be skipped at the
                        // start of the next iteration, before comparing keys.
                        // Do not expose an older value behind this Delete lock.
                        continue;
                    }
                    Some((raw_key, val)) => {
                        self.stats.processed_size += raw_key.len() + val.value.len();
                        return Ok(Some(CloudStoreScanItem::CommittedLock {
                            key: Key::from_raw(&raw_key),
                            entry: val,
                        }));
                    }
                    // A write key comes first, so leave the lock current for
                    // a later iteration and return that write below.
                    None => {}
                }
            }

            if self.iter.valid() {
                let iter_key = self.iter.key();
                let key_len = iter_key.len();
                let key = Key::from_raw(iter_key);
                let user_meta = UserMeta::from_slice(self.iter.user_meta());
                let value = self.iter.val().to_vec();
                self.stats.write.flow_stats.read_keys += 1;
                self.stats.write.flow_stats.read_bytes += key_len + value.len();
                if !value.is_empty() || self.output_delete {
                    // Tick processed_key because it's visible to user.
                    self.stats.write.processed_keys += 1;
                    self.stats.processed_size += key_len + value.len();
                    self.advance_write_on_next = true;
                    return Ok(Some(CloudStoreScanItem::Write {
                        key,
                        user_meta,
                        value,
                    }));
                }
                self.stats.write.next_tombstone += 1;
                self.write_iter_next().await;
            }
        }
    }

    #[maybe_async::both]
    async fn try_read_through_from_lock(&mut self) -> Result<Option<(Vec<u8>, ValueEntry)>> {
        if !self.lock_scanner.valid() {
            return Ok(None);
        }

        if self.iter.valid() {
            let write_key_order = self.iter.key().cmp(self.lock_scanner.key());
            let write_precedes_lock = if self.iter.is_reverse() {
                write_key_order.is_gt()
            } else {
                write_key_order.is_lt()
            };
            if write_precedes_lock {
                // Keep both cursors in place; the caller will emit the write
                // before reconsidering this lock on its next iteration.
                return Ok(None);
            }
            if write_key_order.is_eq() {
                // The read-through lock supplies this key's visible value.
                // Count but discard the write candidate, including a prior
                // tombstone, so it cannot be returned a second time.
                let w_key_len = self.iter.key().len();
                let w_val_len = self.iter.val().len();
                self.stats.write.flow_stats.read_keys += 1;
                self.stats.write.flow_stats.read_bytes += w_key_len + w_val_len;
                if w_val_len == 0 {
                    self.stats.write.next_tombstone += 1;
                }
                // lazy advance the write CF if necessary
                self.advance_write_on_next = true;
            }
        }

        Ok(Some(
            self.lock_scanner
                .next_read_through_with_take_current(&mut self.stats, &mut self.met_newer_ts_data)
                .await?,
        ))
    }

    pub fn next_with_user_meta(&mut self) -> Result<Option<(Key, UserMeta, Value)>> {
        self.next_inner()?.map_or(Ok(None), |item| match item {
            CloudStoreScanItem::Write {
                key,
                user_meta,
                value,
            } => Ok(Some((key, user_meta, value))),
            // The committed-lock hint has no commit ts or complete UserMeta.
            CloudStoreScanItem::CommittedLock { .. } => Err(ErrorInner::Other(box_err!(
                "committed lock hint cannot provide user metadata"
            ))
            .into()),
        })
    }
}

#[maybe_async::async_trait]
impl super::Scanner for CloudStoreScanner {
    #[maybe_async]
    async fn next(&mut self) -> Result<Option<(Key, Value)>> {
        let result = self.next_inner().await?.map(|item| match item {
            CloudStoreScanItem::CommittedLock { key, entry } => (key, entry.value),
            CloudStoreScanItem::Write { key, value, .. } => (key, value),
        });

        txn_debug!(trace_event::types::Category::ReadDetails,
            "CloudStoreScanner::next";
            "start_ts" => ?self.start_ts,
            "keyspace_id" => self.snap.get_keyspace_id(),
            "region_id" => self.snap.get_id(),
            "result" => ?result.as_ref().map(|(key, value)| {
                (key, log_wrappers::Value::value(value))
            })
        );

        Ok(result)
    }

    #[maybe_async]
    async fn next_entry(&mut self) -> Result<Option<(Key, ValueEntry)>> {
        let result = self.next_inner().await?.map(|item| match item {
            CloudStoreScanItem::CommittedLock { key, entry } => (key, entry),
            CloudStoreScanItem::Write {
                key,
                user_meta,
                value,
            } => {
                let commit_ts = self
                    .load_commit_ts
                    .then(|| TimeStamp::new(user_meta.commit_ts));
                (key, ValueEntry::new(value, commit_ts))
            }
        });
        txn_debug!(trace_event::types::Category::ReadDetails,
            "CloudStoreScanner::next_entry";
            "start_ts" => ?self.start_ts,
            "keyspace_id" => self.snap.get_keyspace_id(),
            "region_id" => self.snap.get_id(),
            "result" => ?result.as_ref().map(|(key, entry)| {
                (
                    key,
                    log_wrappers::Value::value(&entry.value),
                    entry.commit_ts,
                )
            })
        );

        Ok(result)
    }

    fn is_snapshot_sync(&self) -> bool {
        self.snap.is_sync()
    }

    fn met_newer_ts_data(&self) -> NewerTsCheckState {
        self.met_newer_ts_data
    }

    fn take_statistics(&mut self) -> Statistics {
        let orig_scanned_entries = self.scanned_entries();
        let mut stats = std::mem::take(&mut self.stats);
        let (lock_keys, lock_total_size) = self.lock_scanner.take_iter_stats();
        let write_stats = self.iter.take_iter_stats();
        self.rescheduler.on_current_reset(orig_scanned_entries, 0);
        stats.total_size += lock_total_size + write_stats.total_size;
        stats.lock.next = lock_keys;
        stats.write.next = write_stats.keys;
        stats
    }

    fn statistics(&self) -> Statistics {
        let mut stats = self.stats.clone();
        stats.total_size += self.lock_scanner.iter_total_size() + self.iter.iter_stats().total_size;
        stats
    }

    fn reset_range(
        &mut self,
        desc: bool,
        load_commit_ts: bool,
        lower_bound: Option<Key>,
        upper_bound: Option<Key>,
    ) -> Result<bool> {
        if self.iter.is_reverse() != desc {
            return Ok(false);
        }
        let (lower_bound, upper_bound) = verify_range(&self.snap, lower_bound, upper_bound)?;
        self.lower_bound = lower_bound;
        self.upper_bound = upper_bound;
        self.load_commit_ts = load_commit_ts;
        self.is_started = false;
        // A range reset can happen with either cursor still positioned. Drop
        // both the deferred write advance and any old read-through entries.
        self.advance_write_on_next = false;
        self.lock_scanner.stop();
        Ok(true)
    }
}

impl super::TxnEntryScanner for CloudStoreScanner {
    fn next_entry(&mut self) -> Result<Option<TxnEntry>> {
        self.next_inner()?.map_or(Ok(None), |item| {
            let CloudStoreScanItem::Write {
                key,
                user_meta,
                value: val,
            } = item
            else {
                return Err(ErrorInner::Other(box_err!(
                    "committed lock hint cannot provide a transaction entry"
                ))
                .into());
            };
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
            Ok(Some(TxnEntry::Commit {
                default: (default_key, default_val),
                write: (write_key.into_encoded(), write.as_ref().to_bytes()),
                old_value: OldValue::None,
            }))
        })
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
        // A transaction entry includes its commit timestamp. Committed-lock
        // hints contain only start timestamps, so this path cannot read through
        // either Put or Delete locks.
        self.scanner_inner(false, lower_bound, upper_bound, output_delete, false, true)
    }
}

#[cfg(test)]
mod tests {
    use std::{
        sync::{
            Arc,
            atomic::{AtomicUsize, Ordering},
        },
        time::Duration,
    };

    use cpu_time::ThreadTime;
    use futures::executor::block_on;
    use kvengine::{
        WriteBatch,
        test_engine::{
            ApplyTask, DEF_BLOCK_SIZE, TABLE_KEY_PREFIX, TestEngine, install_lock_cf_test_table,
            new_test_engine_opt,
        },
    };
    use rfstore::store::RegionSnapshot;
    use tikv_util::{
        mpsc,
        yatp_pool::{
            DefaultTicker, FairAdmitOutcome, FairCpuAdmissionMetadata, FairCpuBudgetAction,
            FairCpuPermit, FairQueueAdmissionController, FairQueueAdmissionResult, TaskMetadata,
            YatpPoolBuilder, set_task_meta,
        },
    };
    use txn_types::{LockType, TimeStamp};
    use yatp::{queue::Extras, task::future::TaskCell};

    use super::*;
    use crate::storage::{
        config::DEFAULT_CLOUD_STORE_FAIR_CPU_CHECKPOINT_ENTRIES,
        txn::{Scanner as TxnScanner, Store as TxnStore, TxnEntryScanner, nextgen_scanned_bytes},
    };

    #[test]
    fn test_nextgen_scanned_bytes_uses_total_versions_size() {
        let mut stats = Statistics {
            processed_size: 10,
            total_size: 30,
            ..Default::default()
        };
        assert_eq!(nextgen_scanned_bytes(&stats), 30);

        stats.processed_size = 40;
        assert_eq!(nextgen_scanned_bytes(&stats), 40);
    }

    #[test]
    fn test_cached_value_logical_equivalence() {
        struct Case {
            name: &'static str,
            origin: Option<(u64, &'static [u8])>,
            cached_version: u64,
            cached_value: &'static [u8],
            equivalent: bool,
        }

        let cases = [
            Case {
                name: "missing origin matches empty cached value",
                origin: None,
                cached_version: 2,
                cached_value: b"",
                equivalent: true,
            },
            Case {
                name: "missing origin differs from nonempty cached value",
                origin: None,
                cached_version: 2,
                cached_value: b"value",
                equivalent: false,
            },
            Case {
                name: "matching version and value",
                origin: Some((2, b"value")),
                cached_version: 2,
                cached_value: b"value",
                equivalent: true,
            },
            Case {
                name: "different nonzero version",
                origin: Some((2, b"value")),
                cached_version: 3,
                cached_value: b"value",
                equivalent: false,
            },
            Case {
                name: "different value",
                origin: Some((2, b"value")),
                cached_version: 2,
                cached_value: b"other",
                equivalent: false,
            },
        ];

        for case in cases {
            let origin_item = match case.origin {
                Some((version, value)) => Item::from_cached_value(&ValueCacheValue::new(
                    Bytes::from_static(value),
                    1,
                    version,
                    Default::default(),
                )),
                None => Item::default(),
            };
            let cached_value = ValueCacheValue::new(
                Bytes::from_static(case.cached_value),
                1,
                case.cached_version,
                Default::default(),
            );

            assert_eq!(
                cached_value_is_logically_equivalent(&origin_item, &cached_value),
                case.equivalent,
                "{}",
                case.name
            );
        }
    }

    fn lock_bytes_with_type(primary: &[u8], start_ts: u64, lock_type: LockType) -> Vec<u8> {
        let short_value = match lock_type {
            LockType::Put => Some(b"value".to_vec()),
            LockType::Delete | LockType::Lock | LockType::Pessimistic | LockType::Shared => None,
        };
        Lock::new(
            lock_type,
            primary.to_vec(),
            TimeStamp::new(start_ts),
            3000,
            short_value,
            TimeStamp::zero(),
            1,
            TimeStamp::zero(),
        )
        .to_bytes()
    }

    fn lock_bytes(primary: &[u8], start_ts: u64) -> Vec<u8> {
        lock_bytes_with_type(primary, start_ts, LockType::Put)
    }

    fn lock_read_through_iter(
        engine: &TestEngine,
        desc: bool,
        fill_cache: bool,
        bypass_locks: TsSet,
        access_locks: TsSet,
        start_ts: u64,
        rescheduler: IterRescheduler,
    ) -> LockReadThroughIter {
        let snap = engine.get_shard(1).unwrap().new_snap_access();
        LockReadThroughIter::new(
            &snap,
            desc,
            fill_cache,
            bypass_locks,
            access_locks,
            start_ts,
            rescheduler,
        )
    }

    fn lock_scanner(
        engine: &TestEngine,
        desc: bool,
        bypass_locks: TsSet,
        access_locks: TsSet,
        rescheduler: IterRescheduler,
    ) -> LockScanner {
        let snap = engine.get_shard(1).unwrap().new_snap_access();
        LockScanner::new(
            &snap,
            desc,
            false,
            bypass_locks,
            access_locks,
            20,
            rescheduler,
        )
    }

    fn lock_range(engine: &TestEngine, lower: usize, upper: usize) -> (Bytes, Bytes) {
        let kb = engine.key_builder();
        (
            Bytes::from(kb.i_to_outer_key(lower)),
            Bytes::from(kb.i_to_outer_key(upper)),
        )
    }

    fn assert_key_is_locked(err: mvcc::Error, key: &[u8], lock_ts: u64) {
        match err {
            mvcc::Error(box mvcc::ErrorInner::KeyIsLocked(info)) => {
                assert_eq!(info.get_key(), key);
                assert_eq!(info.get_lock_version(), lock_ts);
            }
            other => panic!("expected KeyIsLocked, got {:?}", other),
        }
    }

    fn assert_scan_key_is_locked(err: Error, key: &[u8], lock_ts: u64) {
        match err {
            Error(box ErrorInner::Mvcc(err)) => assert_key_is_locked(err, key, lock_ts),
            other => panic!("expected MVCC KeyIsLocked, got {:?}", other),
        }
    }

    fn assert_invalid_lock_read(err: mvcc::Error) {
        match err {
            mvcc::Error(box mvcc::ErrorInner::Other(_)) => {}
            other => panic!("expected invalid lock read error, got {:?}", other),
        }
    }

    #[test]
    fn test_lock_read_through_iter_starts_invalid_and_skips_unreadable_locks() {
        let (engine, _) = new_test_engine_opt(true, DEF_BLOCK_SIZE, TABLE_KEY_PREFIX);
        let kb = engine.key_builder();
        let lock_key = kb.i_to_outer_key(100);
        let future_key = kb.i_to_outer_key(101);
        install_lock_cf_test_table(
            &engine,
            1000,
            &[
                (100, lock_bytes_with_type(&lock_key, 10, LockType::Lock)),
                (101, lock_bytes(&future_key, 30)),
            ],
        );
        let mut iter = lock_read_through_iter(
            &engine,
            false,
            false,
            TsSet::Empty,
            TsSet::from_u64s(vec![10]),
            20,
            IterRescheduler::new(0),
        );
        let mut stats = Statistics::default();
        let mut newer = NewerTsCheckState::NotMetYet;

        assert!(!iter.valid());
        assert_eq!(iter.key(), b"");
        assert!(!iter.is_reverse());
        assert_eq!(iter.scanned_entries(), 0);
        assert_invalid_lock_read(
            iter.next_with_take_current_value(&mut stats, &mut newer)
                .unwrap_err(),
        );

        let (lower, upper) = lock_range(&engine, 100, 102);
        iter.begin_scan(false, lower, upper, &mut stats, &mut newer)
            .unwrap();
        assert!(!iter.valid());
        assert_eq!(iter.key(), b"");
        // Both physical lock records were checked, but neither was returned.
        assert_eq!(stats.lock.processed_keys, 2);
        assert_eq!(iter.scanned_entries(), 2);
        assert_eq!(newer, NewerTsCheckState::Met);

        let mut unknown = NewerTsCheckState::Unknown;
        let (lower, upper) = lock_range(&engine, 100, 102);
        iter.begin_scan(
            false,
            lower,
            upper,
            &mut Statistics::default(),
            &mut unknown,
        )
        .unwrap();
        assert!(!iter.valid());
        assert_eq!(unknown, NewerTsCheckState::Unknown);
    }

    #[test]
    fn test_lock_read_through_iter_empty_range_keeps_not_met_yet() {
        let (engine, _) = new_test_engine_opt(true, DEF_BLOCK_SIZE, TABLE_KEY_PREFIX);
        let outside_key = engine.key_builder().i_to_outer_key(105);
        install_lock_cf_test_table(&engine, 1000, &[(105, lock_bytes(&outside_key, 10))]);

        let mut iter = lock_read_through_iter(
            &engine,
            false,
            false,
            TsSet::Empty,
            TsSet::Empty,
            20,
            IterRescheduler::new(0),
        );
        let mut stats = Statistics::default();
        let mut newer = NewerTsCheckState::NotMetYet;
        let (lower, upper) = lock_range(&engine, 106, 107);
        iter.begin_scan(false, lower, upper, &mut stats, &mut newer)
            .unwrap();

        assert!(!iter.valid());
        assert_eq!(stats.lock.processed_keys, 0);
        assert_eq!(newer, NewerTsCheckState::NotMetYet);
    }

    #[test]
    fn test_lock_read_through_iter_conflict_invalidates_current() {
        let (engine, _) = new_test_engine_opt(true, DEF_BLOCK_SIZE, TABLE_KEY_PREFIX);
        let kb = engine.key_builder();
        let first = kb.i_to_outer_key(110);
        let conflicting = kb.i_to_outer_key(111);
        install_lock_cf_test_table(
            &engine,
            1000,
            &[
                (110, lock_bytes(&first, 10)),
                (111, lock_bytes(&conflicting, 11)),
            ],
        );
        let mut iter = lock_read_through_iter(
            &engine,
            false,
            false,
            TsSet::Empty,
            TsSet::from_u64s(vec![10]),
            20,
            IterRescheduler::new(0),
        );
        let mut stats = Statistics::default();
        let mut newer = NewerTsCheckState::NotMetYet;

        let (lower, upper) = lock_range(&engine, 111, 112);
        let err = iter
            .begin_scan(false, lower, upper, &mut stats, &mut newer)
            .unwrap_err();
        assert_key_is_locked(err, &conflicting, 11);
        assert!(!iter.valid());
        assert_eq!(iter.key(), b"");

        let (lower, upper) = lock_range(&engine, 110, 112);
        iter.begin_scan(false, lower, upper, &mut stats, &mut newer)
            .unwrap();
        assert!(iter.valid());
        assert_eq!(iter.key(), first);
        let err = iter
            .next_with_take_current_value(&mut stats, &mut newer)
            .unwrap_err();
        assert_key_is_locked(err, &conflicting, 11);
        assert!(!iter.valid());
        assert_eq!(iter.key(), b"");
    }

    #[test]
    fn test_lock_read_through_iter_stop_and_repeated_begin_scan() {
        let (engine, _) = new_test_engine_opt(true, DEF_BLOCK_SIZE, TABLE_KEY_PREFIX);
        let kb = engine.key_builder();
        let first = kb.i_to_outer_key(120);
        let second = kb.i_to_outer_key(121);
        install_lock_cf_test_table(
            &engine,
            1000,
            &[
                (120, lock_bytes(&first, 10)),
                (121, lock_bytes_with_type(&second, 10, LockType::Delete)),
            ],
        );
        let mut iter = lock_read_through_iter(
            &engine,
            false,
            true,
            TsSet::Empty,
            TsSet::from_u64s(vec![10]),
            20,
            IterRescheduler::new(0),
        );
        let mut stats = Statistics::default();
        let mut newer = NewerTsCheckState::NotMetYet;
        let (lower, upper) = lock_range(&engine, 120, 122);

        iter.begin_scan(false, lower.clone(), upper.clone(), &mut stats, &mut newer)
            .unwrap();
        assert_eq!(iter.key(), first);
        assert_eq!(
            iter.next_with_take_current_value(&mut stats, &mut newer)
                .unwrap()
                .value,
            b"value"
        );
        assert_eq!(iter.key(), second);
        assert!(iter.valid());

        iter.stop();
        assert!(!iter.valid());
        assert_eq!(iter.key(), b"");
        let err = iter
            .begin_scan(true, lower.clone(), upper.clone(), &mut stats, &mut newer)
            .unwrap_err();
        assert_key_is_locked(err, &first, 10);
        assert!(!iter.valid());

        let (delete_lower, delete_upper) = lock_range(&engine, 121, 122);
        let err = iter
            .begin_scan(true, delete_lower, delete_upper, &mut stats, &mut newer)
            .unwrap_err();
        assert_key_is_locked(err, &second, 10);
        assert!(!iter.valid());

        iter.stop();
        iter.begin_scan(false, lower.clone(), upper.clone(), &mut stats, &mut newer)
            .unwrap();
        assert_eq!(iter.key(), first);
        iter.next_with_take_current_value(&mut stats, &mut newer)
            .unwrap();
        assert_eq!(iter.key(), second);

        // A fresh begin_scan restarts even after the iterator has advanced.
        iter.begin_scan(false, lower, upper, &mut stats, &mut newer)
            .unwrap();
        assert_eq!(iter.key(), first);
        iter.next_with_take_current_value(&mut stats, &mut newer)
            .unwrap();
        assert_eq!(iter.key(), second);
        assert!(
            iter.next_with_take_current_value(&mut stats, &mut newer)
                .unwrap()
                .value
                .is_empty()
        );
        assert!(!iter.valid());
        assert_eq!(iter.key(), b"");
        assert_invalid_lock_read(
            iter.next_with_take_current_value(&mut stats, &mut newer)
                .unwrap_err(),
        );
    }

    #[test]
    fn test_lock_read_through_iter_options_and_statistics() {
        let (engine, _) = new_test_engine_opt(true, DEF_BLOCK_SIZE, TABLE_KEY_PREFIX);
        let kb = engine.key_builder();
        let first = kb.i_to_outer_key(130);
        let second = kb.i_to_outer_key(131);
        install_lock_cf_test_table(
            &engine,
            1000,
            &[
                (130, lock_bytes(&first, 10)),
                (131, lock_bytes(&second, 10)),
            ],
        );
        let access = TsSet::from_u64s(vec![10]);
        let (lower, upper) = lock_range(&engine, 130, 132);

        // A bypassed lock and a lock newer than the read timestamp are skipped.
        for (bypass, access_locks, read_ts) in [
            (TsSet::from_u64s(vec![10]), TsSet::Empty, 20),
            (TsSet::Empty, access.clone(), 5),
        ] {
            let mut iter = lock_read_through_iter(
                &engine,
                false,
                false,
                bypass,
                access_locks,
                read_ts,
                IterRescheduler::new(0),
            );
            iter.begin_scan(
                false,
                lower.clone(),
                upper.clone(),
                &mut Statistics::default(),
                &mut NewerTsCheckState::NotMetYet,
            )
            .unwrap();
            assert!(!iter.valid());
        }

        // Both cache policies must preserve scan order and value semantics.
        for fill_cache in [false, true] {
            let mut iter = lock_read_through_iter(
                &engine,
                true,
                fill_cache,
                TsSet::Empty,
                access.clone(),
                20,
                IterRescheduler::new(0),
            );
            let mut stats = Statistics::default();
            let mut newer = NewerTsCheckState::NotMetYet;
            assert!(iter.is_reverse());
            iter.begin_scan(false, lower.clone(), upper.clone(), &mut stats, &mut newer)
                .unwrap();
            assert_eq!(iter.key(), second);
            assert_eq!(iter.scanned_entries(), 1);
            assert!(iter.iter_total_size() > 0);
            let scanned = iter.scanned_entries();
            let size = iter.iter_total_size();
            assert_eq!(iter.take_iter_stats(), (scanned, size));
            assert_eq!(iter.scanned_entries(), 0);
            assert_eq!(iter.iter_total_size(), 0);
            assert_eq!(
                iter.next_with_take_current_value(&mut stats, &mut newer)
                    .unwrap()
                    .value,
                b"value"
            );
            assert_eq!(iter.key(), first);
            assert_eq!(iter.scanned_entries(), 1);
            iter.next_with_take_current_value(&mut stats, &mut newer)
                .unwrap();
            assert!(!iter.valid());
            assert_eq!(iter.scanned_entries(), 1);
        }

        let mut no_access = lock_read_through_iter(
            &engine,
            false,
            false,
            TsSet::Empty,
            TsSet::Empty,
            20,
            IterRescheduler::new(0),
        );
        let err = no_access
            .begin_scan(
                false,
                lower,
                upper,
                &mut Statistics::default(),
                &mut NewerTsCheckState::NotMetYet,
            )
            .unwrap_err();
        assert_key_is_locked(err, &first, 10);
        assert!(!no_access.valid());
    }

    #[test]
    fn test_lock_read_through_iter_skips_between_values_and_reports_later_conflict() {
        let (engine, _) = new_test_engine_opt(true, DEF_BLOCK_SIZE, TABLE_KEY_PREFIX);
        let kb = engine.key_builder();
        let keys = (150..157)
            .map(|index| kb.i_to_outer_key(index))
            .collect::<Vec<_>>();
        install_lock_cf_test_table(
            &engine,
            1000,
            &[
                (150, lock_bytes_with_type(&keys[0], 10, LockType::Lock)),
                (151, lock_bytes(&keys[1], 10)),
                (152, lock_bytes(&keys[2], 30)),
                (153, lock_bytes_with_type(&keys[3], 10, LockType::Delete)),
                (154, lock_bytes_with_type(&keys[4], 10, LockType::Lock)),
                (155, lock_bytes(&keys[5], 10)),
                (156, lock_bytes(&keys[6], 11)),
            ],
        );
        let mut iter = lock_read_through_iter(
            &engine,
            false,
            false,
            TsSet::Empty,
            TsSet::from_u64s(vec![10]),
            20,
            IterRescheduler::new(0),
        );
        let mut stats = Statistics::default();
        let mut newer = NewerTsCheckState::NotMetYet;
        let (lower, upper) = lock_range(&engine, 150, 157);

        iter.begin_scan(false, lower, upper, &mut stats, &mut newer)
            .unwrap();
        assert_eq!(iter.key(), keys[1]);
        assert_eq!(stats.lock.processed_keys, 2);
        assert_eq!(newer, NewerTsCheckState::Met);

        let put = iter
            .next_with_take_current_value(&mut stats, &mut newer)
            .unwrap();
        assert_eq!(put.value, b"value");
        assert_eq!(iter.key(), keys[3]);
        assert_eq!(stats.lock.processed_keys, 4);

        let delete = iter
            .next_with_take_current_value(&mut stats, &mut newer)
            .unwrap();
        assert!(delete.value.is_empty());
        assert_eq!(iter.key(), keys[5]);
        assert_eq!(stats.lock.processed_keys, 6);

        let err = iter
            .next_with_take_current_value(&mut stats, &mut newer)
            .unwrap_err();
        assert_key_is_locked(err, &keys[6], 11);
        assert!(!iter.valid());
        assert_eq!(iter.key(), b"");
        assert_eq!(stats.lock.processed_keys, 7);
    }

    #[test]
    fn test_lock_read_through_iter_begin_scan_repositions_in_both_directions() {
        let (engine, _) = new_test_engine_opt(true, DEF_BLOCK_SIZE, TABLE_KEY_PREFIX);
        let kb = engine.key_builder();
        let keys = (160..164)
            .map(|index| kb.i_to_outer_key(index))
            .collect::<Vec<_>>();
        let locks = (160..164)
            .map(|index| (index, lock_bytes(&keys[index - 160], 10)))
            .collect::<Vec<_>>();
        install_lock_cf_test_table(&engine, 1000, &locks);

        for desc in [false, true] {
            let mut iter = lock_read_through_iter(
                &engine,
                desc,
                false,
                TsSet::Empty,
                TsSet::from_u64s(vec![10]),
                20,
                IterRescheduler::new(0),
            );
            let mut stats = Statistics::default();
            let mut newer = NewerTsCheckState::NotMetYet;
            let (lower, upper) = lock_range(&engine, 160, 164);
            iter.begin_scan(false, lower.clone(), upper.clone(), &mut stats, &mut newer)
                .unwrap();
            assert_eq!(iter.key(), if desc { &keys[3] } else { &keys[0] });

            iter.next_with_take_current_value(&mut stats, &mut newer)
                .unwrap();
            let (middle_lower, middle_upper) = lock_range(&engine, 161, 163);
            iter.begin_scan(
                false,
                middle_lower.clone(),
                middle_upper.clone(),
                &mut stats,
                &mut newer,
            )
            .unwrap();
            assert_eq!(iter.key(), if desc { &keys[2] } else { &keys[1] });
            assert_eq!(
                iter.next_with_take_current_value(&mut stats, &mut newer)
                    .unwrap()
                    .value,
                b"value"
            );
            assert_eq!(iter.key(), if desc { &keys[1] } else { &keys[2] });
            iter.next_with_take_current_value(&mut stats, &mut newer)
                .unwrap();
            assert!(!iter.valid(), "range end must be exclusive; desc={}", desc);

            // Repeating a consumed range and then selecting an empty range
            // must replace, rather than retain, the previous current value.
            iter.begin_scan(false, middle_lower, middle_upper, &mut stats, &mut newer)
                .unwrap();
            assert_eq!(iter.key(), if desc { &keys[2] } else { &keys[1] });
            let (empty_lower, empty_upper) = lock_range(&engine, 162, 162);
            iter.begin_scan(false, empty_lower, empty_upper, &mut stats, &mut newer)
                .unwrap();
            assert!(!iter.valid());
            assert_eq!(iter.key(), b"");

            iter.begin_scan(false, lower, upper, &mut stats, &mut newer)
                .unwrap();
            assert_eq!(iter.key(), if desc { &keys[3] } else { &keys[0] });
        }
    }

    #[test]
    fn test_lock_scanner_begin_scan_replaces_range_and_stop_discards_current() {
        let (engine, _) = new_test_engine_opt(true, DEF_BLOCK_SIZE, TABLE_KEY_PREFIX);
        let kb = engine.key_builder();
        let lock_key = kb.i_to_outer_key(170);
        let put_key = kb.i_to_outer_key(171);
        let delete_key = kb.i_to_outer_key(172);
        install_lock_cf_test_table(
            &engine,
            1000,
            &[
                (170, lock_bytes_with_type(&lock_key, 10, LockType::Lock)),
                (171, lock_bytes(&put_key, 10)),
                (172, lock_bytes_with_type(&delete_key, 10, LockType::Delete)),
            ],
        );

        for desc in [false, true] {
            let mut scanner = lock_scanner(
                &engine,
                desc,
                TsSet::Empty,
                TsSet::from_u64s(vec![10]),
                IterRescheduler::new(0),
            );
            let mut stats = Statistics::default();
            let mut newer = NewerTsCheckState::NotMetYet;
            assert!(!scanner.valid());
            assert_eq!(scanner.key(), b"");
            assert_invalid_lock_read(
                scanner
                    .next_read_through_with_take_current(&mut stats, &mut newer)
                    .unwrap_err(),
            );

            let (lower, upper) = lock_range(&engine, 173, 174);
            scanner
                .begin_scan(false, lower, upper, &mut stats, &mut newer)
                .unwrap();
            assert!(!scanner.valid());
            assert_eq!(newer, NewerTsCheckState::NotMetYet);
            assert_eq!(stats.lock.processed_keys, 0);

            let (lower, upper) = lock_range(&engine, 170, 171);
            scanner
                .begin_scan(false, lower, upper, &mut stats, &mut newer)
                .unwrap();
            assert!(!scanner.valid());
            assert_eq!(stats.lock.processed_keys, 1);
            assert_eq!(newer, NewerTsCheckState::Met);

            let (lower, upper) = lock_range(&engine, 171, 173);
            scanner
                .begin_scan(false, lower.clone(), upper.clone(), &mut stats, &mut newer)
                .unwrap();
            assert_eq!(scanner.key(), if desc { &delete_key } else { &put_key });
            assert_eq!(scanner.cached_read_through_locks.len(), 2);
            assert_eq!(stats.lock.processed_keys, 3);
            assert_eq!(newer, NewerTsCheckState::Met);

            // Re-beginning before consumption must discard the old cache.
            let (single_lower, single_upper) = lock_range(&engine, 172, 173);
            scanner
                .begin_scan(false, single_lower, single_upper, &mut stats, &mut newer)
                .unwrap();
            assert_eq!(scanner.key(), delete_key);
            let (key, entry) = scanner
                .next_read_through_with_take_current(&mut stats, &mut newer)
                .unwrap();
            assert_eq!(key, delete_key);
            assert!(entry.value.is_empty());
            assert!(!scanner.valid());

            scanner.max_read_through_lock_cache_bytes = 0;
            scanner
                .begin_scan(false, lower, upper, &mut stats, &mut newer)
                .unwrap();
            assert!(scanner.valid());
            assert!(scanner.pending_uncached_range.is_some());
            scanner.stop();
            assert!(!scanner.valid());
            assert_eq!(scanner.key(), b"");
            assert!(scanner.cached_read_through_locks.is_empty());
            assert!(scanner.pending_uncached_range.is_none());
            assert_invalid_lock_read(
                scanner
                    .next_read_through_with_take_current(&mut stats, &mut newer)
                    .unwrap_err(),
            );
        }
    }

    #[test]
    fn test_lock_scanner_conflict_discards_partial_cache_and_records_newer_data() {
        let (engine, _) = new_test_engine_opt(true, DEF_BLOCK_SIZE, TABLE_KEY_PREFIX);
        let kb = engine.key_builder();
        let readable = kb.i_to_outer_key(180);
        let conflicting = kb.i_to_outer_key(181);
        let deleted = kb.i_to_outer_key(182);
        install_lock_cf_test_table(
            &engine,
            1000,
            &[
                (180, lock_bytes(&readable, 10)),
                (181, lock_bytes(&conflicting, 11)),
                (182, lock_bytes_with_type(&deleted, 10, LockType::Delete)),
            ],
        );

        for desc in [false, true] {
            let mut scanner = lock_scanner(
                &engine,
                desc,
                TsSet::Empty,
                TsSet::from_u64s(vec![10]),
                IterRescheduler::new(0),
            );
            let mut stats = Statistics::default();
            let mut newer = NewerTsCheckState::NotMetYet;
            let (lower, upper) = lock_range(&engine, 180, 181);
            scanner
                .begin_scan(false, lower.clone(), upper.clone(), &mut stats, &mut newer)
                .unwrap();
            assert_eq!(scanner.key(), readable);

            let (whole_lower, whole_upper) = lock_range(&engine, 180, 182);
            let err = scanner
                .begin_scan(false, whole_lower, whole_upper, &mut stats, &mut newer)
                .unwrap_err();
            assert_scan_key_is_locked(err, &conflicting, 11);
            assert!(!scanner.valid());
            assert_eq!(scanner.key(), b"");
            assert!(scanner.cached_read_through_locks.is_empty());
            assert_eq!(newer, NewerTsCheckState::Met);
            assert_eq!(stats.lock.processed_keys, if desc { 2 } else { 3 });
            assert_invalid_lock_read(
                scanner
                    .next_read_through_with_take_current(&mut stats, &mut newer)
                    .unwrap_err(),
            );

            // Both committed Put and Delete require a write record when the
            // caller requests the commit timestamp.
            let err = scanner
                .begin_scan(true, lower.clone(), upper.clone(), &mut stats, &mut newer)
                .unwrap_err();
            assert_scan_key_is_locked(err, &readable, 10);
            assert!(!scanner.valid());
            let (delete_lower, delete_upper) = lock_range(&engine, 182, 183);
            let err = scanner
                .begin_scan(true, delete_lower, delete_upper, &mut stats, &mut newer)
                .unwrap_err();
            assert_scan_key_is_locked(err, &deleted, 10);
            assert!(!scanner.valid());
            scanner
                .begin_scan(false, lower, upper, &mut stats, &mut newer)
                .unwrap();
            assert_eq!(scanner.key(), readable);
        }
    }

    #[test]
    fn test_lock_scanner_skipped_locks_update_statistics_and_newer_data() {
        let (engine, _) = new_test_engine_opt(true, DEF_BLOCK_SIZE, TABLE_KEY_PREFIX);
        let kb = engine.key_builder();
        let keys = (185..189)
            .map(|index| kb.i_to_outer_key(index))
            .collect::<Vec<_>>();
        install_lock_cf_test_table(
            &engine,
            1000,
            &[
                (185, lock_bytes_with_type(&keys[0], 10, LockType::Lock)),
                (186, lock_bytes(&keys[1], 11)),
                (187, lock_bytes(&keys[2], 30)),
                (188, lock_bytes(&keys[3], 10)),
            ],
        );
        let mut scanner = lock_scanner(
            &engine,
            false,
            TsSet::from_u64s(vec![11]),
            TsSet::from_u64s(vec![10]),
            IterRescheduler::new(0),
        );
        let mut stats = Statistics::default();
        let mut newer = NewerTsCheckState::NotMetYet;
        let (lower, upper) = lock_range(&engine, 185, 189);
        scanner
            .begin_scan(false, lower.clone(), upper.clone(), &mut stats, &mut newer)
            .unwrap();
        assert_eq!(scanner.cached_read_through_locks.len(), 1);
        assert_eq!(scanner.key(), keys[3]);
        assert_eq!(stats.lock.processed_keys, 4);
        assert_eq!(stats.lock.bypass_resolved, 1);
        assert_eq!(stats.lock.readthrough, 1);
        assert_eq!(stats.lock.flow_stats.read_keys, 4);
        assert_eq!(newer, NewerTsCheckState::Met);
        let (key, entry) = scanner
            .next_read_through_with_take_current(&mut stats, &mut newer)
            .unwrap();
        assert_eq!(key, keys[3]);
        assert_eq!(entry.value, b"value");
        assert!(!scanner.valid());
        assert_eq!(stats.lock.processed_keys, 4);

        let mut unknown = NewerTsCheckState::Unknown;
        scanner
            .begin_scan(
                false,
                lower,
                upper,
                &mut Statistics::default(),
                &mut unknown,
            )
            .unwrap();
        assert_eq!(unknown, NewerTsCheckState::Unknown);
    }

    #[test]
    fn test_lock_scanner_cache_limit_keeps_crossing_entry_and_revisits_suffix() {
        let (engine, _) = new_test_engine_opt(true, DEF_BLOCK_SIZE, TABLE_KEY_PREFIX);
        let kb = engine.key_builder();
        let keys = (190..197)
            .map(|index| kb.i_to_outer_key(index))
            .collect::<Vec<_>>();
        // Keep a resolved lock inside the revisited suffix in either direction.
        let locks = (190..197)
            .map(|index| {
                (
                    index,
                    lock_bytes(&keys[index - 190], if index == 193 { 11 } else { 10 }),
                )
            })
            .collect::<Vec<_>>();
        install_lock_cf_test_table(&engine, 1000, &locks);

        for desc in [false, true] {
            let mut scanner = lock_scanner(
                &engine,
                desc,
                TsSet::from_u64s(vec![11]),
                TsSet::from_u64s(vec![10]),
                IterRescheduler::new(0),
            );
            let mut stats = Statistics::default();
            let mut newer = NewerTsCheckState::NotMetYet;
            let (lower, upper) = lock_range(&engine, 190, 197);
            scanner.max_read_through_lock_cache_bytes = keys[0].len() + b"value".len();
            scanner
                .begin_scan(false, lower.clone(), upper.clone(), &mut stats, &mut newer)
                .unwrap();
            assert_eq!(scanner.cached_read_through_locks.len(), 2);
            assert!(scanner.pending_uncached_range.is_some());
            assert!(!scanner.remain_read_through_locks.valid());
            assert_eq!(stats.lock.processed_keys, 7);
            // Hint counts cover the entire initial check, even before any row
            // is consumed, but must exclude internal rechecks.
            assert_eq!(stats.lock.readthrough, 6);
            assert_eq!(stats.lock.bypass_resolved, 1);
            assert_eq!(stats.lock.readthrough_used, 0);
            assert_eq!(stats.lock.readthrough_reread, 0);
            assert_eq!(newer, NewerTsCheckState::Met);
            // Only the full initial pass has run; the suffix is not positioned.
            assert_eq!(scanner.scanned_entries(), 7);
            let size = scanner.iter_total_size();
            assert!(size > 0);
            assert_eq!(scanner.take_iter_stats(), (7, size));
            assert_eq!(scanner.scanned_entries(), 0);
            assert_eq!(scanner.iter_total_size(), 0);
            assert!(scanner.valid());

            let mut first_stats = std::mem::take(&mut stats);
            let expected = if desc {
                keys.iter().rev().collect::<Vec<_>>()
            } else {
                keys.iter().collect::<Vec<_>>()
            };
            for (index, expected_key) in expected
                .into_iter()
                .filter(|key| *key != &keys[3])
                .enumerate()
            {
                assert_eq!(scanner.key(), expected_key);
                let (key, entry) = scanner
                    .next_read_through_with_take_current(&mut stats, &mut newer)
                    .unwrap();
                assert_eq!(&key, expected_key);
                assert_eq!(entry.value, b"value");
                // The first two values are reused; the suffix is reread only
                // as it is consumed, even though the iterator reads ahead.
                assert_eq!(stats.lock.readthrough_used, index + 1);
                assert_eq!(stats.lock.readthrough_reread, (index + 1).saturating_sub(2));
                if index < 2 {
                    // Even returning the last cached entry must not seek the suffix.
                    assert!(scanner.pending_uncached_range.is_some());
                    assert!(!scanner.remain_read_through_locks.valid());
                    assert_eq!(stats.lock.processed_keys, 0);
                    assert_eq!(stats.lock.seek, 0);
                    assert_eq!(scanner.scanned_entries(), 0);
                    assert_eq!(scanner.iter_total_size(), 0);
                } else {
                    assert!(scanner.pending_uncached_range.is_none());
                }
            }
            assert!(!scanner.valid());
            assert_eq!(scanner.key(), b"");
            assert_eq!(stats.lock.processed_keys, 5);
            assert_eq!(stats.lock.readthrough, 0);
            assert_eq!(stats.lock.bypass_resolved, 0);
            first_stats.add(&stats);
            stats = first_stats;
            assert_eq!(stats.lock.processed_keys, 12);
            assert_eq!(stats.lock.readthrough, 6);
            assert_eq!(stats.lock.bypass_resolved, 1);
            assert_eq!(stats.lock.readthrough_used, 6);
            assert_eq!(stats.lock.readthrough_reread, 4);
            assert_eq!(scanner.scanned_entries(), 5);
            assert_eq!(newer, NewerTsCheckState::Met);

            scanner.max_read_through_lock_cache_bytes = usize::MAX;
            scanner
                .begin_scan(false, lower, upper, &mut stats, &mut newer)
                .unwrap();
            assert_eq!(scanner.cached_read_through_locks.len(), 6);
            assert!(scanner.pending_uncached_range.is_none());
            assert!(!scanner.remain_read_through_locks.valid());
            // Starting another scan must re-enable hint counting.
            assert_eq!(stats.lock.readthrough, 12);
            assert_eq!(stats.lock.bypass_resolved, 2);
            assert_eq!(stats.lock.readthrough_used, 6);
            assert_eq!(stats.lock.readthrough_reread, 4);
        }
    }

    #[test]
    fn test_lock_scanner_revisits_single_uncached_lock_in_both_directions() {
        for desc in [false, true] {
            let (engine, applier_tx) = new_test_engine_opt(true, DEF_BLOCK_SIZE, TABLE_KEY_PREFIX);
            let kb = engine.key_builder();
            let keys = [kb.i_to_outer_key(195), kb.i_to_outer_key(196)];
            install_lock_cf_test_table(
                &engine,
                1000,
                &[
                    (195, lock_bytes(&keys[0], 10)),
                    (196, lock_bytes(&keys[1], 10)),
                ],
            );

            let uncached_key = if desc { &keys[0] } else { &keys[1] };
            let mut exclusive_upper = uncached_key.clone();
            exclusive_upper.push(0);
            let mut wb = WriteBatch::default();
            wb.reset(1);
            wb.put(
                LOCK_CF,
                &exclusive_upper,
                &lock_bytes_with_type(&exclusive_upper, 10, LockType::Lock),
                0,
                &[],
                0,
            );
            write_data(wb, &applier_tx);

            let mut scanner = lock_scanner(
                &engine,
                desc,
                TsSet::Empty,
                TsSet::from_u64s(vec![10]),
                IterRescheduler::new(0),
            );
            scanner.max_read_through_lock_cache_bytes = 0;
            let mut stats = Statistics::default();
            let mut newer = NewerTsCheckState::NotMetYet;
            let (lower, upper) = lock_range(&engine, 195, 197);
            scanner
                .begin_scan(false, lower, upper, &mut stats, &mut newer)
                .unwrap();

            // The uncached range is [key, key + 0x00) in either direction.
            // The extra Lock at its exclusive end is checked only in the
            // initial pass, not in the iterator's second pass.
            assert_eq!(scanner.cached_read_through_locks.len(), 1);
            assert!(scanner.pending_uncached_range.is_some());
            assert!(!scanner.remain_read_through_locks.valid());
            assert_eq!(stats.lock.processed_keys, 3);
            assert_eq!(newer, NewerTsCheckState::Met);

            let cached_key = if desc { &keys[1] } else { &keys[0] };
            assert_eq!(scanner.key(), cached_key);
            let (key, entry) = scanner
                .next_read_through_with_take_current(&mut stats, &mut newer)
                .unwrap();
            assert_eq!(&key, cached_key);
            assert_eq!(entry.value, b"value");
            assert_eq!(scanner.key(), uncached_key);
            assert!(scanner.valid());
            assert!(!scanner.remain_read_through_locks.valid());
            assert_eq!(stats.lock.processed_keys, 3);
            let (key, entry) = scanner
                .next_read_through_with_take_current(&mut stats, &mut newer)
                .unwrap();
            assert_eq!(&key, uncached_key);
            assert_eq!(entry.value, b"value");
            assert!(!scanner.valid());
            assert_eq!(scanner.key(), b"");
            assert_eq!(stats.lock.processed_keys, 4);
            assert_eq!(stats.lock.get, 0);
        }
    }

    #[test]
    fn test_lock_scanner_revisited_range_respects_exclusive_bounds_in_both_directions() {
        for desc in [false, true] {
            let (engine, applier_tx) = new_test_engine_opt(true, DEF_BLOCK_SIZE, TABLE_KEY_PREFIX);
            let kb = engine.key_builder();
            let keys = (200..203)
                .map(|index| kb.i_to_outer_key(index))
                .collect::<Vec<_>>();
            let locks = (200..203)
                .map(|index| (index, lock_bytes(&keys[index - 200], 10)))
                .collect::<Vec<_>>();
            install_lock_cf_test_table(&engine, 1000, &locks);

            let mut upper_bound = keys[2].clone();
            upper_bound.push(0);
            let mut wb = WriteBatch::default();
            wb.reset(1);
            // A conflicting lock at the original exclusive upper bound must
            // not be visited by either the initial scan or the second scan.
            wb.put(
                LOCK_CF,
                &upper_bound,
                &lock_bytes(&upper_bound, 11),
                0,
                &[],
                0,
            );
            if desc {
                // Reverse scanning revisits a suffix with an exclusive upper
                // bound of first_uncached_key + 0x00. This skipped lock is
                // exactly at that bound and must not be visited twice.
                let mut inner_upper_bound = keys[1].clone();
                inner_upper_bound.push(0);
                wb.put(
                    LOCK_CF,
                    &inner_upper_bound,
                    &lock_bytes_with_type(&inner_upper_bound, 10, LockType::Lock),
                    0,
                    &[],
                    0,
                );
            }
            write_data(wb, &applier_tx);

            let mut scanner = lock_scanner(
                &engine,
                desc,
                TsSet::Empty,
                TsSet::from_u64s(vec![10]),
                IterRescheduler::new(0),
            );
            scanner.max_read_through_lock_cache_bytes = 0;
            let mut stats = Statistics::default();
            let mut newer = NewerTsCheckState::NotMetYet;
            scanner
                .begin_scan(
                    false,
                    Bytes::from(keys[0].clone()),
                    Bytes::from(upper_bound),
                    &mut stats,
                    &mut newer,
                )
                .unwrap();
            assert_eq!(scanner.cached_read_through_locks.len(), 1);
            assert!(scanner.pending_uncached_range.is_some());
            assert!(!scanner.remain_read_through_locks.valid());
            assert_eq!(newer, NewerTsCheckState::Met);

            let expected = if desc {
                keys.iter().rev().collect::<Vec<_>>()
            } else {
                keys.iter().collect::<Vec<_>>()
            };
            for expected_key in expected {
                assert_eq!(scanner.key(), expected_key);
                let (key, entry) = scanner
                    .next_read_through_with_take_current(&mut stats, &mut newer)
                    .unwrap();
                assert_eq!(&key, expected_key);
                assert_eq!(entry.value, b"value");
            }
            assert!(!scanner.valid());
            assert_eq!(scanner.key(), b"");
            assert_eq!(stats.lock.processed_keys, if desc { 6 } else { 5 });
        }
    }

    #[test]
    fn test_lock_scanner_oversized_value_keeps_key_and_updates_point_get_statistics() {
        let (engine, applier_tx) = new_test_engine_opt(true, DEF_BLOCK_SIZE, TABLE_KEY_PREFIX);
        let kb = engine.key_builder();
        let keys = (210..213)
            .map(|index| kb.i_to_outer_key(index))
            .collect::<Vec<_>>();
        let oversized_lock = Lock::new(
            LockType::Put,
            keys[1].clone(),
            TimeStamp::new(10),
            3000,
            Some(b"123456".to_vec()),
            TimeStamp::zero(),
            1,
            TimeStamp::zero(),
        )
        .to_bytes();
        let mut wb = WriteBatch::default();
        wb.reset(1);
        wb.put(LOCK_CF, &keys[0], &lock_bytes(&keys[0], 10), 0, &[], 0);
        wb.put(LOCK_CF, &keys[1], &oversized_lock, 0, &[], 0);
        wb.put(
            LOCK_CF,
            &keys[2],
            &lock_bytes_with_type(&keys[2], 10, LockType::Delete),
            0,
            &[],
            0,
        );
        write_data(wb, &applier_tx);

        let mut scanner = lock_scanner(
            &engine,
            false,
            TsSet::Empty,
            TsSet::from_u64s(vec![10]),
            IterRescheduler::new(0),
        );
        scanner.max_cached_read_through_value_bytes = 5;
        let mut stats = Statistics::default();
        let mut newer = NewerTsCheckState::NotMetYet;
        let (lower, upper) = lock_range(&engine, 210, 213);
        scanner
            .begin_scan(false, lower, upper, &mut stats, &mut newer)
            .unwrap();
        assert_eq!(scanner.cached_read_through_locks.len(), 3);
        assert!(scanner.cached_read_through_locks[0].1.is_some());
        assert!(scanner.cached_read_through_locks[1].1.is_none());
        assert!(scanner.cached_read_through_locks[2].1.is_some());
        assert!(!scanner.remain_read_through_locks.valid());
        assert_eq!(stats.lock.processed_keys, 3);
        assert_eq!(stats.lock.get, 0);
        assert_eq!(stats.lock.readthrough, 3);
        assert_eq!(stats.total_size, 0);
        assert_eq!(stats.lock.readthrough_used, 0);
        assert_eq!(stats.lock.readthrough_reread, 0);
        assert_eq!(newer, NewerTsCheckState::Met);

        let (_, small) = scanner
            .next_read_through_with_take_current(&mut stats, &mut newer)
            .unwrap();
        assert_eq!(small.value, b"value");
        assert_eq!(stats.lock.get, 0);
        assert_eq!(stats.lock.readthrough_used, 1);
        assert_eq!(stats.lock.readthrough_reread, 0);
        let (key, large) = scanner
            .next_read_through_with_take_current(&mut stats, &mut newer)
            .unwrap();
        assert_eq!(key, keys[1]);
        assert_eq!(large.value, b"123456");
        assert_eq!(stats.lock.readthrough_used, 2);
        assert_eq!(stats.lock.readthrough_reread, 1);
        assert_eq!(stats.lock.get, 1);
        assert_eq!(stats.lock.processed_keys, 4);
        assert_eq!(stats.lock.flow_stats.read_keys, 4);
        assert_eq!(stats.total_size, keys[1].len() + oversized_lock.len());
        // The fallback only reloads the value; it does not check the hint again.
        assert_eq!(stats.lock.readthrough, 3);
        let (_, deleted) = scanner
            .next_read_through_with_take_current(&mut stats, &mut newer)
            .unwrap();
        assert!(deleted.value.is_empty());
        assert_eq!(stats.lock.get, 1);
        assert_eq!(stats.lock.readthrough_used, 3);
        assert_eq!(stats.lock.readthrough_reread, 1);
        assert!(!scanner.valid());
        assert_eq!(newer, NewerTsCheckState::Met);
    }

    #[test]
    fn test_lock_scanner_oversized_cached_value_keeps_suffix_unpositioned() {
        let (engine, _) = new_test_engine_opt(true, DEF_BLOCK_SIZE, TABLE_KEY_PREFIX);
        let kb = engine.key_builder();
        let keys = [kb.i_to_outer_key(213), kb.i_to_outer_key(214)];
        install_lock_cf_test_table(
            &engine,
            1000,
            &[
                (213, lock_bytes(&keys[0], 10)),
                (214, lock_bytes(&keys[1], 10)),
            ],
        );

        for desc in [false, true] {
            let (cached_key, uncached_key) = if desc {
                (&keys[1], &keys[0])
            } else {
                (&keys[0], &keys[1])
            };
            let mut scanner = lock_scanner(
                &engine,
                desc,
                TsSet::Empty,
                TsSet::from_u64s(vec![10]),
                IterRescheduler::new(0),
            );
            scanner.max_cached_read_through_value_bytes = b"value".len() - 1;
            scanner.max_read_through_lock_cache_bytes = 0;
            let mut stats = Statistics::default();
            let mut newer = NewerTsCheckState::NotMetYet;
            let (lower, upper) = lock_range(&engine, 213, 215);
            scanner
                .begin_scan(false, lower, upper, &mut stats, &mut newer)
                .unwrap();
            assert_eq!(scanner.cached_read_through_locks.len(), 1);
            assert!(scanner.cached_read_through_locks[0].1.is_none());
            assert!(scanner.pending_uncached_range.is_some());
            assert_eq!(stats.lock.processed_keys, 2);
            let initial_seeks = stats.lock.seek;

            // Reload the oversized cached value without seeking the suffix.
            let (key, entry) = scanner
                .next_read_through_with_take_current(&mut stats, &mut newer)
                .unwrap();
            assert_eq!(&key, cached_key);
            assert_eq!(entry.value, b"value");
            assert!(scanner.cached_read_through_locks.is_empty());
            assert!(scanner.valid());
            assert_eq!(scanner.key(), uncached_key);
            assert!(scanner.pending_uncached_range.is_some());
            assert!(!scanner.remain_read_through_locks.valid());
            assert_eq!(scanner.scanned_entries(), 2);
            assert_eq!(stats.lock.seek, initial_seeks);
            assert_eq!(stats.lock.get, 1);
            assert_eq!(stats.lock.processed_keys, 3);
            assert_eq!(stats.lock.readthrough, 2);
            assert_eq!(stats.lock.readthrough_used, 1);
            assert_eq!(stats.lock.readthrough_reread, 1);

            // Only consuming the next entry positions and rereads the suffix.
            let (key, entry) = scanner
                .next_read_through_with_take_current(&mut stats, &mut newer)
                .unwrap();
            assert_eq!(&key, uncached_key);
            assert_eq!(entry.value, b"value");
            assert!(!scanner.valid());
            assert!(scanner.pending_uncached_range.is_none());
            assert_eq!(stats.lock.get, 1);
            assert_eq!(stats.lock.processed_keys, 4);
            assert_eq!(stats.lock.readthrough, 2);
            assert_eq!(stats.lock.readthrough_used, 2);
            assert_eq!(stats.lock.readthrough_reread, 2);
        }
    }

    #[test]
    fn test_lock_scanner_reschedules_after_cache_overflow_and_stat_reset() {
        let (engine, _) = new_test_engine_opt(true, DEF_BLOCK_SIZE, TABLE_KEY_PREFIX);
        let kb = engine.key_builder();
        let locks = (220..232)
            .map(|index| {
                let key = kb.i_to_outer_key(index);
                (index, lock_bytes(&key, 10))
            })
            .collect::<Vec<_>>();
        install_lock_cf_test_table(&engine, 1000, &locks);

        let checkpoint_counter = Arc::new(AtomicUsize::new(0));
        let mut rescheduler = IterRescheduler::new(2);
        rescheduler.checkpoint_counter = Some(checkpoint_counter.clone());
        let mut scanner = lock_scanner(
            &engine,
            false,
            TsSet::Empty,
            TsSet::from_u64s(vec![10]),
            rescheduler,
        );
        scanner.max_read_through_lock_cache_bytes = 0;
        let mut stats = Statistics::default();
        let mut newer = NewerTsCheckState::NotMetYet;
        let (lower, upper) = lock_range(&engine, 220, 232);
        block_on(scanner.begin_scan_async(false, lower, upper, &mut stats, &mut newer)).unwrap();
        assert_eq!(stats.lock.readthrough, 12);
        let first_checkpoints = checkpoint_counter.load(Ordering::SeqCst);
        assert_eq!(stats.lock.readthrough_used, 0);
        assert_eq!(stats.lock.readthrough_reread, 0);
        assert!(first_checkpoints > 0);
        let scanned = scanner.scanned_entries();
        let next_check = scanner
            .remain_read_through_locks
            .rescheduler
            .next_check_reschedule;
        assert_eq!(scanner.take_iter_stats().0, scanned);
        assert_eq!(scanner.scanned_entries(), 0);
        assert_eq!(
            scanner
                .remain_read_through_locks
                .rescheduler
                .next_check_reschedule,
            next_check.saturating_sub(scanned)
        );
        while scanner.valid() {
            block_on(scanner.next_read_through_with_take_current_async(&mut stats, &mut newer))
                .unwrap();
        }
        assert_eq!(stats.lock.processed_keys, 23);
        assert_eq!(stats.lock.readthrough, 12);
        assert_eq!(stats.lock.readthrough_used, 12);
        assert_eq!(stats.lock.readthrough_reread, 11);
        assert_eq!(newer, NewerTsCheckState::Met);
        assert!(
            checkpoint_counter.load(Ordering::SeqCst) > first_checkpoints,
            "taking iterator stats must not suppress later checkpoints"
        );
    }

    #[test]
    fn test_iter_rescheduler_checkpoint_cadence_survives_stat_reset() {
        let checkpoint_counter = Arc::new(AtomicUsize::new(0));
        let mut rescheduler = IterRescheduler::new(3);
        rescheduler.checkpoint_counter = Some(checkpoint_counter.clone());
        for current in [0, 2] {
            block_on(rescheduler.may_yield_async(current));
        }
        assert_eq!(checkpoint_counter.load(Ordering::SeqCst), 0);
        block_on(rescheduler.may_yield_async(3));
        assert_eq!(checkpoint_counter.load(Ordering::SeqCst), 1);
        block_on(rescheduler.may_yield_async(5));
        assert_eq!(checkpoint_counter.load(Ordering::SeqCst), 1);
        block_on(rescheduler.may_yield_async(9));
        assert_eq!(checkpoint_counter.load(Ordering::SeqCst), 2);

        // Simulate take_iter_stats clearing an iterator's count at nine keys.
        rescheduler.on_current_reset(9, 0);
        block_on(rescheduler.may_yield_async(2));
        assert_eq!(checkpoint_counter.load(Ordering::SeqCst), 2);
        block_on(rescheduler.may_yield_async(3));
        assert_eq!(checkpoint_counter.load(Ordering::SeqCst), 3);

        // A reset after the deadline has passed makes the next check due at
        // the new counter position, including when that position is nonzero.
        rescheduler.on_current_reset(100, 7);
        block_on(rescheduler.may_yield_async(6));
        assert_eq!(checkpoint_counter.load(Ordering::SeqCst), 3);
        block_on(rescheduler.may_yield_async(7));
        assert_eq!(checkpoint_counter.load(Ordering::SeqCst), 4);

        // Rebasing near the counter limit must not overflow.
        rescheduler.on_current_reset(0, usize::MAX);
        assert_eq!(rescheduler.next_check_reschedule, usize::MAX);

        let mut disabled = IterRescheduler::new(0);
        disabled.checkpoint_counter = Some(checkpoint_counter.clone());
        block_on(disabled.may_yield_async(usize::MAX));
        disabled.on_current_reset(usize::MAX, 0);
        assert_eq!(checkpoint_counter.load(Ordering::SeqCst), 4);
    }

    #[test]
    fn test_lock_read_through_iter_reschedules_after_take_iter_stats() {
        let (engine, _) = new_test_engine_opt(true, DEF_BLOCK_SIZE, TABLE_KEY_PREFIX);
        let kb = engine.key_builder();
        let locks = (140..148)
            .map(|index| {
                let key = kb.i_to_outer_key(index);
                (index, lock_bytes(&key, 10))
            })
            .collect::<Vec<_>>();
        install_lock_cf_test_table(&engine, 1000, &locks);

        let checkpoint_counter = Arc::new(AtomicUsize::new(0));
        let mut rescheduler = IterRescheduler::new(2);
        rescheduler.checkpoint_counter = Some(checkpoint_counter.clone());
        let mut iter = lock_read_through_iter(
            &engine,
            false,
            false,
            TsSet::Empty,
            TsSet::from_u64s(vec![10]),
            20,
            rescheduler,
        );
        let mut stats = Statistics::default();
        let mut newer = NewerTsCheckState::NotMetYet;
        let (lower, upper) = lock_range(&engine, 140, 148);
        block_on(iter.begin_scan_async(false, lower, upper, &mut stats, &mut newer)).unwrap();
        for _ in 0..3 {
            block_on(iter.next_with_take_current_value_async(&mut stats, &mut newer)).unwrap();
        }
        let first_checkpoints = checkpoint_counter.load(Ordering::SeqCst);
        assert!(
            first_checkpoints > 0,
            "the first keys should trigger a checkpoint"
        );

        let scanned = iter.scanned_entries();
        let next_check = iter.rescheduler.next_check_reschedule;
        assert_eq!(iter.take_iter_stats().0, scanned);
        assert_eq!(iter.scanned_entries(), 0);
        assert_eq!(
            iter.rescheduler.next_check_reschedule,
            next_check.saturating_sub(scanned)
        );
        while iter.valid() {
            block_on(iter.next_with_take_current_value_async(&mut stats, &mut newer)).unwrap();
        }
        assert!(
            checkpoint_counter.load(Ordering::SeqCst) > first_checkpoints,
            "clearing iterator stats must not suppress later checkpoints"
        );
    }

    fn write_data(wb: WriteBatch, applier_tx: &mpsc::Sender<ApplyTask>) {
        let (result_tx, result_rx) = mpsc::bounded(1);
        applier_tx.send(ApplyTask::new_wb(wb, result_tx)).unwrap();
        result_rx.recv().unwrap().unwrap();
    }

    fn switch_mem_table(applier_tx: &mpsc::Sender<ApplyTask>) {
        let mut wb = WriteBatch::default();
        wb.reset(1);
        wb.set_switch_mem_table();
        write_data(wb, applier_tx);
    }

    fn write_value(
        applier_tx: &mpsc::Sender<ApplyTask>,
        key: &[u8],
        value: &[u8],
        start_ts: u64,
        commit_ts: u64,
    ) {
        let mut wb = WriteBatch::default();
        wb.reset(1);
        wb.put(
            WRITE_CF,
            key,
            value,
            0,
            &UserMeta::new(start_ts, commit_ts).to_array(),
            commit_ts,
        );
        write_data(wb, applier_tx);
    }

    fn write_delete(
        applier_tx: &mpsc::Sender<ApplyTask>,
        key: &[u8],
        start_ts: u64,
        commit_ts: u64,
    ) {
        let mut wb = WriteBatch::default();
        wb.reset(1);
        wb.put(
            WRITE_CF,
            key,
            &[],
            0,
            &UserMeta::new(start_ts, commit_ts).to_array(),
            commit_ts,
        );
        write_data(wb, applier_tx);
    }

    fn write_lock(applier_tx: &mpsc::Sender<ApplyTask>, key: &[u8], start_ts: u64) {
        let mut wb = WriteBatch::default();
        wb.reset(1);
        wb.put(
            LOCK_CF,
            key,
            &lock_bytes_with_type(key, start_ts, LockType::Lock),
            0,
            &[],
            0,
        );
        write_data(wb, applier_tx);
    }

    fn cloud_store_with_cache_check(
        engine: &TestEngine,
        start_ts: u64,
        check_has_newer_ts_data: bool,
    ) -> CloudStore<RegionSnapshot> {
        let snap = engine.get_shard(1).unwrap().new_snap_access();
        let region_snapshot = RegionSnapshot::from_snapshot(snap, None, None);
        CloudStore::new(
            region_snapshot,
            start_ts,
            TsSet::Empty,
            TsSet::Empty,
            false,
            check_has_newer_ts_data,
            ReadRescheduleOptions::default(),
        )
    }

    fn cloud_store(engine: &TestEngine, start_ts: u64) -> CloudStore<RegionSnapshot> {
        cloud_store_with_cache_check(engine, start_ts, true)
    }

    fn scanner_with_cache_check(
        engine: &TestEngine,
        start_ts: u64,
        lower: usize,
        upper: usize,
        check_has_newer_ts_data: bool,
    ) -> CloudStoreScanner {
        let kb = engine.key_builder();
        let snap = engine.get_shard(1).unwrap().new_snap_access();
        CloudStoreScanner::new(
            snap,
            false,
            false,
            TsSet::Empty,
            TsSet::Empty,
            start_ts,
            Some(Key::from_raw(&kb.i_to_outer_key(lower))),
            Some(Key::from_raw(&kb.i_to_outer_key(upper))),
            false,
            check_has_newer_ts_data,
            false,
            DEFAULT_CLOUD_STORE_FAIR_CPU_CHECKPOINT_ENTRIES,
        )
        .unwrap()
    }

    #[test]
    #[ignore = "committed-lock scan read-through is disabled by the temporary #6439 workaround"]
    fn test_cloud_store_scanner_committed_locks_overlay_consecutive_write_keys() {
        let (engine, applier_tx) = new_test_engine_opt(true, DEF_BLOCK_SIZE, TABLE_KEY_PREFIX);
        let kb = engine.key_builder();
        let keys = (399..405)
            .map(|index| kb.i_to_outer_key(index))
            .collect::<Vec<_>>();
        let leading_lock_key = kb.i_to_outer_key(398);
        write_value(&applier_tx, &keys[0], b"before", 4, 5);
        write_value(&applier_tx, &keys[1], b"old-delete", 4, 5);
        write_delete(&applier_tx, &keys[2], 4, 5);
        write_value(&applier_tx, &keys[3], b"old-put", 4, 5);
        write_value(&applier_tx, &keys[4], b"after", 4, 5);
        let mut wb = WriteBatch::default();
        wb.reset(1);
        for (key, lock_type) in [
            (&leading_lock_key, LockType::Put),
            (&keys[1], LockType::Delete),
            (&keys[2], LockType::Put),
            (&keys[3], LockType::Put),
            (&keys[5], LockType::Put),
        ] {
            wb.put(
                LOCK_CF,
                key,
                &lock_bytes_with_type(key, 10, lock_type),
                0,
                &[],
                0,
            );
        }
        write_data(wb, &applier_tx);

        for desc in [false, true] {
            for output_delete in [false, true] {
                let snap = engine.get_shard(1).unwrap().new_snap_access();
                let mut scanner = CloudStoreScanner::new(
                    snap,
                    desc,
                    false,
                    TsSet::Empty,
                    TsSet::from_u64s(vec![10]),
                    20,
                    Some(Key::from_raw(&leading_lock_key)),
                    Some(Key::from_raw(&kb.i_to_outer_key(405))),
                    output_delete,
                    true,
                    false,
                    0,
                )
                .unwrap();
                let mut actual = Vec::new();
                while let Some((key, value)) = scanner.next().unwrap() {
                    actual.push((key.into_raw().unwrap(), value));
                }
                // The lock-only key precedes the first write in forward scans.
                let mut expected = vec![
                    (leading_lock_key.clone(), b"value".to_vec()),
                    (keys[0].clone(), b"before".to_vec()),
                ];
                if output_delete {
                    expected.push((keys[1].clone(), Vec::new()));
                }
                expected.extend([
                    (keys[2].clone(), b"value".to_vec()),
                    (keys[3].clone(), b"value".to_vec()),
                    (keys[4].clone(), b"after".to_vec()),
                    (keys[5].clone(), b"value".to_vec()),
                ]);
                if desc {
                    expected.reverse();
                }
                assert_eq!(
                    actual, expected,
                    "desc={desc}, output_delete={output_delete}"
                );
                assert_eq!(scanner.met_newer_ts_data(), NewerTsCheckState::Met);
                let stats = TxnScanner::take_statistics(&mut scanner);
                assert_eq!(stats.lock.processed_keys, 5);
                assert_eq!(stats.write.processed_keys, 2);
                assert_eq!(stats.write.flow_stats.read_keys, 5);
                assert_eq!(stats.write.next_tombstone, 1);
            }
        }
    }

    #[test]
    #[ignore = "committed-lock scan read-through is disabled by the temporary #6439 workaround"]
    fn test_cloud_store_scanner_defers_uncached_suffix_until_consumed() {
        let (engine, applier_tx) = new_test_engine_opt(true, DEF_BLOCK_SIZE, TABLE_KEY_PREFIX);
        let kb = engine.key_builder();
        let keys = (420..425)
            .map(|index| kb.i_to_outer_key(index))
            .collect::<Vec<_>>();
        for (index, key) in keys.iter().enumerate() {
            let value = if index % 2 == 0 {
                b"old".as_slice()
            } else {
                b"write"
            };
            write_value(&applier_tx, key, value, 4, 5);
        }
        let mut wb = WriteBatch::default();
        wb.reset(1);
        for (index, lock_type) in [
            (0, LockType::Put),
            (2, LockType::Delete),
            (4, LockType::Put),
        ] {
            wb.put(
                LOCK_CF,
                &keys[index],
                &lock_bytes_with_type(&keys[index], 10, lock_type),
                0,
                &[],
                0,
            );
        }
        write_data(wb, &applier_tx);

        for desc in [false, true] {
            for output_delete in [false, true] {
                let snap = engine.get_shard(1).unwrap().new_snap_access();
                let mut scanner = CloudStoreScanner::new(
                    snap,
                    desc,
                    false,
                    TsSet::Empty,
                    TsSet::from_u64s(vec![10]),
                    20,
                    Some(Key::from_raw(&keys[0])),
                    Some(Key::from_raw(&kb.i_to_outer_key(425))),
                    output_delete,
                    true,
                    false,
                    0,
                )
                .unwrap();
                scanner.lock_scanner.max_read_through_lock_cache_bytes = 0;
                let order = if desc {
                    [4, 3, 2, 1, 0]
                } else {
                    [0, 1, 2, 3, 4]
                };

                // LIMIT may stop at the last cached lock or the write before
                // the uncached Delete. Neither needs to position the suffix.
                for (index, expected_value) in [(order[0], b"value"), (order[1], b"write")] {
                    let (key, value) = scanner.next().unwrap().unwrap();
                    assert_eq!(key.into_raw().unwrap(), keys[index]);
                    assert_eq!(value, expected_value);
                    assert_eq!(scanner.stats.lock.processed_keys, 3);
                    assert_eq!(scanner.stats.lock.readthrough, 3);
                    assert_eq!(scanner.stats.lock.readthrough_used, 1);
                    assert_eq!(scanner.stats.lock.readthrough_reread, 0);
                    assert!(scanner.lock_scanner.valid());
                    assert_eq!(scanner.lock_scanner.key(), keys[2]);
                    assert!(scanner.lock_scanner.pending_uncached_range.is_some());
                    assert!(!scanner.lock_scanner.remain_read_through_locks.valid());
                }

                // Consuming the suffix must still hide the Delete's old write
                // and merge the remaining write and lock in scan order.
                let mut actual = Vec::new();
                while let Some((key, value)) = scanner.next().unwrap() {
                    actual.push((key.into_raw().unwrap(), value));
                }
                let mut expected = Vec::new();
                if output_delete {
                    expected.push((keys[2].clone(), Vec::new()));
                }
                expected.push((keys[order[3]].clone(), b"write".to_vec()));
                expected.push((keys[order[4]].clone(), b"value".to_vec()));
                assert_eq!(
                    actual, expected,
                    "desc={desc}, output_delete={output_delete}"
                );
                assert!(scanner.lock_scanner.pending_uncached_range.is_none());
                assert!(!scanner.lock_scanner.valid());
                assert_eq!(scanner.stats.lock.processed_keys, 5);
                assert_eq!(scanner.stats.lock.readthrough, 3);
                assert_eq!(scanner.stats.lock.readthrough_used, 3);
                assert_eq!(scanner.stats.lock.readthrough_reread, 2);
            }
        }
    }

    #[test]
    #[ignore = "committed-lock scan read-through is disabled by the temporary #6439 workaround"]
    fn test_cloud_store_scanner_cache_overflow_still_reports_later_conflict() {
        let (engine, applier_tx) = new_test_engine_opt(true, DEF_BLOCK_SIZE, TABLE_KEY_PREFIX);
        let kb = engine.key_builder();
        let keys = (430..435)
            .map(|index| kb.i_to_outer_key(index))
            .collect::<Vec<_>>();
        write_value(&applier_tx, &keys[1], b"old", 4, 5);
        write_value(&applier_tx, &keys[3], b"old", 4, 5);
        let mut wb = WriteBatch::default();
        wb.reset(1);
        for (index, key) in keys.iter().enumerate() {
            let start_ts = if index == 0 || index == 4 { 11 } else { 10 };
            wb.put(LOCK_CF, key, &lock_bytes(key, start_ts), 0, &[], 0);
        }
        write_data(wb, &applier_tx);

        for desc in [false, true] {
            // Each range has three readable locks before its last, conflicting
            // lock. The cache overflows before validation reaches the conflict.
            let (lower, upper, conflict_index) = if desc { (430, 434, 0) } else { (431, 435, 4) };
            let snap = engine.get_shard(1).unwrap().new_snap_access();
            let mut scanner = CloudStoreScanner::new(
                snap,
                desc,
                false,
                TsSet::Empty,
                TsSet::from_u64s(vec![10]),
                20,
                Some(Key::from_raw(&kb.i_to_outer_key(lower))),
                Some(Key::from_raw(&kb.i_to_outer_key(upper))),
                false,
                true,
                false,
                0,
            )
            .unwrap();
            scanner.lock_scanner.max_read_through_lock_cache_bytes = 0;

            // Even a caller requesting only the first row must see the error.
            let err = scanner.next().unwrap_err();
            assert_scan_key_is_locked(err, &keys[conflict_index], 11);
            assert!(!scanner.lock_scanner.valid());
            assert!(scanner.lock_scanner.cached_read_through_locks.is_empty());
            assert!(scanner.lock_scanner.pending_uncached_range.is_none());
            assert_eq!(scanner.lock_scanner.key(), b"");
            assert_eq!(scanner.stats.lock.processed_keys, 4);
            assert_eq!(scanner.stats.lock.readthrough, 3);
            assert_eq!(scanner.stats.lock.readthrough_used, 0);
            assert_eq!(scanner.stats.lock.readthrough_reread, 0);
            assert_eq!(scanner.stats.write.flow_stats.read_keys, 0);
        }
    }

    #[test]
    fn test_cloud_store_get_lock_hint_statistics() {
        let (engine, applier_tx) = new_test_engine_opt(true, DEF_BLOCK_SIZE, TABLE_KEY_PREFIX);
        let key = engine.key_builder().i_to_outer_key(410);
        write_value(&applier_tx, &key, b"old", 4, 5);
        for lock_type in [LockType::Put, LockType::Delete] {
            let mut wb = WriteBatch::default();
            wb.reset(1);
            wb.put(
                LOCK_CF,
                &key,
                &lock_bytes_with_type(&key, 10, lock_type),
                0,
                &[],
                0,
            );
            write_data(wb, &applier_tx);
            let snap = engine.get_shard(1).unwrap().new_snap_access();
            for use_async in [false, true] {
                for (read_ts, bypass, access) in [
                    (20, false, true),
                    (20, true, true),
                    (5, true, true),
                    (20, false, false),
                ] {
                    let bypass_locks = if bypass {
                        TsSet::from_u64s(vec![10])
                    } else {
                        TsSet::Empty
                    };
                    let access_locks = if access {
                        TsSet::from_u64s(vec![10])
                    } else {
                        TsSet::Empty
                    };
                    let mut stats = Statistics::default();
                    let mut newer = NewerTsCheckState::Unknown;
                    let user_key = Key::from_raw(&key);
                    let result = if use_async {
                        block_on(CloudStore::<RegionSnapshot>::get_inner_async(
                            &user_key,
                            &snap,
                            read_ts,
                            &bypass_locks,
                            &access_locks,
                            false,
                            &mut stats,
                            None,
                            &mut newer,
                        ))
                    } else {
                        CloudStore::<RegionSnapshot>::get_inner(
                            &user_key,
                            &snap,
                            read_ts,
                            &bypass_locks,
                            &access_locks,
                            false,
                            &mut stats,
                            None,
                            &mut newer,
                        )
                    };
                    assert_eq!(
                        stats.lock.bypass_resolved,
                        usize::from(bypass && read_ts == 20)
                    );
                    assert_eq!(stats.lock.readthrough, usize::from(access && !bypass));
                    assert_eq!(stats.lock.readthrough_used, usize::from(access && !bypass));
                    assert_eq!(stats.lock.readthrough_reread, 0);
                    if !bypass && !access {
                        let Err(err) = result else {
                            panic!("expected a lock conflict without hints");
                        };
                        assert!(matches!(err.0.as_ref(), mvcc::ErrorInner::KeyIsLocked(_)));
                    } else {
                        let expected = if bypass {
                            Some(b"old".to_vec())
                        } else if lock_type == LockType::Put {
                            Some(b"value".to_vec())
                        } else {
                            None
                        };
                        assert_eq!(result.unwrap().into_value(), expected);
                    }
                }
            }
        }
    }

    #[test]
    #[ignore = "committed-lock scan read-through is disabled by the temporary #6439 workaround"]
    fn test_cloud_store_scanner_commit_ts_and_bypass_lock_matrix() {
        let (engine, applier_tx) = new_test_engine_opt(true, DEF_BLOCK_SIZE, TABLE_KEY_PREFIX);
        let kb = engine.key_builder();
        let keys = (410..414)
            .map(|index| kb.i_to_outer_key(index))
            .collect::<Vec<_>>();
        write_value(&applier_tx, &keys[0], b"plain", 4, 5);
        write_value(&applier_tx, &keys[1], b"old-put", 4, 5);
        write_value(&applier_tx, &keys[2], b"old-delete", 4, 5);
        write_delete(&applier_tx, &keys[3], 6, 8);
        let mut wb = WriteBatch::default();
        wb.reset(1);
        for (key, lock_type) in [(&keys[1], LockType::Put), (&keys[2], LockType::Delete)] {
            wb.put(
                LOCK_CF,
                key,
                &lock_bytes_with_type(key, 10, lock_type),
                0,
                &[],
                0,
            );
        }
        write_data(wb, &applier_tx);

        let new_scanner = |lower: usize,
                           upper: usize,
                           desc: bool,
                           load_commit_ts: bool,
                           bypass_locks: TsSet,
                           access_locks: TsSet| {
            let snap = engine.get_shard(1).unwrap().new_snap_access();
            CloudStoreScanner::new(
                snap,
                desc,
                false,
                bypass_locks,
                access_locks,
                20,
                Some(Key::from_raw(&kb.i_to_outer_key(lower))),
                Some(Key::from_raw(&kb.i_to_outer_key(upper))),
                true,
                true,
                load_commit_ts,
                0,
            )
            .unwrap()
        };

        // A committed-lock hint does not prevent unrelated WRITE_CF records
        // from supplying their commit timestamps, including a Delete.
        for (index, expected_value, expected_commit_ts) in
            [(410, b"plain".as_slice(), 5), (413, b"".as_slice(), 8)]
        {
            let mut scanner = new_scanner(
                index,
                index + 1,
                false,
                true,
                TsSet::Empty,
                TsSet::from_u64s(vec![10]),
            );
            let (key, entry) = TxnScanner::next_entry(&mut scanner).unwrap().unwrap();
            assert_eq!(key.into_raw().unwrap(), keys[index - 410]);
            assert_eq!(entry.value, expected_value);
            assert_eq!(entry.commit_ts, Some(TimeStamp::new(expected_commit_ts)));
            assert!(TxnScanner::next_entry(&mut scanner).unwrap().is_none());
        }

        // Without a commit timestamp, the same hints may supply both values
        // directly from the locks, including a Delete with an empty value.
        let mut scanner = new_scanner(
            411,
            413,
            false,
            false,
            TsSet::Empty,
            TsSet::from_u64s(vec![10]),
        );
        for (expected_key, expected_value) in [(&keys[1], b"value".as_slice()), (&keys[2], b"")] {
            let (key, entry) = TxnScanner::next_entry(&mut scanner).unwrap().unwrap();
            assert_eq!(&key.into_raw().unwrap(), expected_key);
            assert_eq!(entry.value, expected_value);
            assert_eq!(entry.commit_ts, None);
        }
        assert!(TxnScanner::next_entry(&mut scanner).unwrap().is_none());

        // The hint has no commit timestamp. Both Put and Delete must conflict
        // before the scanner returns an entry when it is required.
        for index in [411, 412] {
            let mut scanner = new_scanner(
                index,
                index + 1,
                false,
                true,
                TsSet::Empty,
                TsSet::from_u64s(vec![10]),
            );
            let err = TxnScanner::next_entry(&mut scanner).unwrap_err();
            assert_scan_key_is_locked(err, &keys[index - 410], 10);
            let stats = TxnScanner::take_statistics(&mut scanner);
            assert_eq!(stats.lock.readthrough, 0);
            assert_eq!(stats.lock.bypass_resolved, 0);
        }

        // A later conflicting lock makes the first next call fail even though
        // an earlier WRITE_CF key could otherwise be returned.
        for load_commit_ts in [false, true] {
            let mut scanner =
                new_scanner(410, 412, false, load_commit_ts, TsSet::Empty, TsSet::Empty);
            let err = TxnScanner::next_entry(&mut scanner).unwrap_err();
            assert_scan_key_is_locked(err, &keys[1], 10);
        }

        // Bypassing the locks uses the older WRITE_CF values, never their
        // read-through values, with or without requested commit timestamps.
        for desc in [false, true] {
            for load_commit_ts in [false, true] {
                let mut scanner = new_scanner(
                    411,
                    413,
                    desc,
                    load_commit_ts,
                    TsSet::from_u64s(vec![10]),
                    TsSet::Empty,
                );
                let indices = if desc { [2, 1] } else { [1, 2] };
                for index in indices {
                    let (key, entry) = TxnScanner::next_entry(&mut scanner).unwrap().unwrap();
                    assert_eq!(key.into_raw().unwrap(), keys[index]);
                    assert_eq!(
                        entry.value,
                        if index == 1 {
                            b"old-put".as_slice()
                        } else {
                            b"old-delete".as_slice()
                        }
                    );
                    assert_eq!(entry.commit_ts, load_commit_ts.then_some(TimeStamp::new(5)));
                }
                assert!(TxnScanner::next_entry(&mut scanner).unwrap().is_none());
                let stats = TxnScanner::take_statistics(&mut scanner);
                assert_eq!(stats.lock.bypass_resolved, 2);
                assert_eq!(stats.lock.readthrough, 0);
            }
        }
    }

    // TODO: remove this test after #6439 fixed
    #[test]
    fn test_cloud_store_scanner_temporarily_rejects_committed_lock_readthrough() {
        // Temporary regression guard for #6439. Remove this test when the
        // scanner can safely restore committed-lock read-through.
        let (engine, applier_tx) = new_test_engine_opt(true, DEF_BLOCK_SIZE, TABLE_KEY_PREFIX);
        let key = engine.key_builder().i_to_outer_key(420);
        let mut wb = WriteBatch::default();
        wb.reset(1);
        wb.put(LOCK_CF, &key, &lock_bytes(&key, 10), 0, &[], 0);
        write_data(wb, &applier_tx);

        let snap = engine.get_shard(1).unwrap().new_snap_access();
        let mut upper = key.clone();
        upper.push(0);
        let mut scanner = CloudStoreScanner::new(
            snap,
            false,
            false,
            TsSet::Empty,
            TsSet::from_u64s(vec![10]),
            20,
            Some(Key::from_raw(&key)),
            Some(Key::from_raw(&upper)),
            false,
            false,
            false,
            0,
        )
        .unwrap();

        let error = scanner.next().unwrap_err();
        assert_scan_key_is_locked(error, &key, 10);
    }

    #[test]
    #[ignore = "committed-lock scan read-through is disabled by the temporary #6439 workaround"]
    fn test_cloud_store_scanner_reset_range_discards_read_through_cache() {
        let (engine, applier_tx) = new_test_engine_opt(true, DEF_BLOCK_SIZE, TABLE_KEY_PREFIX);
        let kb = engine.key_builder();
        let keys = (500..504)
            .map(|index| kb.i_to_outer_key(index))
            .collect::<Vec<_>>();
        write_value(&applier_tx, &keys[0], b"first", 4, 5);
        write_value(&applier_tx, &keys[2], b"third", 4, 5);
        let mut wb = WriteBatch::default();
        wb.reset(1);
        for key in [&keys[1], &keys[3]] {
            wb.put(LOCK_CF, key, &lock_bytes(key, 10), 0, &[], 0);
        }
        write_data(wb, &applier_tx);

        for desc in [false, true] {
            let snap = engine.get_shard(1).unwrap().new_snap_access();
            let mut scanner = CloudStoreScanner::new(
                snap,
                desc,
                false,
                TsSet::Empty,
                TsSet::from_u64s(vec![10]),
                20,
                Some(Key::from_raw(&keys[0])),
                Some(Key::from_raw(&kb.i_to_outer_key(504))),
                false,
                true,
                false,
                0,
            )
            .unwrap();
            scanner.lock_scanner.max_read_through_lock_cache_bytes = 0;
            let (key, value) = scanner.next().unwrap().unwrap();
            assert_eq!(key.into_raw().unwrap(), keys[if desc { 3 } else { 0 }]);
            assert_eq!(value, if desc { b"value".as_slice() } else { b"first" });
            assert!(scanner.lock_scanner.pending_uncached_range.is_some());

            // Reset with a pending suffix and a cached lock or deferred write.
            // The old range's entries must not leak into the new range.
            assert!(
                TxnScanner::reset_range(
                    &mut scanner,
                    desc,
                    false,
                    Some(Key::from_raw(&keys[1])),
                    Some(Key::from_raw(&keys[3])),
                )
                .unwrap()
            );
            assert!(scanner.lock_scanner.pending_uncached_range.is_none());
            let mut actual = Vec::new();
            while let Some((key, value)) = scanner.next().unwrap() {
                actual.push((key.into_raw().unwrap(), value));
            }
            let mut expected = vec![
                (keys[1].clone(), b"value".to_vec()),
                (keys[2].clone(), b"third".to_vec()),
            ];
            if desc {
                expected.reverse();
            }
            assert_eq!(actual, expected, "desc={desc}");

            // The reused scanner must apply the new commit-ts requirement.
            assert!(
                TxnScanner::reset_range(
                    &mut scanner,
                    desc,
                    true,
                    Some(Key::from_raw(&keys[1])),
                    Some(Key::from_raw(&keys[2])),
                )
                .unwrap()
            );
            let err = TxnScanner::next_entry(&mut scanner).unwrap_err();
            assert_scan_key_is_locked(err, &keys[1], 10);
            assert!(
                TxnScanner::reset_range(
                    &mut scanner,
                    desc,
                    false,
                    Some(Key::from_raw(&keys[1])),
                    Some(Key::from_raw(&keys[2])),
                )
                .unwrap()
            );
            let (key, entry) = TxnScanner::next_entry(&mut scanner).unwrap().unwrap();
            assert_eq!(key.into_raw().unwrap(), keys[1]);
            assert_eq!(entry.value, b"value");
            assert_eq!(entry.commit_ts, None);
            assert!(TxnScanner::next_entry(&mut scanner).unwrap().is_none());
        }
    }

    /// Creates a scanner at read ts 20 for `[lower, upper)` in `kb` index form.
    fn new_reused_range_scanner(
        engine: &TestEngine,
        desc: bool,
        use_async: bool,
        lower: usize,
        upper: usize,
    ) -> CloudStoreScanner {
        let kb = engine.key_builder();
        let snap = engine.get_shard(1).unwrap().new_snap_access();
        let lower_bound = Some(Key::from_raw(&kb.i_to_outer_key(lower)));
        let upper_bound = Some(Key::from_raw(&kb.i_to_outer_key(upper)));
        let scanner = if use_async {
            block_on(CloudStoreScanner::new_async(
                snap,
                desc,
                false,
                TsSet::Empty,
                TsSet::Empty,
                20,
                lower_bound,
                upper_bound,
                false,
                false,
                false,
                0,
            ))
        } else {
            CloudStoreScanner::new(
                snap,
                desc,
                false,
                TsSet::Empty,
                TsSet::Empty,
                20,
                lower_bound,
                upper_bound,
                false,
                false,
                false,
                0,
            )
        };
        scanner.unwrap()
    }

    fn next_reused_range_row(
        scanner: &mut CloudStoreScanner,
        use_async: bool,
    ) -> Option<(Vec<u8>, Vec<u8>)> {
        let row = if use_async {
            block_on(scanner.next_async())
        } else {
            scanner.next()
        };
        row.unwrap()
            .map(|(key, value)| (key.into_raw().unwrap(), value))
    }

    fn reset_reused_range(
        engine: &TestEngine,
        scanner: &mut CloudStoreScanner,
        desc: bool,
        lower: usize,
        upper: usize,
    ) {
        let kb = engine.key_builder();
        assert!(
            TxnScanner::reset_range(
                scanner,
                desc,
                false,
                Some(Key::from_raw(&kb.i_to_outer_key(lower))),
                Some(Key::from_raw(&kb.i_to_outer_key(upper))),
            )
            .unwrap()
        );
    }

    /// Writes a lock at `start_ts` 10 on the key of index `target`, and a lock
    /// newer than the read ts on the key just before it in scan order. Ending
    /// the previous range parks the lock cursor on that newer lock, which is
    /// ignored, so the next range's lock validation can move past the target
    /// once it is resolved.
    fn write_target_and_future_locks(
        engine: &TestEngine,
        applier_tx: &mpsc::Sender<ApplyTask>,
        desc: bool,
        target: usize,
        lock_type: LockType,
    ) {
        let kb = engine.key_builder();
        let future = kb.i_to_outer_key(if desc { target + 1 } else { target - 1 });
        let target = kb.i_to_outer_key(target);
        let mut wb = WriteBatch::default();
        wb.reset(1);
        wb.put(
            LOCK_CF,
            &target,
            &lock_bytes_with_type(&target, 10, lock_type),
            0,
            &[],
            0,
        );
        wb.put(LOCK_CF, &future, &lock_bytes(&future, 30), 0, &[], 0);
        write_data(wb, applier_tx);
    }

    /// Resolves the lock written at `start_ts` 10 by committing it at 15, the
    /// same way the apply path writes WRITE_CF before removing the lock. A
    /// Delete lock commits an empty value instead of `value`.
    fn resolve_lock(
        applier_tx: &mpsc::Sender<ApplyTask>,
        key: &[u8],
        lock_type: LockType,
        value: &[u8],
    ) {
        let mut wb = WriteBatch::default();
        wb.reset(1);
        let value: &[u8] = if lock_type == LockType::Delete {
            b""
        } else {
            value
        };
        wb.put(
            WRITE_CF,
            key,
            value,
            0,
            &UserMeta::new(10, 15).to_array(),
            15,
        );
        wb.delete(LOCK_CF, key, 0);
        write_data(wb, applier_tx);
    }

    #[test]
    fn test_cloud_store_scanner_reused_range_observes_resolved_lock() {
        for desc in [false, true] {
            for use_async in [false, true] {
                for lock_type in [LockType::Put, LockType::Delete] {
                    let (engine, applier_tx) =
                        new_test_engine_opt(true, DEF_BLOCK_SIZE, TABLE_KEY_PREFIX);
                    let kb = engine.key_builder();
                    let target = kb.i_to_outer_key(20);
                    let case = format!("desc={desc}, async={use_async}, {lock_type:?}");

                    // Keep the old target version in an immutable memtable, and put a
                    // row beyond it in the writable memtable, so the writable cursor
                    // passes the target when the first range ends.
                    write_value(&applier_tx, &target, b"old", 4, 5);
                    switch_mem_table(&applier_tx);
                    write_value(
                        &applier_tx,
                        &kb.i_to_outer_key(if desc { 10 } else { 30 }),
                        b"beyond",
                        4,
                        5,
                    );
                    write_target_and_future_locks(&engine, &applier_tx, desc, 20, lock_type);

                    // Finish an empty first range. The write cursor now stops at the
                    // old target, which is inside the next range.
                    let (lower, upper) = if desc { (29, 30) } else { (10, 11) };
                    let mut scanner =
                        new_reused_range_scanner(&engine, desc, use_async, lower, upper);
                    assert_eq!(next_reused_range_row(&mut scanner, use_async), None);
                    assert_eq!(TxnScanner::take_statistics(&mut scanner).write.seek, 1);

                    // Resolve the lock before the next range validates locks. Its
                    // committed version is inserted behind the writable cursor.
                    let (lower, upper) = if desc { (20, 22) } else { (19, 21) };
                    reset_reused_range(&engine, &mut scanner, desc, lower, upper);
                    resolve_lock(&applier_tx, &target, lock_type, b"new");

                    let expected =
                        (lock_type == LockType::Put).then(|| (target.clone(), b"new".to_vec()));
                    assert_eq!(
                        next_reused_range_row(&mut scanner, use_async),
                        expected,
                        "{case}"
                    );
                    assert_eq!(next_reused_range_row(&mut scanner, use_async), None);
                    assert_eq!(
                        TxnScanner::take_statistics(&mut scanner).write.seek,
                        1,
                        "{case}"
                    );
                }
            }
        }
    }

    #[test]
    fn test_cloud_store_scanner_reused_range_after_eof_observes_resolved_lock() {
        for desc in [false, true] {
            for use_async in [false, true] {
                let (engine, applier_tx) =
                    new_test_engine_opt(true, DEF_BLOCK_SIZE, TABLE_KEY_PREFIX);
                let kb = engine.key_builder();
                let target = kb.i_to_outer_key(20);
                let case = format!("desc={desc}, async={use_async}");
                write_target_and_future_locks(&engine, &applier_tx, desc, 20, LockType::Put);

                // There is no write data, so the first range leaves every write
                // source at EOF.
                let (lower, upper) = if desc { (29, 30) } else { (10, 11) };
                let mut scanner = new_reused_range_scanner(&engine, desc, use_async, lower, upper);
                assert_eq!(next_reused_range_row(&mut scanner, use_async), None);
                assert!(!scanner.iter.valid());
                assert_eq!(TxnScanner::take_statistics(&mut scanner).write.seek, 1);

                // EOF is not final for the writable memtable shared with the snapshot.
                reset_reused_range(&engine, &mut scanner, desc, 20, 21);
                resolve_lock(&applier_tx, &target, LockType::Put, b"new");
                assert_eq!(
                    next_reused_range_row(&mut scanner, use_async),
                    Some((target.clone(), b"new".to_vec())),
                    "{case}"
                );
                assert_eq!(next_reused_range_row(&mut scanner, use_async), None);
                assert_eq!(
                    TxnScanner::take_statistics(&mut scanner).write.seek,
                    1,
                    "{case}"
                );
            }
        }
    }

    #[test]
    fn test_cloud_store_scanner_reused_range_skips_seek_without_writable_data() {
        for desc in [false, true] {
            for use_async in [false, true] {
                let (engine, applier_tx) =
                    new_test_engine_opt(true, DEF_BLOCK_SIZE, TABLE_KEY_PREFIX);
                let kb = engine.key_builder();
                let target = kb.i_to_outer_key(20);
                let case = format!("desc={desc}, async={use_async}");
                write_value(&applier_tx, &target, b"old", 4, 5);
                switch_mem_table(&applier_tx);

                let (lower, upper) = if desc { (29, 30) } else { (10, 11) };
                let mut scanner = new_reused_range_scanner(&engine, desc, use_async, lower, upper);
                assert_eq!(next_reused_range_row(&mut scanner, use_async), None);
                assert_eq!(TxnScanner::take_statistics(&mut scanner).write.seek, 1);

                // Only immutable sources have data in the next range, so the cursor
                // already at the target is reused.
                let (lower, upper) = if desc { (20, 22) } else { (19, 21) };
                reset_reused_range(&engine, &mut scanner, desc, lower, upper);
                assert_eq!(
                    next_reused_range_row(&mut scanner, use_async),
                    Some((target.clone(), b"old".to_vec())),
                    "{case}"
                );
                assert_eq!(next_reused_range_row(&mut scanner, use_async), None);
                assert_eq!(
                    TxnScanner::take_statistics(&mut scanner).write.seek,
                    0,
                    "{case}"
                );
            }
        }
    }

    #[test]
    #[ignore = "committed-lock scan read-through is disabled by the temporary #6439 workaround"]
    fn test_cloud_store_scanner_statistics_can_be_taken_mid_scan() {
        let (engine, applier_tx) = new_test_engine_opt(true, DEF_BLOCK_SIZE, TABLE_KEY_PREFIX);
        let kb = engine.key_builder();
        let keys = (520..524)
            .map(|index| kb.i_to_outer_key(index))
            .collect::<Vec<_>>();
        write_value(&applier_tx, &keys[0], b"first", 4, 5);
        write_value(&applier_tx, &keys[2], b"third", 4, 5);
        let mut wb = WriteBatch::default();
        wb.reset(1);
        for key in [&keys[1], &keys[3]] {
            wb.put(LOCK_CF, key, &lock_bytes(key, 10), 0, &[], 0);
        }
        write_data(wb, &applier_tx);

        let snap = engine.get_shard(1).unwrap().new_snap_access();
        let new_scanner = || {
            CloudStoreScanner::new(
                snap.clone(),
                false,
                false,
                TsSet::Empty,
                TsSet::from_u64s(vec![10]),
                20,
                Some(Key::from_raw(&keys[0])),
                Some(Key::from_raw(&kb.i_to_outer_key(524))),
                false,
                true,
                false,
                0,
            )
            .unwrap()
        };

        let mut baseline = new_scanner();
        let mut expected = Vec::new();
        while let Some((key, value)) = baseline.next().unwrap() {
            expected.push((key.into_raw().unwrap(), value));
        }
        let baseline_stats = TxnScanner::take_statistics(&mut baseline);
        assert_eq!(baseline_stats.lock.readthrough, 2);
        assert_eq!(baseline_stats.lock.readthrough_used, 2);
        assert_eq!(baseline_stats.lock.readthrough_reread, 0);

        let mut scanner = new_scanner();
        let (key, value) = scanner.next().unwrap().unwrap();
        let mut actual = vec![(key.into_raw().unwrap(), value)];
        assert_eq!(actual[0], expected[0]);
        let observed = TxnScanner::statistics(&scanner);
        let mut first_stats = TxnScanner::take_statistics(&mut scanner);
        assert_eq!(observed.total_size, first_stats.total_size);
        assert_eq!(observed.processed_size, first_stats.processed_size);
        assert_eq!(
            observed.lock.processed_keys,
            first_stats.lock.processed_keys
        );
        assert_eq!(
            observed.write.processed_keys,
            first_stats.write.processed_keys
        );
        assert_eq!(first_stats.lock.processed_keys, 2);
        assert_eq!(observed.lock.readthrough, 2);
        assert_eq!(first_stats.lock.readthrough, 2);
        // Stopping after this first write row (LIMIT 1) must not count the
        // read-through locks that were only encountered by the pre-scan.
        assert_eq!(first_stats.lock.readthrough_used, 0);
        assert_eq!(first_stats.lock.readthrough_reread, 0);
        assert_eq!(first_stats.write.processed_keys, 1);
        let cleared = TxnScanner::statistics(&scanner);
        assert_eq!(cleared.total_size, 0);
        assert_eq!(cleared.processed_size, 0);
        assert_eq!(cleared.lock.processed_keys, 0);
        assert_eq!(cleared.lock.readthrough, 0);
        assert_eq!(cleared.lock.readthrough_used, 0);
        assert_eq!(cleared.lock.readthrough_reread, 0);
        assert_eq!(cleared.write.processed_keys, 0);

        while let Some((key, value)) = scanner.next().unwrap() {
            actual.push((key.into_raw().unwrap(), value));
        }
        assert_eq!(actual, expected);
        let second_stats = TxnScanner::take_statistics(&mut scanner);
        assert_eq!(second_stats.lock.processed_keys, 0);
        assert_eq!(second_stats.lock.readthrough_used, 2);
        assert_eq!(second_stats.lock.readthrough_reread, 0);
        assert_eq!(second_stats.write.processed_keys, 1);
        first_stats.add(&second_stats);
        assert_eq!(first_stats.details(), baseline_stats.details());
        assert_eq!(
            first_stats.lock.flow_stats.read_keys,
            baseline_stats.lock.flow_stats.read_keys
        );
        assert_eq!(
            first_stats.lock.flow_stats.read_bytes,
            baseline_stats.lock.flow_stats.read_bytes
        );
        assert_eq!(
            first_stats.write.flow_stats.read_keys,
            baseline_stats.write.flow_stats.read_keys
        );
        assert_eq!(
            first_stats.write.flow_stats.read_bytes,
            baseline_stats.write.flow_stats.read_bytes
        );
        assert_eq!(first_stats.processed_size, baseline_stats.processed_size);
        assert_eq!(first_stats.total_size, baseline_stats.total_size);
    }

    #[test]
    fn test_cloud_store_scanner_reschedules_after_statistics_taken() {
        const WRITE_COUNT: usize = 12;
        const TOMBSTONE_COUNT: usize = WRITE_COUNT / 2;
        const CHECKPOINT_ENTRIES: usize = 2;

        let (engine, applier_tx) = new_test_engine_opt(true, DEF_BLOCK_SIZE, TABLE_KEY_PREFIX);
        let kb = engine.key_builder();
        let keys = (600..600 + WRITE_COUNT)
            .map(|index| kb.i_to_outer_key(index))
            .collect::<Vec<_>>();
        let mut wb = WriteBatch::default();
        wb.reset(1);
        for key in &keys {
            wb.put(
                WRITE_CF,
                key,
                b"value",
                0,
                &UserMeta::new(4, 5).to_array(),
                5,
            );
            wb.put(LOCK_CF, key, &lock_bytes(key, 10), 0, &[], 0);
        }
        // A separate range contains only tombstones, so a single next call
        // must checkpoint while skipping entries without returning any row.
        let tombstone_lower = kb.i_to_outer_key(600 + WRITE_COUNT);
        let tombstone_upper = kb.i_to_outer_key(600 + WRITE_COUNT + TOMBSTONE_COUNT);
        for index in 600 + WRITE_COUNT..600 + WRITE_COUNT + TOMBSTONE_COUNT {
            wb.put(
                WRITE_CF,
                &kb.i_to_outer_key(index),
                &[],
                0,
                &UserMeta::new(4, 5).to_array(),
                5,
            );
        }
        write_data(wb, &applier_tx);

        let snap = engine.get_shard(1).unwrap().new_snap_access();
        for desc in [false, true] {
            let mut expected = keys.clone();
            if desc {
                expected.reverse();
            }
            for reset_range in [false, true] {
                let mut scanner = block_on(CloudStoreScanner::new_async(
                    snap.clone(),
                    desc,
                    false,
                    TsSet::from_u64s(vec![10]),
                    TsSet::Empty,
                    20,
                    Some(Key::from_raw(&keys[0])),
                    Some(Key::from_raw(&tombstone_lower)),
                    false,
                    false,
                    false,
                    CHECKPOINT_ENTRIES,
                ))
                .unwrap();
                let checkpoint_counter = Arc::new(AtomicUsize::new(0));
                scanner.rescheduler.checkpoint_counter = Some(checkpoint_counter.clone());

                // The lock pre-scan and visible writes both contribute to the
                // outer checkpoint count, even though all locks are bypassed.
                let mut actual = Vec::new();
                for _ in 0..WRITE_COUNT / 2 {
                    let (key, _) = block_on(scanner.next_async()).unwrap().unwrap();
                    actual.push(key.into_raw().unwrap());
                }
                assert_eq!(actual, expected[..WRITE_COUNT / 2]);
                let first_checkpoints = checkpoint_counter.load(Ordering::SeqCst);
                assert!(first_checkpoints > 0);
                let lock_scanned = scanner.lock_scanner.scanned_entries();
                let write_scanned = scanner.iter.iter_stats().keys;
                assert_eq!(lock_scanned, WRITE_COUNT);
                // A reverse seek may also visit the exclusive upper-bound key.
                assert!(write_scanned >= WRITE_COUNT / 2);
                let next_check = scanner.rescheduler.next_check_reschedule;
                let first_stats = TxnScanner::take_statistics(&mut scanner);
                assert_eq!(first_stats.lock.next, lock_scanned);
                assert_eq!(first_stats.write.next, write_scanned);
                assert_eq!(first_stats.write.processed_keys, WRITE_COUNT / 2);
                assert_eq!(scanner.scanned_entries(), 0);
                assert_eq!(
                    scanner.rescheduler.next_check_reschedule,
                    next_check.saturating_sub(lock_scanned + write_scanned),
                    "desc={desc}, reset_range={reset_range}"
                );

                // Taking already-drained statistics must preserve the remaining
                // checkpoint interval.
                let next_check = scanner.rescheduler.next_check_reschedule;
                let empty_stats = TxnScanner::take_statistics(&mut scanner);
                assert_eq!(empty_stats.lock.next, 0);
                assert_eq!(empty_stats.write.next, 0);
                assert_eq!(scanner.rescheduler.next_check_reschedule, next_check);

                if reset_range {
                    assert!(
                        scanner
                            .reset_range(
                                desc,
                                false,
                                Some(Key::from_raw(&tombstone_lower)),
                                Some(Key::from_raw(&tombstone_upper)),
                            )
                            .unwrap()
                    );
                    assert!(block_on(scanner.next_async()).unwrap().is_none());
                } else {
                    while let Some((key, _)) = block_on(scanner.next_async()).unwrap() {
                        actual.push(key.into_raw().unwrap());
                    }
                    assert_eq!(actual, expected);
                }
                assert!(
                    checkpoint_counter.load(Ordering::SeqCst) > first_checkpoints,
                    "statistics collection must not suppress checkpoints: desc={}, reset_range={}",
                    desc,
                    reset_range,
                );
                let second_stats = TxnScanner::take_statistics(&mut scanner);
                assert_eq!(second_stats.lock.processed_keys, 0);
                if reset_range {
                    assert_eq!(second_stats.write.processed_keys, 0);
                    assert_eq!(second_stats.write.next_tombstone, TOMBSTONE_COUNT);
                } else {
                    assert_eq!(second_stats.lock.next, 0);
                    assert_eq!(second_stats.write.processed_keys, WRITE_COUNT / 2);
                    assert_eq!(
                        first_stats.write.processed_keys + second_stats.write.processed_keys,
                        WRITE_COUNT
                    );
                }
            }
        }
    }

    #[test]
    fn test_cloud_store_enables_newer_ts_cacheability_check() {
        let (engine, _) = new_test_engine_opt(true, DEF_BLOCK_SIZE, TABLE_KEY_PREFIX);
        let store = cloud_store(&engine, 200);
        assert!(store.is_check_has_newer_ts_data());
    }

    #[test]
    fn test_incremental_get_cacheability_tracks_newer_writes() {
        let (engine, applier_tx) = new_test_engine_opt(true, DEF_BLOCK_SIZE, TABLE_KEY_PREFIX);
        let key = engine.key_builder().i_to_outer_key(10);
        write_value(&applier_tx, &key, b"v1", 100, 200);
        write_value(&applier_tx, &key, b"v2", 300, 400);

        // An old read can return v1, but it must not be cached because a later
        // timestamp with the same request payload would return v2 while the
        // request cache key ignores the timestamp.
        let mut old_store = cloud_store(&engine, 200);
        assert_eq!(
            old_store.incremental_get(&Key::from_raw(&key)).unwrap(),
            Some(b"v1".to_vec())
        );
        assert_eq!(
            old_store.incremental_get_met_newer_ts_data(),
            NewerTsCheckState::Met
        );

        // Reading at the latest committed version has no hidden newer MVCC
        // state, so it remains cacheable if the snapshot data version matches.
        let mut latest_store = cloud_store(&engine, 400);
        assert_eq!(
            latest_store.incremental_get(&Key::from_raw(&key)).unwrap(),
            Some(b"v2".to_vec())
        );
        assert_eq!(
            latest_store.incremental_get_met_newer_ts_data(),
            NewerTsCheckState::NotMetYet
        );

        // When cache checking is disabled, the state is deliberately unknown
        // and the response layer will not mark the result cacheable.
        let mut unchecked_store = cloud_store_with_cache_check(&engine, 200, false);
        assert_eq!(
            unchecked_store
                .incremental_get(&Key::from_raw(&key))
                .unwrap(),
            Some(b"v1".to_vec())
        );
        assert_eq!(
            unchecked_store.incremental_get_met_newer_ts_data(),
            NewerTsCheckState::Unknown
        );
    }

    #[test]
    fn test_incremental_get_cacheability_tracks_newer_delete_and_lock() {
        let (engine, applier_tx) = new_test_engine_opt(true, DEF_BLOCK_SIZE, TABLE_KEY_PREFIX);
        let deleted_key = engine.key_builder().i_to_outer_key(20);
        write_value(&applier_tx, &deleted_key, b"v1", 100, 200);
        switch_mem_table(&applier_tx);
        write_delete(&applier_tx, &deleted_key, 300, 400);

        let mut delete_store = cloud_store(&engine, 200);
        let _ = delete_store
            .incremental_get(&Key::from_raw(&deleted_key))
            .unwrap();
        assert_eq!(
            delete_store.incremental_get_met_newer_ts_data(),
            NewerTsCheckState::Met
        );

        let locked_key = engine.key_builder().i_to_outer_key(30);
        write_value(&applier_tx, &locked_key, b"v1", 100, 200);
        write_lock(&applier_tx, &locked_key, 500);

        let mut lock_store = cloud_store(&engine, 200);
        assert_eq!(
            lock_store
                .incremental_get(&Key::from_raw(&locked_key))
                .unwrap(),
            Some(b"v1".to_vec())
        );
        assert_eq!(
            lock_store.incremental_get_met_newer_ts_data(),
            NewerTsCheckState::Met
        );
    }

    #[test]
    fn test_scan_cacheability_tracks_newer_writes_and_deletes() {
        let (engine, applier_tx) = new_test_engine_opt(true, DEF_BLOCK_SIZE, TABLE_KEY_PREFIX);
        let kb = engine.key_builder();
        let key1 = kb.i_to_outer_key(40);
        let key2 = kb.i_to_outer_key(41);
        write_value(&applier_tx, &key1, b"v1", 100, 200);
        write_value(&applier_tx, &key2, b"v2", 300, 400);

        // key2 is invisible at start_ts=200, but its newer committed version is
        // inside the scanned range, so the partial result is not reusable by a
        // later timestamp.
        let mut scanner = scanner_with_cache_check(&engine, 200, 40, 42, true);
        assert_eq!(
            scanner
                .next()
                .unwrap()
                .map(|(k, v)| (k.into_raw().unwrap(), v)),
            Some((key1.clone(), b"v1".to_vec()))
        );
        assert_eq!(scanner.met_newer_ts_data(), NewerTsCheckState::NotMetYet);
        assert!(scanner.next().unwrap().is_none());
        assert_eq!(scanner.met_newer_ts_data(), NewerTsCheckState::Met);

        let key3 = kb.i_to_outer_key(50);
        write_value(&applier_tx, &key3, b"v3", 100, 200);
        switch_mem_table(&applier_tx);
        write_delete(&applier_tx, &key3, 300, 400);

        let mut delete_scanner = scanner_with_cache_check(&engine, 200, 50, 51, true);
        let _ = delete_scanner.next().unwrap();
        assert_eq!(delete_scanner.met_newer_ts_data(), NewerTsCheckState::Met);

        let mut latest_scanner = scanner_with_cache_check(&engine, 400, 40, 42, true);
        assert!(latest_scanner.next().unwrap().is_some());
        assert_eq!(
            latest_scanner.met_newer_ts_data(),
            NewerTsCheckState::NotMetYet
        );
    }

    #[test]
    fn test_scan_cacheability_tracks_locks_and_disabled_check() {
        let (engine, applier_tx) = new_test_engine_opt(true, DEF_BLOCK_SIZE, TABLE_KEY_PREFIX);
        let kb = engine.key_builder();
        let key1 = kb.i_to_outer_key(60);
        let locked_key = kb.i_to_outer_key(61);
        write_value(&applier_tx, &key1, b"v1", 100, 200);
        write_lock(&applier_tx, &locked_key, 500);

        let mut scanner = scanner_with_cache_check(&engine, 200, 60, 62, true);
        assert!(scanner.next().unwrap().is_some());
        assert_eq!(scanner.met_newer_ts_data(), NewerTsCheckState::Met);

        let key2 = kb.i_to_outer_key(70);
        write_value(&applier_tx, &key2, b"v2", 100, 200);
        write_value(&applier_tx, &key2, b"v3", 300, 400);
        let mut unchecked_scanner = scanner_with_cache_check(&engine, 200, 70, 71, false);
        assert!(unchecked_scanner.next().unwrap().is_some());
        assert_eq!(
            unchecked_scanner.met_newer_ts_data(),
            NewerTsCheckState::Unknown
        );
    }

    struct YieldOnCheckpoint;

    impl FairCpuPermit for YieldOnCheckpoint {
        fn consume(&mut self, _cpu_delta_us: u64) -> FairCpuBudgetAction {
            FairCpuBudgetAction::YieldToScheduler
        }
    }

    #[derive(Default)]
    struct YieldingAdmissionController {
        admissions: AtomicUsize,
    }

    impl FairQueueAdmissionController for YieldingAdmissionController {
        fn precheck(&self) -> FairQueueAdmissionResult {
            FairQueueAdmissionResult::Ready
        }

        fn admit(
            &self,
            _keyspace_id: u32,
            _task_type: u8,
            _deadline: Option<std::time::Instant>,
        ) -> FairAdmitOutcome {
            self.admissions.fetch_add(1, Ordering::SeqCst);
            FairAdmitOutcome::Admitted(Box::new(YieldOnCheckpoint))
        }
    }

    #[test]
    fn test_lock_scan_yields() {
        const LOCK_COUNT: usize = 256;
        const CHECKPOINT_ENTRIES: usize = 32;

        let (engine, _) = new_test_engine_opt(true, DEF_BLOCK_SIZE, TABLE_KEY_PREFIX);
        let kb = engine.key_builder();
        let first_key_index = 300;
        let locks = (0..LOCK_COUNT)
            .map(|offset| {
                let key_index = first_key_index + offset;
                let key = kb.i_to_outer_key(key_index);
                (key_index, lock_bytes(&key, 10))
            })
            .collect::<Vec<_>>();
        install_lock_cf_test_table(&engine, 1001, &locks);

        let snap = engine.get_shard(1).unwrap().new_snap_access();
        let mut scanner = block_on(CloudStoreScanner::new_async(
            snap,
            false,
            false,
            TsSet::All,
            TsSet::Empty,
            1,
            Some(Key::from_raw(&kb.i_to_outer_key(first_key_index))),
            Some(Key::from_raw(
                &kb.i_to_outer_key(first_key_index + LOCK_COUNT),
            )),
            false,
            false,
            false,
            CHECKPOINT_ENTRIES,
        ))
        .unwrap();

        let controller = Arc::new(YieldingAdmissionController::default());
        let mut builder = YatpPoolBuilder::new(DefaultTicker);
        builder
            .name_prefix("test-cloud-lock-scan-yields")
            .thread_count(1, 1, 1);
        let (pool, _queue) = builder.build_keyspace_fair_pool(Some(controller.clone()));
        let (tx, rx) = mpsc::unbounded();

        let future = async move {
            // Make the CPU-time rate limit due before the first entry-based
            // checkpoint.
            {
                let timer = ThreadTime::now();
                while timer.elapsed() < Duration::from_millis(2) {
                    std::hint::black_box(());
                }
            }
            let result = scanner.next_async().await;
            let stats = TxnScanner::take_statistics(&mut scanner);
            tx.send((result, stats)).unwrap();
        };
        let mut extras = Extras::new_multilevel(1, None);
        set_task_meta(
            &mut extras,
            &TaskMetadata {
                keyspace_id: 1,
                fair_cpu_admission: Some(FairCpuAdmissionMetadata {
                    task_type: 1,
                    deadline: None,
                }),
            },
        );
        pool.spawn(TaskCell::new(future, extras));

        let (result, stats) = rx.recv_timeout(Duration::from_secs(10)).unwrap();
        assert!(result.unwrap().is_none());
        assert_eq!(stats.lock.next, LOCK_COUNT);
        assert_eq!(stats.lock.processed_keys, LOCK_COUNT);
        assert!(
            controller.admissions.load(Ordering::SeqCst) > 1,
            "the lock loop should yield and be admitted again before it finishes"
        );
    }

    #[test]
    fn test_lock_cf_tombstone_statistics_count() {
        let (engine, _) = new_test_engine_opt(true, DEF_BLOCK_SIZE, TABLE_KEY_PREFIX);
        let kb = engine.key_builder();
        let active_key = kb.i_to_outer_key(100);
        let next_active_key = kb.i_to_outer_key(105);
        // Keep the fixture deterministic: one LOCK_CF SST, no L0/level overlap,
        // and exactly four tombstones between two visible locks.
        install_lock_cf_test_table(
            &engine,
            1000,
            &[
                (100, lock_bytes(&active_key, 10)),
                (101, vec![]),
                (102, vec![]),
                (103, vec![]),
                (104, vec![]),
                (105, lock_bytes(&next_active_key, 11)),
            ],
        );
        let snap = engine.get_shard(1).unwrap().new_snap_access();

        // Seeking into the tombstone-only span should land on the next visible
        // lock and charge all skipped tombstones to seek_tombstone.
        let mut scanner = CloudDeltaScanner::new(
            snap.clone(),
            0,
            Some(Key::from_raw(&kb.i_to_outer_key(101))),
            Some(Key::from_raw(&kb.i_to_outer_key(106))),
            true,
        );
        scanner.init().unwrap();
        let stats = scanner.take_statistics();
        assert_eq!(stats.lock.seek, 1);
        assert_eq!(stats.lock.seek_tombstone, 4);
        assert_eq!(stats.lock.next_tombstone, 0);

        // Starting from a visible lock exercises the next() path. After the
        // first lock is emitted, advancing the lock iterator crosses the same
        // four tombstones, so they should be charged to next_tombstone.
        let mut scanner = CloudDeltaScanner::new(
            snap,
            0,
            Some(Key::from_raw(&active_key)),
            Some(Key::from_raw(&kb.i_to_outer_key(106))),
            true,
        );
        scanner.init().unwrap();
        let stats = scanner.take_statistics();
        assert_eq!(stats.lock.seek, 1);
        assert_eq!(stats.lock.seek_tombstone, 0);
        assert_eq!(stats.lock.next, 0);
        assert_eq!(stats.lock.next_tombstone, 0);

        assert!(matches!(
            scanner.next_entry().unwrap(),
            Some(TxnEntry::Prewrite { .. })
        ));
        let stats = scanner.take_statistics();
        assert_eq!(stats.lock.seek_tombstone, 0);
        assert_eq!(stats.lock.next, 1);
        assert_eq!(stats.lock.next_tombstone, 4);

        // Bottom-level checkpoint accounting peeks at the same non-draining
        // iterator statistics used by final request statistics, including
        // internally skipped tombstones.
        let snap = engine.get_shard(1).unwrap().new_snap_access();
        let mut scanner = CloudStoreScanner::new(
            snap,
            false,
            false,
            TsSet::All,
            TsSet::Empty,
            u64::MAX,
            Some(Key::from_raw(&active_key)),
            Some(Key::from_raw(&kb.i_to_outer_key(106))),
            false,
            false,
            false,
            DEFAULT_CLOUD_STORE_FAIR_CPU_CHECKPOINT_ENTRIES,
        )
        .unwrap();
        assert!(scanner.next().unwrap().is_none());
        assert_eq!(scanner.scanned_entries(), 6);
        let stats = TxnScanner::take_statistics(&mut scanner);
        assert_eq!(stats.lock.next + stats.write.next, 6);
    }

    #[test]
    fn test_lock_cf_filtered_lock_statistics_count() {
        let (engine, _) = new_test_engine_opt(true, DEF_BLOCK_SIZE, TABLE_KEY_PREFIX);
        let kb = engine.key_builder();
        let filtered_key = kb.i_to_outer_key(200);
        let active_key = kb.i_to_outer_key(203);
        let filtered_lock = lock_bytes_with_type(&filtered_key, 20, LockType::Lock);
        let active_lock = lock_bytes(&active_key, 21);
        let expected_read_bytes =
            filtered_key.len() + filtered_lock.len() + active_key.len() + active_lock.len();

        // The first visible entry is a lock-only prewrite. It should be read
        // and counted in CfStatistics, but filtered out from scanner output.
        // The following two tombstones make the skipped next() path observable.
        install_lock_cf_test_table(
            &engine,
            1000,
            &[
                (200, filtered_lock),
                (201, vec![]),
                (202, vec![]),
                (203, active_lock),
            ],
        );
        let snap = engine.get_shard(1).unwrap().new_snap_access();
        let mut scanner = CloudDeltaScanner::new(
            snap,
            0,
            Some(Key::from_raw(&filtered_key)),
            Some(Key::from_raw(&kb.i_to_outer_key(204))),
            true,
        );
        scanner.init().unwrap();
        let stats = scanner.take_statistics();
        assert_eq!(stats.lock.seek, 1);
        assert_eq!(stats.lock.seek_tombstone, 0);
        assert_eq!(stats.lock.next, 0);
        assert_eq!(stats.lock.next_tombstone, 0);

        assert!(matches!(
            scanner.next_entry().unwrap(),
            Some(TxnEntry::Prewrite { .. })
        ));
        let stats = scanner.take_statistics();
        assert_eq!(stats.lock.next, 2);
        assert_eq!(stats.lock.next_tombstone, 2);
        assert_eq!(stats.lock.flow_stats.read_keys, 2);
        assert_eq!(stats.lock.flow_stats.read_bytes, expected_read_bytes);
        assert_eq!(stats.lock.processed_keys, 1);
    }
}
