// Copyright 2022 TiKV Project Authors. Licensed under Apache-2.0.

use std::{collections::VecDeque, marker::PhantomData};

use bytes::{Buf, Bytes};
use kvengine::{read, Item, SnapAccess, UserMeta};
use kvproto::kvrpcpb::IsolationLevel;
use tikv_kv::{Snapshot, Statistics};
use tikv_util::txn_debug;
use txn_types::{
    is_short_value, Key, Lock, LockType, OldValue, ReadLockAction, TimeStamp, TsSet, Value, Write,
    WriteType, SHORT_VALUE_MAX_LEN,
};

use crate::storage::{
    mvcc,
    mvcc::NewerTsCheckState,
    txn::{Error, ErrorInner, Result, TxnEntry, TxnEntryStore},
    REQUEST_EXCEED_BOUND,
};

enum PointGetResult<'a> {
    CommittedLock(Value),
    Write(Item<'a>),
}

impl<'a> PointGetResult<'a> {
    fn into_value(self) -> Option<Value> {
        match self {
            Self::CommittedLock(entry) if !entry.is_empty() => Some(entry),
            Self::CommittedLock(_) => None,
            Self::Write(item) if item.value_len() > 0 => Some(item.get_value().to_vec()),
            Self::Write(_) => None,
        }
    }
}

pub struct CloudStore<S: Snapshot> {
    marker: PhantomData<S>,
    snapshot: kvengine::SnapAccess,
    start_ts: u64,
    bypass_locks: TsSet,
    access_locks: TsSet,
    fill_cache: bool,
    stats: Statistics,
    incremental_get_met_newer_ts_data: NewerTsCheckState,
}

const WRITE_CF: usize = 0;
const LOCK_CF: usize = 1;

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

        let mut disable_newer_ts_check = NewerTsCheckState::Unknown;
        let item = Self::get_inner(
            user_key,
            &self.snapshot,
            self.start_ts,
            &self.bypass_locks,
            &self.access_locks,
            statistics,
            &mut disable_newer_ts_check,
        )
        .await?;

        let result = item.into_value();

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
        let item = Self::get_inner(
            user_key,
            &self.snapshot,
            self.start_ts,
            &self.bypass_locks,
            &self.access_locks,
            stat,
            &mut self.incremental_get_met_newer_ts_data,
        )
        .await?;

        let result = item.into_value();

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

    fn incremental_get_take_statistics(&mut self) -> Statistics {
        std::mem::take(&mut self.stats)
    }

    fn incremental_get_met_newer_ts_data(&self) -> NewerTsCheckState {
        self.incremental_get_met_newer_ts_data
    }

    #[maybe_async]
    async fn batch_get(
        &self,
        keys: &[Key],
        statistics: &mut Vec<Statistics>,
    ) -> Result<Vec<Result<Option<Value>>>> {
        txn_debug!(trace_event::types::Category::ReadDetails,
            "CloudStore::batch_get entry";
            "keys_count" => keys.len(),
            "keys" => ?keys,
            "start_ts" => ?self.start_ts,
            "keyspace_id" => self.snapshot.get_keyspace_id(),
            "region_id" => self.snapshot.get_id()
        );

        let mut res_vec = Vec::with_capacity(keys.len());
        for key in keys {
            let mut stats = Statistics::default();
            let res = self.get(key, &mut stats).await;
            res_vec.push(res);
            statistics.push(stats);
        }

        txn_debug!(trace_event::types::Category::ReadDetails,
            "CloudStore::batch_get result";
            "keys_count" => keys.len(),
            "start_ts" => ?self.start_ts,
            "keyspace_id" => self.snapshot.get_keyspace_id(),
            "region_id" => self.snapshot.get_id(),
            "result" => ?res_vec.iter().map(|r| {
                match r {
                    Ok(Some(value)) => Ok(log_wrappers::Value::value(value)),
                    Ok(None) => Ok(log_wrappers::Value::value(b"")),
                    Err(e) => Err(e)
                }
            }).collect::<Vec<_>>()
        );

        Ok(res_vec)
    }

    #[maybe_async]
    async fn scanner(
        &mut self,
        desc: bool,
        _key_only: bool,
        check_has_newer_ts_data: bool,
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
            false,
        )
        .await
    }

    fn get_kvengine_snap(&self) -> Option<kvengine::SnapAccess> {
        Some(self.snapshot.clone())
    }

    fn is_sync(&self) -> bool {
        self.snapshot.is_sync()
    }

    fn get_read_ts(&self) -> u64 {
        self.start_ts
    }
}

impl<S: Snapshot> CloudStore<S> {
    #[inline]
    pub fn new(
        snapshot: S,
        start_ts: u64,
        bypass_locks: TsSet,
        access_locks: TsSet,
        fill_cache: bool,
        check_has_newer_ts_data: bool,
    ) -> Self {
        Self::new_with_kvengine_snap(
            snapshot.get_kvengine_snap().unwrap().clone(),
            start_ts,
            bypass_locks,
            access_locks,
            fill_cache,
            check_has_newer_ts_data,
        )
    }

    #[inline]
    pub fn new_with_kvengine_snap(
        kvengine_snap: SnapAccess,
        start_ts: u64,
        bypass_locks: TsSet,
        access_locks: TsSet,
        fill_cache: bool,
        check_has_newer_ts_data: bool,
    ) -> Self {
        Self {
            marker: PhantomData,
            snapshot: kvengine_snap,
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
        }
    }

    #[maybe_async::both]
    async fn get_inner<'a>(
        user_key: &Key,
        snap: &'a kvengine::SnapAccess,
        start_ts: u64,
        bypass_locks: &TsSet,
        access_locks: &TsSet,
        statistics: &mut Statistics,
        met_newer_ts_data: &mut NewerTsCheckState,
    ) -> mvcc::Result<PointGetResult<'a>> {
        tikv_util::set_current_region(snap.get_id());

        let raw_key = user_key.to_raw()?;
        if snap.get_start_key() > raw_key.as_slice() || snap.get_end_key() <= raw_key.as_slice() {
            error!(
                "get key {:?} out of snap range {:?}, {:?}, {}:{}",
                raw_key.as_slice(),
                snap.get_start_key(),
                snap.get_end_key(),
                snap.get_id(),
                snap.get_version()
            );
            return Ok(PointGetResult::Write(Item::default()));
        }
        let item = snap.get(LOCK_CF, &raw_key, snap.get_mem_table_version());
        statistics.lock.get += 1;
        statistics.lock.flow_stats.read_keys += 1;
        statistics.lock.flow_stats.read_bytes += raw_key.len() + item.value_len();
        statistics.lock.processed_keys += 1;
        if item.value_len() > 0 {
            mark_met_newer_ts_data(met_newer_ts_data);
            let lock = txn_types::LockWithValueRef::parse(item.get_value())?;
            match txn_types::check_lock_for_read(
                lock,
                user_key,
                TimeStamp::new(start_ts),
                bypass_locks,
                access_locks,
                false,
                IsolationLevel::Si,
            )? {
                ReadLockAction::ReadThrough(value) => {
                    statistics.lock.readthrough += 1;
                    statistics.lock.readthrough_used += 1;
                    if !value.is_empty() {
                        statistics.processed_size += user_key.len() + value.len();
                    }
                    return Ok(PointGetResult::CommittedLock(value));
                }
                ReadLockAction::Bypass(bypass) if bypass.by_resolved => {
                    statistics.lock.bypass_resolved += 1;
                }
                ReadLockAction::Bypass(_) => {}
            }
        }
        if *met_newer_ts_data == NewerTsCheckState::NotMetYet
            && snap.has_newer(WRITE_CF, &raw_key, start_ts).await
        {
            mark_met_newer_ts_data(met_newer_ts_data);
        }
        let item = snap.get(WRITE_CF, &raw_key, start_ts).await;
        statistics.write.get += 1;
        statistics.write.flow_stats.read_keys += 1;
        statistics.write.flow_stats.read_bytes += user_key.len() + item.value_len();
        statistics.write.processed_keys += 1;
        statistics.processed_size += user_key.len() + item.value_len();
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
        )
        .await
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
    stats.lock.next += 1;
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

/// DeltaScanner scans a key range and yields all MVCC versions of each key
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
            snap.new_delta_iterator(false, start_ts)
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
                    let lock = Lock::parse(self.lock_iter.val()).map_err(Error::from_mvcc)?;
                    // ignore pessimistic or SELECT FOR UPDATE lock.
                    if lock.lock_type == LockType::Pessimistic || lock.lock_type == LockType::Lock {
                        self.lock_iter.next().await;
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
    current_value: Option<Value>,
    // LockScanner sets this while revisiting an already checked suffix. Only
    // hint counts are suppressed; physical read statistics still accumulate.
    is_revisit: bool,
}

impl LockReadThroughIter {
    pub fn new(
        snap: &SnapAccess,
        desc: bool,
        fill_cache: bool,
        bypass_locks: TsSet,
        access_locks: TsSet,
        start_ts: u64,
    ) -> Self {
        Self {
            iter: snap.new_iterator(LOCK_CF, desc, false, None, fill_cache),
            bypass_locks,
            access_locks,
            start_ts,
            load_commit_ts: false,
            current_value: None,
            is_revisit: false,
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
    ) -> mvcc::Result<Value> {
        let entry = self.current_value.take().ok_or_else(|| {
            mvcc::ErrorInner::Other(box_err!(
                "LockReadThroughIter.next_with_take_current called when not valid"
            ))
        })?;
        self.iter.next().await;
        self.seek_read_through(statistics, met_newer_ts_data)
            .await?;
        Ok(entry)
    }

    #[inline]
    pub fn is_reverse(&self) -> bool {
        self.iter.is_reverse()
    }

    #[maybe_async::both]
    async fn seek_read_through(
        &mut self,
        statistics: &mut Statistics,
        met_newer_ts_data: &mut NewerTsCheckState,
    ) -> mvcc::Result<()> {
        self.current_value = None;
        while self.iter.valid() {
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
    cached_read_through_locks: VecDeque<(Vec<u8>, Option<Value>)>,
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
                (entry.len() <= self.max_cached_read_through_value_bytes).then_some(entry);
            total_cached_size +=
                raw_key.len() + cached_entry.as_ref().map_or(0, |entry| entry.len());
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
    ) -> mvcc::Result<(Vec<u8>, Value)> {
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
    ) -> mvcc::Result<Value> {
        let item = self
            .snap
            .get(LOCK_CF, raw_key, self.snap.get_mem_table_version())
            .await;
        statistics.lock.get += 1;
        statistics.lock.flow_stats.read_keys += 1;
        statistics.lock.flow_stats.read_bytes += raw_key.len() + item.value_len();
        statistics.lock.processed_keys += 1;
        if item.value_len() == 0 {
            return Err(mvcc::ErrorInner::Other(box_err!(
                "cached read-through lock is missing from the snapshot"
            ))
            .into());
        }

        // The initial scan validated this lock in the same snapshot. Only its
        // value needs to be decoded again when the cached key is consumed.
        let lock = Lock::parse(item.get_value())?;
        match lock.lock_type {
            LockType::Put => {
                let Some(value) = lock.short_value else {
                    return Err(mvcc::ErrorInner::Other(box_err!(
                        "cached read-through Put lock is missing its value"
                    ))
                    .into());
                };
                Ok(value)
            }
            LockType::Delete => Ok(Vec::new()),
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
}

enum CloudStoreScanItem {
    CommittedLock {
        key: Key,
        entry: Value,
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
}

impl CloudStoreScanner {
    #[maybe_async::both]
    pub async fn new(
        snap: SnapAccess,
        desc: bool,
        fill_cache: bool,
        bypass_locks: TsSet,
        access_locks: TsSet,
        start_ts: u64,
        lower_bound: Option<Key>,
        upper_bound: Option<Key>,
        output_delete: bool,
        check_has_newer_ts_data: bool,
        load_commit_ts: bool,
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
            access_locks,
            start_ts,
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

            if self.lock_scanner.valid() {
                // Merge the current lock and write keys in scan order. A lock
                // at the same key takes precedence over the write version.
                match self.try_read_through_from_lock().await? {
                    Some((_, val)) if val.is_empty() && !self.output_delete => {
                        // The matching write, if any, will be skipped at the
                        // start of the next iteration, before comparing keys.
                        // Do not expose an older value behind this Delete lock.
                        continue;
                    }
                    Some((raw_key, val)) => {
                        self.stats.processed_size += raw_key.len() + val.len();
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
                self.stats.write.next += 1;
                self.stats.write.flow_stats.read_keys += 1;
                self.stats.write.flow_stats.read_bytes += key_len + value.len();
                self.stats.write.processed_keys += 1;
                if !value.is_empty() || self.output_delete {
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
    async fn try_read_through_from_lock(&mut self) -> Result<Option<(Vec<u8>, Value)>> {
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
                self.stats.write.next += 1;
                self.stats.write.flow_stats.read_keys += 1;
                self.stats.write.flow_stats.read_bytes += w_key_len + w_val_len;
                if w_val_len == 0 {
                    self.stats.write.next_tombstone += 1;
                }
                // Advance only when the caller requests another item.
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
            CloudStoreScanItem::CommittedLock { key, entry } => (key, entry),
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

    fn met_newer_ts_data(&self) -> NewerTsCheckState {
        self.met_newer_ts_data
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
    use futures::executor::block_on;
    use kvengine::{
        test_engine::{new_test_engine_opt, ApplyTask, DEF_BLOCK_SIZE, TABLE_KEY_PREFIX},
        WriteBatch,
    };
    use rfstore::store::RegionSnapshot;
    use tikv_util::mpsc;

    use super::*;
    use crate::storage::txn::Scanner as TxnScanner;

    fn lock_bytes_with_type(primary: &[u8], start_ts: u64, lock_type: LockType) -> Vec<u8> {
        let short_value = match lock_type {
            LockType::Put => Some(b"value".to_vec()),
            LockType::Delete | LockType::Lock | LockType::Pessimistic => None,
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

    fn write_data(wb: WriteBatch, applier_tx: &mpsc::Sender<ApplyTask>) {
        let (result_tx, result_rx) = mpsc::bounded(1);
        applier_tx.send(ApplyTask::new_wb(wb, result_tx)).unwrap();
        result_rx.recv().unwrap().unwrap();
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

    #[test]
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
                            &mut stats,
                            &mut newer,
                        ))
                    } else {
                        CloudStore::<RegionSnapshot>::get_inner(
                            &user_key,
                            &snap,
                            read_ts,
                            &bypass_locks,
                            &access_locks,
                            &mut stats,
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
                    Some(Key::from_raw(&keys[1])),
                    Some(Key::from_raw(&keys[3]))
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
        }
    }

    #[test]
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
        let observed = scanner.stats.clone();
        let mut first_stats = TxnScanner::take_statistics(&mut scanner);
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
        let cleared = scanner.stats.clone();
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
    }

    #[test]
    fn test_cloud_store_scanner_cache_fallback_preserves_values_and_metadata_requirements() {
        let (engine, applier_tx) = new_test_engine_opt(true, DEF_BLOCK_SIZE, TABLE_KEY_PREFIX);
        let kb = engine.key_builder();
        let keys = (600..604)
            .map(|index| kb.i_to_outer_key(index))
            .collect::<Vec<_>>();
        let large_value = vec![b'v'; MAX_CACHED_READ_THROUGH_VALUE_BYTES + 1];
        let mut wb = WriteBatch::default();
        wb.reset(1);
        for (index, key) in keys.iter().enumerate() {
            write_value(&applier_tx, key, b"old", 4, 5);
            let lock_type = if index == 1 {
                LockType::Delete
            } else {
                LockType::Put
            };
            let value = if lock_type == LockType::Put {
                Some(large_value.clone())
            } else {
                None
            };
            let lock = Lock::new(
                lock_type,
                b"primary".to_vec(),
                10.into(),
                3000,
                value,
                TimeStamp::zero(),
                1,
                TimeStamp::zero(),
            );
            wb.put(LOCK_CF, key, &lock.to_bytes(), 0, &[], 0);
        }
        write_data(wb, &applier_tx);

        for desc in [false, true] {
            for use_async in [false, true] {
                let snap = engine.get_shard(1).unwrap().new_snap_access();
                let mut scanner = CloudStoreScanner::new(
                    snap,
                    desc,
                    false,
                    TsSet::Empty,
                    TsSet::from_u64s(vec![10]),
                    20,
                    Some(Key::from_raw(&keys[0])),
                    Some(Key::from_raw(&kb.i_to_outer_key(604))),
                    false,
                    true,
                    false,
                )
                .unwrap();
                // Cache only the first key; consume both a point-reloaded oversized
                // value and the uncached suffix from the original snapshot.
                scanner.lock_scanner.max_read_through_lock_cache_bytes = 0;
                let mut actual = Vec::new();
                loop {
                    let next = if use_async {
                        block_on(scanner.next_async())
                    } else {
                        scanner.next()
                    };
                    let Some((key, value)) = next.unwrap() else {
                        break;
                    };
                    actual.push((key.into_raw().unwrap(), value));
                }
                let mut expected = [0, 2, 3]
                    .iter()
                    .copied()
                    .map(|index| (keys[index].clone(), large_value.clone()))
                    .collect::<Vec<_>>();
                if desc {
                    expected.reverse();
                }
                assert_eq!(actual, expected);
                let stats = TxnScanner::take_statistics(&mut scanner);
                assert_eq!(stats.lock.readthrough, 4);
                assert_eq!(stats.lock.readthrough_used, 4);
                assert_eq!(stats.lock.readthrough_reread, 4);
                assert_eq!(stats.lock.get, 1);
                assert_eq!(stats.lock.next, 7);
            }

            // Put and Delete hints lack commit timestamps; metadata readers
            // must report a conflict before exposing any older write record.
            for key in &keys[..2] {
                let snap = engine.get_shard(1).unwrap().new_snap_access();
                let mut upper = key.clone();
                upper.push(0);
                let mut scanner = CloudStoreScanner::new(
                    snap,
                    desc,
                    false,
                    TsSet::Empty,
                    TsSet::from_u64s(vec![10]),
                    20,
                    Some(Key::from_raw(key)),
                    Some(Key::from_raw(&upper)),
                    false,
                    true,
                    true,
                )
                .unwrap();
                assert_scan_key_is_locked(scanner.next_with_user_meta().unwrap_err(), key, 10);
                assert_eq!(scanner.stats.lock.readthrough, 0);
            }
        }
    }
}
