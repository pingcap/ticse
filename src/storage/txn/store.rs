// Copyright 2016 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2022 PingCAP, Inc.

use txn_types::{Key, KvPair, Lock, OldValue, SHORT_VALUE_MAX_LEN, TimeStamp, Value, ValueEntry};

use super::{Error, ErrorInner, Result};
use crate::storage::{
    kv::Statistics,
    mvcc::{Error as MvccError, ErrorInner as MvccErrorInner, NewerTsCheckState},
};

/// Runs the canonical per-key BatchGet loop with caller-owned cooperative
/// reschedule checkpoints while preserving request order and one statistics
/// entry per key.
pub(crate) async fn batch_get_with_reschedule<S: Store + Sync>(
    store: &S,
    keys: &[Key],
    statistics: &mut Vec<Statistics>,
    checkpoint_keys: usize,
) -> Result<Vec<Result<Option<Value>>>> {
    let cooperative_safe_points_active = tikv_util::cooperative_safe_points_active();
    let use_async_path = !store.is_snapshot_sync();
    let checkpoint_keys = if cooperative_safe_points_active {
        checkpoint_keys
    } else {
        0
    };
    let mut results = Vec::with_capacity(keys.len());
    for (index, key) in keys.iter().enumerate() {
        let mut key_statistics = Statistics::default();
        let result = if use_async_path {
            store.get_async(key, &mut key_statistics).await
        } else {
            store.get(key, &mut key_statistics)
        };
        results.push(result);
        statistics.push(key_statistics);
        let processed_keys = index + 1;
        if checkpoint_keys != 0
            && processed_keys < keys.len()
            && processed_keys.is_multiple_of(checkpoint_keys)
        {
            tikv_util::cooperative_checkpoint().await;
        }
    }
    Ok(results)
}

/// Byte counter used by NextGen `paging_size_bytes`.
///
/// Classic TiKV counts only returned entries. CloudStore also reports
/// `total_size` for all MVCC versions traversed, matching TiDB RU accounting
/// based on `TotalVersionsSize`.
pub(crate) fn nextgen_scanned_bytes(stats: &Statistics) -> usize {
    stats.total_size.max(stats.processed_size)
}

#[maybe_async::async_trait]
pub trait Store: Send {
    /// The scanner type returned by `scanner()`.
    type Scanner: Scanner;

    /// Fetch the provided key.
    #[maybe_async]
    fn get(&self, key: &Key, statistics: &mut Statistics) -> Result<Option<Value>>;

    /// Re-use last cursor to incrementally fetch the provided key when the
    /// implementation can do so efficiently.
    #[maybe_async]
    fn incremental_get(&mut self, key: &Key) -> Result<Option<Value>>;

    /// Re-use the last cursor to fetch a value and optionally its commit
    /// timestamp.
    #[maybe_async]
    fn incremental_get_entry(
        &mut self,
        key: &Key,
        load_commit_ts: bool,
    ) -> Result<Option<ValueEntry>>;

    /// Take the statistics. Currently only available for `incremental_get`.
    fn incremental_get_take_statistics(&mut self) -> Statistics;

    /// Returns statistics accumulated by incremental point gets without
    /// draining them.
    fn incremental_get_statistics(&self) -> Statistics;

    /// Whether incremental point gets saw MVCC state newer than the read ts.
    fn incremental_get_met_newer_ts_data(&self) -> NewerTsCheckState;

    /// Whether this store instance can participate in coprocessor cacheability
    /// checks for the source request region.
    fn is_check_has_newer_ts_data(&self) -> bool;

    /// Fetch the provided set of keys.
    async fn batch_get(
        &self,
        keys: &[Key],
        statistics: &mut Vec<Statistics>,
    ) -> Result<Vec<Result<Option<Value>>>>;

    /// Retrieve a scanner over the bounds.
    #[maybe_async]
    fn scanner(
        &mut self,
        desc: bool,
        key_only: bool,
        check_has_newer_ts_data: bool,
        load_commit_ts: bool,
        lower_bound: Option<Key>,
        upper_bound: Option<Key>,
    ) -> Result<Self::Scanner>;

    fn get_kvengine_snap(&self) -> Option<kvengine::SnapAccess> {
        None
    }

    /// Returns whether the underlying snapshot can be read synchronously.
    ///
    /// An async method is also required for a local snapshot when that method
    /// contains cooperative safe points that its synchronous counterpart
    /// cannot reach.
    fn is_snapshot_sync(&self) -> bool {
        true
    }

    fn get_read_ts(&self) -> u64 {
        u64::MAX
    }
}

/// [`Scanner`]s allow retrieving items or batches from a scan result.
///
/// Commonly they are obtained as a result of a [`scanner`](Store::scanner)
/// operation.
#[maybe_async::async_trait]
pub trait Scanner: Send {
    /// Get the next [`KvPair`](KvPair) if it exists.
    #[maybe_async]
    fn next(&mut self) -> Result<Option<(Key, Value)>>;

    /// Get the next key-value pair with optional MVCC metadata.
    #[maybe_async]
    fn next_entry(&mut self) -> Result<Option<(Key, ValueEntry)>>;

    /// Where supported, advance within the active interval to the outer raw
    /// key boundary, inclusive forward and exclusive backward.
    #[maybe_async]
    async fn advance_to(&mut self, _boundary: &[u8]) -> Result<()> {
        Ok(())
    }

    /// Returns whether the underlying snapshot can be read synchronously.
    fn is_snapshot_sync(&self) -> bool;

    /// Get the next [`KvPair`](KvPair)s up to `limit` if they exist.
    /// If `sample_step` is greater than 0, skips `sample_step - 1` number of
    /// keys after each returned key.
    async fn scan(&mut self, limit: usize, sample_step: usize) -> Result<Vec<Result<KvPair>>> {
        scan_with_reschedule(self, limit, sample_step, 0).await
    }

    /// Whether there was data > ts during previous scans.
    fn met_newer_ts_data(&self) -> NewerTsCheckState;

    /// Take statistics.
    fn take_statistics(&mut self) -> Statistics;

    /// Returns statistics accumulated by this scanner without draining them.
    fn statistics(&self) -> Statistics;

    /// Resets the scanner configuration for reuse. The caller must create a
    /// new scanner if `false` is returned.
    fn reset_range(
        &mut self,
        _desc: bool,
        _load_commit_ts: bool,
        _lower_bound: Option<Key>,
        _upper_bound: Option<Key>,
    ) -> Result<bool> {
        Ok(false)
    }
}

/// Runs the generic Scan loop with a caller-owned cooperative checkpoint
/// cadence.
///
/// The scanner owns safe points for expensive work inside one `next`; this
/// driver owns repeated calls to `next`.
pub(crate) async fn scan_with_reschedule<S: Scanner + ?Sized>(
    scanner: &mut S,
    limit: usize,
    sample_step: usize,
    checkpoint_keys: usize,
) -> Result<Vec<Result<KvPair>>> {
    debug!("scan limit {}", limit);
    let cooperative_safe_points_active = tikv_util::cooperative_safe_points_active();
    let use_async_path = !scanner.is_snapshot_sync() || cooperative_safe_points_active;
    let checkpoint_keys = if cooperative_safe_points_active {
        checkpoint_keys
    } else {
        0
    };
    let mut keys_since_checkpoint = 0;
    let mut row_count = 0;
    let mut results = Vec::with_capacity(limit);
    while results.len() < limit {
        let next = if use_async_path {
            scanner.next_async().await
        } else {
            scanner.next()
        };
        if collect_scan_next(next, sample_step, &mut row_count, &mut results)? == ScanNext::Finished
        {
            break;
        }

        if checkpoint_keys != 0 && results.len() < limit {
            keys_since_checkpoint += 1;
            if keys_since_checkpoint >= checkpoint_keys {
                keys_since_checkpoint %= checkpoint_keys;
                tikv_util::cooperative_checkpoint().await;
            }
        }
    }
    Ok(results)
}

#[derive(PartialEq, Eq)]
enum ScanNext {
    VisibleKey,
    Finished,
}

/// Collects one canonical Scan result while preserving sampling and error
/// semantics. Every successful `Some` is reported as a visible key even if it
/// is later skipped by sampling.
fn collect_scan_next(
    next: Result<Option<(Key, Value)>>,
    sample_step: usize,
    row_count: &mut usize,
    results: &mut Vec<Result<KvPair>>,
) -> Result<ScanNext> {
    match next {
        Ok(Some((k, v))) => {
            if sample_step > 0 {
                *row_count += 1;
                if !(*row_count - 1).is_multiple_of(sample_step) {
                    return Ok(ScanNext::VisibleKey);
                }
            }
            results.push(Ok((k.to_raw()?, v)));
            Ok(ScanNext::VisibleKey)
        }
        Ok(None) => Ok(ScanNext::Finished),
        Err(e @ Error(box ErrorInner::Mvcc(MvccError(box MvccErrorInner::KeyIsLocked { .. })))) => {
            // If we return key level error, TiDB will assume the key is in order, cause
            // DDL skip a table range to build the table index.
            // In cloud storage engine, the lock CF is checked first, then a large lock
            // cf key maybe returned before write CF.
            // So here we return a response level error, TiDB will resolve the lock and
            // retry the scan request.
            Err(e)
        }
        Err(e) => Err(e),
    }
}

pub trait TxnEntryStore: Send {
    /// The scanner type returned by `scanner()`.
    type Scanner: TxnEntryScanner;

    /// Retrieve a scanner over the bounds.
    fn entry_scanner(
        &self,
        lower_bound: Option<Key>,
        upper_bound: Option<Key>,
        after_ts: TimeStamp,
        output_delete: bool,
    ) -> Result<Self::Scanner>;
}

/// [`TxnEntryScanner`] allows retrieving items or batches from a scan result.
///
/// Commonly they are obtained as a result of a
/// [`entry_scanner`](TxnEntryStore::entry_scanner) operation.
pub trait TxnEntryScanner: Send {
    fn next_entry(&mut self) -> Result<Option<TxnEntry>>;

    fn scan_entries(&mut self, batch: &mut EntryBatch) -> Result<()> {
        while batch.entries.len() < batch.entries.capacity() {
            match self.next_entry() {
                Ok(Some(entry)) => {
                    batch.entries.push(entry);
                }
                Ok(None) => break,
                Err(e) => return Err(e),
            }
        }
        Ok(())
    }

    /// Take statistics.
    fn take_statistics(&mut self) -> Statistics;
}

/// A logical transaction record returned by a cloud scanner.
/// Keys have no timestamp suffix. Committed values are complete user values;
/// an empty value denotes a deletion, as in the cloud engine. Prewrites retain
/// the parsed lock, whose `short_value` contains the full value at any length.
/// Backup writers construct the legacy CF records only at the output boundary.
#[derive(PartialEq, Clone)]
pub enum TxnEntry {
    Prewrite {
        key: Key,
        /// Boxed to keep batches of committed records compact.
        lock: Box<Lock>,
        old_value: OldValue,
    },
    Commit {
        key: Key,
        start_ts: TimeStamp,
        commit_ts: TimeStamp,
        value: Value,
        old_value: OldValue,
    },
}

impl std::fmt::Debug for TxnEntry {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            TxnEntry::Prewrite { key, old_value, .. } => f
                .debug_struct("Prewrite")
                .field("key", key)
                .field("old_value", old_value)
                .finish(),
            TxnEntry::Commit {
                key,
                commit_ts,
                old_value,
                ..
            } => f
                .debug_struct("Commit")
                .field("key", key)
                .field("commit_ts", commit_ts)
                .field("old_value", old_value)
                .finish(),
        }
    }
}

impl TxnEntry {
    /// Returns the logical key without a timestamp suffix for either record
    /// kind.
    pub fn key(&self) -> &Key {
        match self {
            TxnEntry::Prewrite { key, .. } | TxnEntry::Commit { key, .. } => key,
        }
    }

    pub fn old_value(&mut self) -> &mut OldValue {
        match self {
            TxnEntry::Prewrite { old_value, .. } | TxnEntry::Commit { old_value, .. } => old_value,
        }
    }

    /// Returns the raw key and full user value of a committed record.
    /// Prewrite records are not supported.
    pub fn into_kvpair(self) -> Result<(Vec<u8>, Vec<u8>)> {
        match self {
            TxnEntry::Commit { key, value, .. } => Ok((key.into_raw()?, value)),
            TxnEntry::Prewrite { .. } => unreachable!(),
        }
    }

    /// Returns the legacy delta-scan byte count used for CDC throttling.
    /// Accounts for virtual timestamp suffixes and long-value CF records
    /// without constructing or encoding them. Delta commits used a strict
    /// `< SHORT_VALUE_MAX_LEN` inline threshold; locks included that limit.
    pub fn size(&self) -> usize {
        let varint_len = |n: u64| ((u64::BITS - (n | 1).leading_zeros()) as usize).div_ceil(7);
        let key_len = self.key().len();
        match self {
            TxnEntry::Commit {
                start_ts,
                value,
                old_value,
                ..
            } => {
                let write_len = 1 + varint_len(start_ts.into_inner());
                let value_len = if value.len() < SHORT_VALUE_MAX_LEN {
                    2 + value.len()
                } else {
                    key_len + 8 + value.len()
                };
                key_len + 8 + write_len + value_len + old_value.value_size()
            }
            TxnEntry::Prewrite {
                lock, old_value, ..
            } => {
                let mut size = key_len + lock.encoded_size();
                if let Some(value) = &lock.short_value {
                    if value.len() > SHORT_VALUE_MAX_LEN {
                        // Replace the embedded-value prefix with a default-CF key.
                        size -= 1 + varint_len(value.len() as u64);
                        size += key_len + 8;
                    }
                }
                size + old_value.value_size()
            }
        }
    }
}

/// A batch of transaction entries.
pub struct EntryBatch {
    entries: Vec<TxnEntry>,
}

impl EntryBatch {
    pub fn with_capacity(cap: usize) -> EntryBatch {
        EntryBatch {
            entries: Vec::with_capacity(cap),
        }
    }

    pub fn clear(&mut self) {
        self.entries.clear();
    }

    pub fn len(&self) -> usize {
        self.entries.len()
    }

    pub fn is_empty(&self) -> bool {
        self.entries.len() == 0
    }

    pub fn iter(&self) -> impl Iterator<Item = &TxnEntry> {
        self.entries.iter()
    }

    pub fn drain(&mut self) -> std::vec::Drain<'_, TxnEntry> {
        self.entries.drain(..)
    }
}

/// A Store that reads on fixtures.
pub struct FixtureStore {
    data: std::collections::BTreeMap<Key, Result<Vec<u8>>>,
}

impl Clone for FixtureStore {
    fn clone(&self) -> Self {
        let data = self
            .data
            .iter()
            .map(|(k, v)| {
                let owned_k = k.clone();
                let owned_v = match v {
                    Ok(v) => Ok(v.clone()),
                    Err(e) => Err(e.maybe_clone().unwrap()),
                };
                (owned_k, owned_v)
            })
            .collect();
        Self { data }
    }
}

impl FixtureStore {
    pub fn new(data: std::collections::BTreeMap<Key, Result<Vec<u8>>>) -> Self {
        FixtureStore { data }
    }
}

#[maybe_async::async_trait]
impl Store for FixtureStore {
    type Scanner = FixtureStoreScanner;

    #[maybe_async]
    async fn get(&self, key: &Key, _statistics: &mut Statistics) -> Result<Option<Vec<u8>>> {
        let r = self.data.get(key);
        match r {
            None => Ok(None),
            Some(Ok(v)) => Ok(Some(v.clone())),
            Some(Err(e)) => Err(e.maybe_clone().unwrap()),
        }
    }

    #[maybe_async]
    async fn incremental_get(&mut self, key: &Key) -> Result<Option<Vec<u8>>> {
        let mut s = Statistics::default();
        self.get(key, &mut s).await
    }

    #[inline]
    fn incremental_get_entry(
        &mut self,
        key: &Key,
        _load_commit_ts: bool,
    ) -> Result<Option<ValueEntry>> {
        Ok(self.incremental_get(key)?.map(ValueEntry::from_value))
    }

    #[inline]
    fn incremental_get_take_statistics(&mut self) -> Statistics {
        Statistics::default()
    }

    #[inline]
    fn incremental_get_statistics(&self) -> Statistics {
        Statistics::default()
    }

    #[inline]
    fn incremental_get_met_newer_ts_data(&self) -> NewerTsCheckState {
        NewerTsCheckState::Unknown
    }

    fn is_check_has_newer_ts_data(&self) -> bool {
        false
    }

    #[inline]
    async fn batch_get(
        &self,
        keys: &[Key],
        statistics: &mut Vec<Statistics>,
    ) -> Result<Vec<Result<Option<Vec<u8>>>>> {
        batch_get_with_reschedule(self, keys, statistics, 0).await
    }

    #[maybe_async]
    async fn scanner(
        &mut self,
        desc: bool,
        key_only: bool,
        _: bool,
        _: bool,
        lower_bound: Option<Key>,
        upper_bound: Option<Key>,
    ) -> Result<FixtureStoreScanner> {
        use std::ops::Bound;

        let lower = lower_bound.as_ref().map_or(Bound::Unbounded, |v| {
            if !desc {
                Bound::Included(v)
            } else {
                Bound::Excluded(v)
            }
        });
        let upper = upper_bound.as_ref().map_or(Bound::Unbounded, |v| {
            if desc {
                Bound::Included(v)
            } else {
                Bound::Excluded(v)
            }
        });

        let mut vec: Vec<_> = self
            .data
            .range((lower, upper))
            .map(|(k, v)| {
                let owned_k = k.clone();
                let owned_v = if key_only {
                    match v {
                        Ok(_v) => Ok(vec![]),
                        Err(e) => Err(e.maybe_clone().unwrap()),
                    }
                } else {
                    match v {
                        Ok(v) => Ok(v.clone()),
                        Err(e) => Err(e.maybe_clone().unwrap()),
                    }
                };
                (owned_k, owned_v)
            })
            .collect();

        if desc {
            vec.reverse();
        }

        Ok(FixtureStoreScanner {
            // TODO: Remove clone when GATs is available. See rust-lang/rfcs#1598.
            data: vec.into_iter(),
        })
    }
}

/// A Scanner that scans on fixtures.
pub struct FixtureStoreScanner {
    data: std::vec::IntoIter<(Key, Result<Vec<u8>>)>,
}

#[maybe_async::async_trait]
impl Scanner for FixtureStoreScanner {
    #[maybe_async]
    async fn next(&mut self) -> Result<Option<(Key, Vec<u8>)>> {
        let value = self.data.next();
        match value {
            None => Ok(None),
            Some((k, Ok(v))) => Ok(Some((k, v))),
            Some((_k, Err(e))) => Err(e),
        }
    }

    #[inline]
    fn next_entry(&mut self) -> Result<Option<(Key, ValueEntry)>> {
        Ok(self
            .next()?
            .map(|(key, value)| (key, ValueEntry::from_value(value))))
    }

    #[inline]
    fn is_snapshot_sync(&self) -> bool {
        true
    }

    #[inline]
    fn met_newer_ts_data(&self) -> NewerTsCheckState {
        NewerTsCheckState::Unknown
    }

    #[inline]
    fn take_statistics(&mut self) -> Statistics {
        Statistics::default()
    }

    #[inline]
    fn statistics(&self) -> Statistics {
        Statistics::default()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn gen_fixture_store() -> FixtureStore {
        use std::collections::BTreeMap;

        let mut data = BTreeMap::default();
        data.insert(Key::from_raw(b"abc"), Ok(b"foo".to_vec()));
        data.insert(Key::from_raw(b"ab"), Ok(b"bar".to_vec()));
        data.insert(Key::from_raw(b"abcd"), Ok(b"box".to_vec()));
        data.insert(Key::from_raw(b"b"), Ok(b"alpha".to_vec()));
        data.insert(Key::from_raw(b"bb"), Ok(b"alphaalpha".to_vec()));
        data.insert(
            Key::from_raw(b"bba"),
            Err(Error::from(ErrorInner::Mvcc(MvccError::from(
                MvccErrorInner::KeyIsLocked(kvproto::kvrpcpb::LockInfo::default()),
            )))),
        );
        data.insert(Key::from_raw(b"z"), Ok(b"beta".to_vec()));
        data.insert(Key::from_raw(b"ca"), Ok(b"hello".to_vec()));
        data.insert(
            Key::from_raw(b"zz"),
            Err(Error::from(ErrorInner::Mvcc(MvccError::from(
                txn_types::Error::from(txn_types::ErrorInner::BadFormatLock),
            )))),
        );

        FixtureStore::new(data)
    }

    #[test]
    fn test_fixture_get() {
        let store = gen_fixture_store();
        let mut statistics = Statistics::default();
        assert_eq!(
            store
                .get(&Key::from_raw(b"not exist"), &mut statistics)
                .unwrap(),
            None
        );
        assert_eq!(
            store.get(&Key::from_raw(b"c"), &mut statistics).unwrap(),
            None
        );
        assert_eq!(
            store.get(&Key::from_raw(b"ab"), &mut statistics).unwrap(),
            Some(b"bar".to_vec())
        );
        assert_eq!(
            store.get(&Key::from_raw(b"caa"), &mut statistics).unwrap(),
            None
        );
        assert_eq!(
            store.get(&Key::from_raw(b"ca"), &mut statistics).unwrap(),
            Some(b"hello".to_vec())
        );
        store
            .get(&Key::from_raw(b"bba"), &mut statistics)
            .unwrap_err();
        assert_eq!(
            store.get(&Key::from_raw(b"bbaa"), &mut statistics).unwrap(),
            None
        );
        assert_eq!(
            store.get(&Key::from_raw(b"abcd"), &mut statistics).unwrap(),
            Some(b"box".to_vec())
        );
        assert_eq!(
            store
                .get(&Key::from_raw(b"abcd\x00"), &mut statistics)
                .unwrap(),
            None
        );
        assert_eq!(
            store
                .get(&Key::from_raw(b"\x00abcd"), &mut statistics)
                .unwrap(),
            None
        );
        assert_eq!(
            store
                .get(&Key::from_raw(b"ab\x00cd"), &mut statistics)
                .unwrap(),
            None
        );
        assert_eq!(
            store.get(&Key::from_raw(b"ab"), &mut statistics).unwrap(),
            Some(b"bar".to_vec())
        );
        store
            .get(&Key::from_raw(b"zz"), &mut statistics)
            .unwrap_err();
        assert_eq!(
            store.get(&Key::from_raw(b"z"), &mut statistics).unwrap(),
            Some(b"beta".to_vec())
        );
    }

    #[test]
    fn test_fixture_scanner() {
        let mut store = gen_fixture_store();

        let mut scanner = store
            .scanner(false, false, false, false, None, None)
            .unwrap();
        assert_eq!(
            scanner.next().unwrap(),
            Some((Key::from_raw(b"ab"), b"bar".to_vec()))
        );
        assert_eq!(
            scanner.next().unwrap(),
            Some((Key::from_raw(b"abc"), b"foo".to_vec()))
        );
        assert_eq!(
            scanner.next().unwrap(),
            Some((Key::from_raw(b"abcd"), b"box".to_vec()))
        );
        assert_eq!(
            scanner.next().unwrap(),
            Some((Key::from_raw(b"b"), b"alpha".to_vec()))
        );
        assert_eq!(
            scanner.next().unwrap(),
            Some((Key::from_raw(b"bb"), b"alphaalpha".to_vec()))
        );
        scanner.next().unwrap_err();
        assert_eq!(
            scanner.next().unwrap(),
            Some((Key::from_raw(b"ca"), b"hello".to_vec()))
        );
        assert_eq!(
            scanner.next().unwrap(),
            Some((Key::from_raw(b"z"), b"beta".to_vec()))
        );
        scanner.next().unwrap_err();
        // note: mvcc impl does not guarantee to work any more after meeting a non lock
        // error
        assert_eq!(scanner.next().unwrap(), None);

        let mut scanner = store
            .scanner(true, false, false, false, None, None)
            .unwrap();
        scanner.next().unwrap_err();
        // note: mvcc impl does not guarantee to work any more after meeting a non lock
        // error
        assert_eq!(
            scanner.next().unwrap(),
            Some((Key::from_raw(b"z"), b"beta".to_vec()))
        );
        assert_eq!(
            scanner.next().unwrap(),
            Some((Key::from_raw(b"ca"), b"hello".to_vec()))
        );
        scanner.next().unwrap_err();
        assert_eq!(
            scanner.next().unwrap(),
            Some((Key::from_raw(b"bb"), b"alphaalpha".to_vec()))
        );
        assert_eq!(
            scanner.next().unwrap(),
            Some((Key::from_raw(b"b"), b"alpha".to_vec()))
        );
        assert_eq!(
            scanner.next().unwrap(),
            Some((Key::from_raw(b"abcd"), b"box".to_vec()))
        );
        assert_eq!(
            scanner.next().unwrap(),
            Some((Key::from_raw(b"abc"), b"foo".to_vec()))
        );
        assert_eq!(
            scanner.next().unwrap(),
            Some((Key::from_raw(b"ab"), b"bar".to_vec()))
        );
        assert_eq!(scanner.next().unwrap(), None);

        let mut scanner = store
            .scanner(false, true, false, false, None, None)
            .unwrap();
        assert_eq!(
            scanner.next().unwrap(),
            Some((Key::from_raw(b"ab"), vec![]))
        );
        assert_eq!(
            scanner.next().unwrap(),
            Some((Key::from_raw(b"abc"), vec![]))
        );
        assert_eq!(
            scanner.next().unwrap(),
            Some((Key::from_raw(b"abcd"), vec![]))
        );
        assert_eq!(scanner.next().unwrap(), Some((Key::from_raw(b"b"), vec![])));
        assert_eq!(
            scanner.next().unwrap(),
            Some((Key::from_raw(b"bb"), vec![]))
        );
        scanner.next().unwrap_err();
        assert_eq!(
            scanner.next().unwrap(),
            Some((Key::from_raw(b"ca"), vec![]))
        );
        assert_eq!(scanner.next().unwrap(), Some((Key::from_raw(b"z"), vec![])));
        scanner.next().unwrap_err();
        // note: mvcc impl does not guarantee to work any more after meeting a non lock
        // error
        assert_eq!(scanner.next().unwrap(), None);

        let mut scanner = store
            .scanner(
                false,
                true,
                false,
                false,
                Some(Key::from_raw(b"abc")),
                Some(Key::from_raw(b"abcd")),
            )
            .unwrap();
        assert_eq!(
            scanner.next().unwrap(),
            Some((Key::from_raw(b"abc"), vec![]))
        );
        assert_eq!(scanner.next().unwrap(), None);

        let mut scanner = store
            .scanner(
                false,
                true,
                false,
                false,
                Some(Key::from_raw(b"abc")),
                Some(Key::from_raw(b"bba")),
            )
            .unwrap();
        assert_eq!(
            scanner.next().unwrap(),
            Some((Key::from_raw(b"abc"), vec![]))
        );
        assert_eq!(
            scanner.next().unwrap(),
            Some((Key::from_raw(b"abcd"), vec![]))
        );
        assert_eq!(scanner.next().unwrap(), Some((Key::from_raw(b"b"), vec![])));
        assert_eq!(
            scanner.next().unwrap(),
            Some((Key::from_raw(b"bb"), vec![]))
        );
        assert_eq!(scanner.next().unwrap(), None);

        let mut scanner = store
            .scanner(
                false,
                true,
                false,
                false,
                Some(Key::from_raw(b"b")),
                Some(Key::from_raw(b"c")),
            )
            .unwrap();
        assert_eq!(scanner.next().unwrap(), Some((Key::from_raw(b"b"), vec![])));
        assert_eq!(
            scanner.next().unwrap(),
            Some((Key::from_raw(b"bb"), vec![]))
        );
        scanner.next().unwrap_err();
        assert_eq!(scanner.next().unwrap(), None);

        let mut scanner = store
            .scanner(
                false,
                true,
                false,
                false,
                Some(Key::from_raw(b"b")),
                Some(Key::from_raw(b"b")),
            )
            .unwrap();
        assert_eq!(scanner.next().unwrap(), None);

        let mut scanner = store
            .scanner(
                true,
                true,
                false,
                false,
                Some(Key::from_raw(b"abc")),
                Some(Key::from_raw(b"abcd")),
            )
            .unwrap();
        assert_eq!(
            scanner.next().unwrap(),
            Some((Key::from_raw(b"abcd"), vec![]))
        );
        assert_eq!(scanner.next().unwrap(), None);

        let mut scanner = store
            .scanner(
                true,
                true,
                false,
                false,
                Some(Key::from_raw(b"abc")),
                Some(Key::from_raw(b"bba")),
            )
            .unwrap();
        scanner.next().unwrap_err();
        assert_eq!(
            scanner.next().unwrap(),
            Some((Key::from_raw(b"bb"), vec![]))
        );
        assert_eq!(scanner.next().unwrap(), Some((Key::from_raw(b"b"), vec![])));
        assert_eq!(
            scanner.next().unwrap(),
            Some((Key::from_raw(b"abcd"), vec![]))
        );
        assert_eq!(scanner.next().unwrap(), None);
    }

    #[test]
    fn test_txn_entry_size_preserves_delta_scan_accounting() {
        use txn_types::{LockType, Write, WriteType};

        let key = Key::from_raw(b"key\0");
        for len in [
            0,
            127,
            128,
            SHORT_VALUE_MAX_LEN - 1,
            SHORT_VALUE_MAX_LEN,
            SHORT_VALUE_MAX_LEN + 1,
            16384,
        ] {
            let value = vec![b'v'; len];
            for ts in [0, 127, 128, 16383, 16384, u64::MAX] {
                for old_value in [OldValue::None, OldValue::value(vec![0; 10])] {
                    // Reproduce the former CF records only to check byte accounting.
                    let write = Write::new(
                        if value.is_empty() {
                            WriteType::Delete
                        } else {
                            WriteType::Put
                        },
                        ts.into(),
                        if len < SHORT_VALUE_MAX_LEN {
                            Some(value.clone())
                        } else {
                            None
                        },
                    );
                    let default_size = if len < SHORT_VALUE_MAX_LEN {
                        0
                    } else {
                        key.len() + 8 + len
                    };
                    let expected = key.len()
                        + 8
                        + write.as_ref().to_bytes().len()
                        + default_size
                        + old_value.value_size();
                    let commit = TxnEntry::Commit {
                        key: key.clone(),
                        start_ts: ts.into(),
                        commit_ts: TimeStamp::max(),
                        value: value.clone(),
                        old_value: old_value.clone(),
                    };
                    assert_eq!(commit.key(), &key);
                    assert_eq!(commit.size(), expected);
                    assert_eq!(
                        commit.into_kvpair().unwrap(),
                        (b"key\0".to_vec(), value.clone())
                    );

                    for short_value in [None, Some(value.clone())] {
                        let lock = Lock::new(
                            if short_value.is_none() {
                                LockType::Delete
                            } else {
                                LockType::Put
                            },
                            b"primary".to_vec(),
                            ts.into(),
                            3000,
                            short_value,
                            TimeStamp::zero(),
                            0,
                            TimeStamp::zero(),
                        )
                        .set_txn_source(128);
                        let prewrite = TxnEntry::Prewrite {
                            key: key.clone(),
                            lock: Box::new(lock.clone()),
                            old_value: old_value.clone(),
                        };
                        let mut legacy_lock = lock;
                        let default_size = if len > SHORT_VALUE_MAX_LEN {
                            legacy_lock
                                .short_value
                                .take()
                                .map_or(0, |v| key.len() + 8 + v.len())
                        } else {
                            0
                        };
                        let expected = key.len()
                            + legacy_lock.to_bytes().len()
                            + default_size
                            + old_value.value_size();
                        assert_eq!(prewrite.key(), &key);
                        assert_eq!(prewrite.size(), expected);
                    }
                }
            }
        }
    }
}

#[cfg(test)]
mod benches {
    use std::collections::BTreeMap;

    use rand::RngCore;

    use super::*;
    use crate::test;

    fn gen_payload(n: usize) -> Vec<u8> {
        let mut data = vec![0; n];
        rand::thread_rng().fill_bytes(&mut data);
        data
    }

    #[bench]
    fn bench_fixture_get(b: &mut test::Bencher) {
        let user_key = gen_payload(64);
        let mut data = BTreeMap::default();
        for i in 0..100 {
            let mut key = user_key.clone();
            key.push(i);
            data.insert(Key::from_raw(&key), Ok(gen_payload(100)));
        }
        let store = FixtureStore::new(data);
        let mut query_user_key = user_key;
        query_user_key.push(10);
        let query_key = Key::from_raw(&query_user_key);
        b.iter(|| {
            let store = test::black_box(&store);
            let mut statistics = Statistics::default();
            let value = store
                .get(test::black_box(&query_key), &mut statistics)
                .unwrap();
            test::black_box(value);
        })
    }

    #[bench]
    fn bench_fixture_batch_get(b: &mut test::Bencher) {
        let mut batch_get_keys = vec![];
        let mut data = BTreeMap::default();
        for _ in 0..100 {
            let user_key = gen_payload(64);
            let key = Key::from_raw(&user_key);
            batch_get_keys.push(key.clone());
            data.insert(key, Ok(gen_payload(100)));
        }
        let store = FixtureStore::new(data);
        b.iter(|| {
            let store = test::black_box(&store);
            let mut statistics = Vec::default();
            let value = futures::executor::block_on(
                store.batch_get(test::black_box(&batch_get_keys), &mut statistics),
            );
            test::black_box(value.unwrap());
        })
    }

    #[bench]
    fn bench_fixture_scanner(b: &mut test::Bencher) {
        let mut data = BTreeMap::default();
        for _ in 0..2000 {
            let user_key = gen_payload(64);
            data.insert(Key::from_raw(&user_key), Ok(gen_payload(100)));
        }
        let mut store = FixtureStore::new(data);
        b.iter(|| {
            let store = test::black_box(&mut store);
            let scanner = store
                .scanner(
                    test::black_box(true),
                    test::black_box(false),
                    test::black_box(false),
                    test::black_box(false),
                    test::black_box(None),
                    test::black_box(None),
                )
                .unwrap();
            test::black_box(scanner);
        })
    }

    #[bench]
    fn bench_fixture_scanner_next(b: &mut test::Bencher) {
        let mut data = BTreeMap::default();
        for _ in 0..2000 {
            let user_key = gen_payload(64);
            data.insert(Key::from_raw(&user_key), Ok(gen_payload(100)));
        }
        let mut store = FixtureStore::new(data);
        b.iter(|| {
            let store = test::black_box(&mut store);
            let mut scanner = store
                .scanner(
                    test::black_box(true),
                    test::black_box(false),
                    test::black_box(false),
                    test::black_box(false),
                    test::black_box(None),
                    test::black_box(None),
                )
                .unwrap();
            for _ in 0..1000 {
                let v = scanner.next().unwrap();
                test::black_box(v);
            }
        })
    }

    #[bench]
    fn bench_fixture_scanner_scan(b: &mut test::Bencher) {
        let mut data = BTreeMap::default();
        for _ in 0..2000 {
            let user_key = gen_payload(64);
            data.insert(Key::from_raw(&user_key), Ok(gen_payload(100)));
        }
        let mut store = FixtureStore::new(data);
        b.iter(|| {
            let store = test::black_box(&mut store);
            let mut scanner = store
                .scanner(
                    test::black_box(true),
                    test::black_box(false),
                    test::black_box(false),
                    test::black_box(false),
                    test::black_box(None),
                    test::black_box(None),
                )
                .unwrap();
            test::black_box(futures::executor::block_on(scanner.scan(1000, 0)).unwrap());
        })
    }
}
