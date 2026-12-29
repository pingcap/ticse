// Copyright 2018 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2022 PingCAP, Inc.

#[cfg(any(test, feature = "testexport"))]
use std::sync::OnceLock;
use std::{
    collections::{
        BTreeMap,
        Bound::{self, Excluded, Included, Unbounded},
    },
    default::Default,
    fmt::{self, Debug, Display, Formatter},
    ops::RangeBounds,
    sync::{
        Arc, RwLock,
        atomic::{AtomicBool, Ordering},
    },
};

use collections::HashMap;
use engine_traits::{CF_DEFAULT, CF_LOCK, CF_WRITE, CfName, IterOptions};
use futures::{Future, Stream, stream};
use kvproto::kvrpcpb::{ApiVersion, Context};
#[cfg(any(test, feature = "testexport"))]
use txn_types::LockType;
use txn_types::{Key, TimeStamp, Value, WriteRef, WriteType};

use super::SnapContext;
use crate::{
    DummySnapshotExt, Engine, Error as EngineError, ErrorInner as EngineErrorInner, Modify,
    OnAppliedCb, Result as EngineResult, Snapshot, TrackerToken, WriteData, WriteEvent,
    assert_unversioned_key,
};

type Tree = BTreeMap<Key, Value>;
type VersionTree = BTreeMap<Key, BTreeMap<TimeStamp, Value>>;

/// Ordinary KV entries and MVCC versions share one CF lock. Snapshots share
/// immutable maps; a later write copies only the map it changes.
#[derive(Clone, Default)]
struct CfContents {
    data: Arc<Tree>,
    versions: Arc<VersionTree>,
}

impl CfContents {
    fn get_version(&self, key: &Key, ts: TimeStamp) -> Option<&Value> {
        self.versions.get(key)?.get(&ts)
    }

    fn delete_version(&mut self, key: &Key, ts: TimeStamp) {
        let versions = Arc::make_mut(&mut self.versions);
        if let Some(values) = versions.get_mut(key) {
            values.remove(&ts);
            if values.is_empty() {
                versions.remove(key);
            }
        }
    }

    /// Materializes timestamp suffixes only for the legacy generic iterator.
    /// Ordinary KV iteration shares the immutable map without copying it.
    fn encoded_entries(&self) -> Arc<Tree> {
        if self.versions.is_empty() {
            return self.data.clone();
        }
        let mut entries = (*self.data).clone();
        for (key, versions) in self.versions.iter() {
            for (&ts, value) in versions {
                entries.insert(key.clone().append_ts(ts), value.clone());
            }
        }
        Arc::new(entries)
    }

    fn delete_range(&mut self, start: &Key, end: &Key) {
        assert!(start <= end, "invalid delete range");
        Arc::make_mut(&mut self.data).retain(|key, _| key < start || key >= end);
        Arc::make_mut(&mut self.versions).retain(|key, versions| {
            versions.retain(|ts, _| {
                // Compare the legacy wire representation without allocating a
                // timestamped Key for every version in the range.
                let encoded = || {
                    key.as_encoded()
                        .iter()
                        .copied()
                        .chain((!ts.into_inner()).to_be_bytes())
                };
                encoded().cmp(start.as_encoded().iter().copied()).is_lt()
                    || !encoded().cmp(end.as_encoded().iter().copied()).is_lt()
            });
            !versions.is_empty()
        });
    }
}

/// The `BTreeEngine` is an in-memory engine used by logic tests and benchmarks.
/// It deliberately provides no persistence or physical-SST behavior.
#[derive(Clone)]
pub struct BTreeEngine {
    cf_names: Vec<CfName>,
    cf_contents: Vec<Arc<RwLock<CfContents>>>,
    raft_extension: crate::FakeExtension,
    not_leader: Arc<AtomicBool>,
    api_version: ApiVersion,
}

impl BTreeEngine {
    pub fn new(cfs: &[CfName]) -> Self {
        Self::new_with_api_version(cfs, ApiVersion::V1)
    }

    /// Creates an in-memory engine whose projected kvengine snapshot uses the
    /// requested API key layout.
    pub fn new_with_api_version(cfs: &[CfName], api_version: ApiVersion) -> Self {
        let mut cf_names = vec![];
        let mut cf_contents = vec![];

        // create default cf if missing
        if !cfs.contains(&CF_DEFAULT) {
            cf_names.push(CF_DEFAULT);
            cf_contents.push(Arc::new(RwLock::new(CfContents::default())))
        }

        for cf in cfs.iter() {
            cf_names.push(*cf);
            cf_contents.push(Arc::new(RwLock::new(CfContents::default())))
        }

        Self {
            cf_names,
            cf_contents,
            raft_extension: crate::FakeExtension,
            not_leader: Arc::new(AtomicBool::new(false)),
            api_version,
        }
    }

    /// Inserts unversioned fixture data directly into a test CF.
    /// Transactional writes must use `Engine::write` with explicit
    /// modifications.
    pub fn put_unversioned(&self, cf: CfName, key: Key, value: Value) {
        assert_unversioned_key(&key);
        let tree = self.get_cf(cf);
        let mut contents = tree.write().unwrap();
        Arc::make_mut(&mut contents.data).insert(key, value);
    }

    /// Deletes unversioned fixture data without changing any MVCC versions.
    pub fn delete_unversioned(&self, cf: CfName, key: &Key) {
        assert_unversioned_key(key);
        let tree = self.get_cf(cf);
        let mut contents = tree.write().unwrap();
        Arc::make_mut(&mut contents.data).remove(key);
    }

    fn get_cf(&self, cf: CfName) -> Arc<RwLock<CfContents>> {
        let index = self
            .cf_names
            .iter()
            .position(|&c| c == cf)
            .expect("CF not exist!");
        self.cf_contents[index].clone()
    }

    /// Makes subsequent request prechecks return a not-leader error. This is a
    /// lightweight error-injection hook used by request-routing tests.
    pub fn trigger_not_leader(&self) {
        self.not_leader.store(true, Ordering::SeqCst);
    }

    fn not_leader_error(&self) -> EngineError {
        let mut error = kvproto::errorpb::Error::default();
        error.mut_not_leader().set_region_id(100);
        EngineError::from(EngineErrorInner::Request(error))
    }
}

impl Default for BTreeEngine {
    fn default() -> Self {
        let cfs = &[CF_WRITE, CF_DEFAULT, CF_LOCK];
        Self::new(cfs)
    }
}

impl Engine for BTreeEngine {
    type Snap = BTreeEngineSnapshot;
    type Local = BTreeEngine;

    fn kv_engine(&self) -> Option<BTreeEngine> {
        Some(self.clone())
    }

    type RaftExtension = crate::FakeExtension;

    fn raft_extension(&self) -> &Self::RaftExtension {
        &self.raft_extension
    }

    fn modify_on_kv_engine(&self, region_modifies: HashMap<u64, Vec<Modify>>) -> EngineResult<()> {
        write_modifies(self, region_modifies.into_values().flatten().collect())
    }

    fn precheck_write_with_ctx(&self, _ctx: &Context) -> EngineResult<()> {
        if !self.not_leader.load(Ordering::SeqCst) {
            return Ok(());
        }
        Err(self.not_leader_error())
    }

    type WriteRes = impl Stream<Item = WriteEvent> + Send;
    fn async_write(
        &self,
        _ctx: &Context,
        batch: WriteData,
        subscribed: u8,
        on_applied: Option<OnAppliedCb>,
        _tracker: Option<TrackerToken>,
    ) -> Self::WriteRes {
        let is_empty = batch.modifies.is_empty();
        let mut result = if is_empty {
            Err(EngineError::from(EngineErrorInner::EmptyRequest))
        } else {
            write_modifies(self, batch.modifies)
        };
        if let Some(callback) = on_applied {
            callback(&mut result);
        }

        let mut events = Vec::with_capacity(WriteEvent::event_capacity(subscribed));
        if !is_empty && WriteEvent::subscribed_proposed(subscribed) {
            events.push(WriteEvent::Proposed);
        }
        if !is_empty && WriteEvent::subscribed_committed(subscribed) {
            events.push(WriteEvent::Committed);
        }
        events.push(WriteEvent::Finished(result));
        stream::iter(events)
    }

    type SnapshotRes = impl Future<Output = EngineResult<Self::Snap>> + Send;
    fn async_snapshot(&mut self, _ctx: SnapContext<'_>) -> Self::SnapshotRes {
        let result = if self.not_leader.load(Ordering::SeqCst) {
            Err(self.not_leader_error())
        } else {
            Ok(BTreeEngineSnapshot::new(self))
        };
        futures::future::ready(result)
    }
}

impl Display for BTreeEngine {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        write!(f, "BTreeEngine",)
    }
}

impl Debug for BTreeEngine {
    // TODO: Provide more debug info.
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        write!(f, "BTreeEngine",)
    }
}

/// Iterates over the encoded entries of an in-memory test snapshot.
pub struct BTreeEngineIterator {
    tree: Arc<Tree>,
    cur_key: Option<Key>,
    cur_value: Option<Value>,
    valid: bool,
    bounds: (Bound<Key>, Bound<Key>),
}

impl BTreeEngineIterator {
    fn new(tree: Arc<Tree>, iter_opt: IterOptions) -> BTreeEngineIterator {
        let lower_bound = match iter_opt.lower_bound() {
            None => Unbounded,
            Some(key) => Included(Key::from_raw(key)),
        };

        let upper_bound = match iter_opt.upper_bound() {
            None => Unbounded,
            Some(key) => Excluded(Key::from_raw(key)),
        };
        let bounds = (lower_bound, upper_bound);
        Self {
            tree,
            cur_key: None,
            cur_value: None,
            valid: false,
            bounds,
        }
    }

    /// In general, there are 2 endpoints in a range, the left one and the right
    /// one. This method will seek to the left one if left is `true`, else seek
    /// to the right one. Returns true when the endpoint is valid, which means
    /// the endpoint exist and in `self.bounds`.
    fn seek_to_range_endpoint(&mut self, range: (Bound<Key>, Bound<Key>), left: bool) -> bool {
        let mut range = self.tree.range(range);
        let item = if left {
            range.next() // move to the left endpoint
        } else {
            range.next_back() // move to the right endpoint
        };
        match item {
            Some((k, v)) if self.bounds.contains(k) => {
                self.cur_key = Some(k.clone());
                self.cur_value = Some(v.clone());
                self.valid = true;
            }
            _ => {
                self.valid = false;
            }
        }
        self.valid().unwrap()
    }

    pub fn next(&mut self) -> EngineResult<bool> {
        let range = (Excluded(self.cur_key.clone().unwrap()), Unbounded);
        Ok(self.seek_to_range_endpoint(range, true))
    }

    pub fn prev(&mut self) -> EngineResult<bool> {
        let range = (Unbounded, Excluded(self.cur_key.clone().unwrap()));
        Ok(self.seek_to_range_endpoint(range, false))
    }

    pub fn seek(&mut self, key: &Key) -> EngineResult<bool> {
        let range = (Included(key.clone()), Unbounded);
        Ok(self.seek_to_range_endpoint(range, true))
    }

    pub fn seek_for_prev(&mut self, key: &Key) -> EngineResult<bool> {
        let range = (Unbounded, Included(key.clone()));
        Ok(self.seek_to_range_endpoint(range, false))
    }

    pub fn seek_to_first(&mut self) -> EngineResult<bool> {
        let range = (self.bounds.0.clone(), self.bounds.1.clone());
        Ok(self.seek_to_range_endpoint(range, true))
    }

    pub fn seek_to_last(&mut self) -> EngineResult<bool> {
        let range = (self.bounds.0.clone(), self.bounds.1.clone());
        Ok(self.seek_to_range_endpoint(range, false))
    }

    #[inline]
    pub fn valid(&self) -> EngineResult<bool> {
        Ok(self.valid)
    }

    pub fn key(&self) -> &[u8] {
        assert!(self.valid().unwrap());
        self.cur_key.as_ref().unwrap().as_encoded()
    }

    pub fn value(&self) -> &[u8] {
        assert!(self.valid().unwrap());
        self.cur_value.as_ref().unwrap().as_slice()
    }
}

impl Snapshot for BTreeEngineSnapshot {
    type Ext<'a> = DummySnapshotExt;

    fn ext(&self) -> DummySnapshotExt {
        DummySnapshotExt
    }

    #[cfg(any(test, feature = "testexport"))]
    fn get_kvengine_snap(&self) -> Option<&kvengine::SnapAccess> {
        Some(&self.kvengine.get_or_init(|| self.build_kvengine()).snap)
    }
}

#[derive(Debug, Clone)]
pub struct BTreeEngineSnapshot {
    inner_engine: Arc<BTreeEngine>,
    #[cfg(any(test, feature = "testexport"))]
    kvengine: Arc<OnceLock<KvEngineBacking>>,
}

#[cfg(any(test, feature = "testexport"))]
struct KvEngineBacking {
    // Fields are dropped in declaration order. Keep the snapshot before its
    // owning engine so no snapshot outlives the engine during teardown.
    snap: kvengine::SnapAccess,
    _engine: kvengine::test_engine::TestEngine,
}

#[cfg(any(test, feature = "testexport"))]
impl Debug for KvEngineBacking {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        f.debug_struct("KvEngineBacking").finish_non_exhaustive()
    }
}

impl BTreeEngineSnapshot {
    pub fn new(engine: &BTreeEngine) -> Self {
        // Writes acquire every CF lock before changing any of them. Reading the
        // locks in the same order therefore produces one cross-CF point-in-time
        // view rather than a collection affected by later writes.
        let trees = engine
            .cf_contents
            .iter()
            .map(|tree| tree.read().unwrap())
            .collect::<Vec<_>>();
        let cf_contents = trees
            .iter()
            .map(|tree| Arc::new(RwLock::new((*tree).clone())))
            .collect();
        Self {
            inner_engine: Arc::new(BTreeEngine {
                cf_names: engine.cf_names.clone(),
                cf_contents,
                raft_extension: crate::FakeExtension,
                not_leader: engine.not_leader.clone(),
                api_version: engine.api_version,
            }),
            #[cfg(any(test, feature = "testexport"))]
            kvengine: Arc::new(OnceLock::new()),
        }
    }

    /// Reads an unversioned entry from the default test column family.
    pub fn get(&self, key: &Key) -> EngineResult<Option<Value>> {
        self.get_cf(CF_DEFAULT, key)
    }

    /// Reads an unversioned entry from a test column family.
    pub fn get_cf(&self, cf: CfName, key: &Key) -> EngineResult<Option<Value>> {
        let tree_cf = self.inner_engine.get_cf(cf);
        let tree = tree_cf.read().unwrap();
        Ok(tree.data.get(key).cloned())
    }

    /// Iterates over the encoded keys used by the BTree tests.
    #[inline]
    pub(crate) fn iter(
        &self,
        cf: CfName,
        iter_opt: IterOptions,
    ) -> EngineResult<BTreeEngineIterator> {
        let tree = self.inner_engine.get_cf(cf);
        let entries = tree.read().unwrap().encoded_entries();
        Ok(BTreeEngineIterator::new(entries, iter_opt))
    }

    /// Returns the exact stored MVCC record, including rollback and lock
    /// writes. The key has no timestamp suffix; this does not perform
    /// visibility checks.
    pub fn get_version(&self, cf: CfName, key: &Key, ts: TimeStamp) -> Option<Value> {
        self.inner_engine
            .get_cf(cf)
            .read()
            .unwrap()
            .get_version(key, ts)
            .cloned()
    }

    /// Projects the generic test state into the current production MVCC
    /// layout. Most BTree tests never call this: it is built lazily only for
    /// code paths which explicitly request a `kvengine::SnapAccess`.
    #[cfg(any(test, feature = "testexport"))]
    fn build_kvengine(&self) -> KvEngineBacking {
        use kvengine::{
            EXTRA_CF, LOCK_CF, UserMeta, WRITE_CF, WriteBatch,
            test_engine::{ApplyTask, new_test_engine, new_test_engine_api_v2},
        };

        let (engine, apply_tx) = match self.inner_engine.api_version {
            ApiVersion::V1 | ApiVersion::V1ttl => new_test_engine(),
            ApiVersion::V2 => new_test_engine_api_v2(),
            ApiVersion::V3 => {
                unreachable!("API V3 is not supported on the cloud-engine branch")
            }
        };
        let mut batch = WriteBatch::default();
        batch.reset(1);

        let default_cf = self.inner_engine.get_cf(CF_DEFAULT);
        let default_values = default_cf.read().unwrap();

        for (key, value) in self
            .inner_engine
            .get_cf(CF_LOCK)
            .read()
            .unwrap()
            .data
            .iter()
        {
            let raw_key = key.to_raw().unwrap();
            let value = match txn_types::parse_lock(value).unwrap() {
                tikv_util::Either::Left(mut lock) => {
                    if lock.lock_type == LockType::Put && lock.short_value.is_none() {
                        lock.short_value = default_values.get_version(key, lock.ts).cloned();
                    }
                    lock.to_bytes()
                }
                tikv_util::Either::Right(shared_locks) => shared_locks.to_bytes(),
            };
            batch.put(LOCK_CF, &raw_key, &value, 0, &[], 0);
        }

        // kvengine memtables append newer versions, so replay each logical key
        // in ascending timestamp order to retain its complete history.
        let write_cf = self.inner_engine.get_cf(CF_WRITE);
        let writes = write_cf.read().unwrap();
        for (key, versions) in writes.versions.iter() {
            let raw_key = key.to_raw().unwrap();
            for (&commit_ts, value) in versions {
                let commit_ts = commit_ts.into_inner();
                let write = WriteRef::parse(value).unwrap();
                let start_ts = write.start_ts.into_inner();
                let user_meta = UserMeta::new(start_ts, commit_ts).to_array();
                match write.write_type {
                    WriteType::Put => {
                        let value = write.short_value.map_or_else(
                            || {
                                default_values
                                    .get_version(key, start_ts.into())
                                    .cloned()
                                    .expect("put write must have a value")
                            },
                            <[u8]>::to_vec,
                        );
                        batch.put(WRITE_CF, &raw_key, &value, 0, &user_meta, commit_ts);
                    }
                    WriteType::Delete => {
                        batch.put(WRITE_CF, &raw_key, &[], 0, &user_meta, commit_ts);
                    }
                    WriteType::Lock => {
                        let extra_key = kvengine::encode_extra_txn_status_key(&raw_key, start_ts);
                        batch.put(EXTRA_CF, &extra_key, &[0], 0, &user_meta, commit_ts);
                    }
                    WriteType::Rollback => {
                        let extra_key = kvengine::encode_extra_txn_status_key(&raw_key, start_ts);
                        let rollback_meta = UserMeta::new(start_ts, 0).to_array();
                        batch.put(EXTRA_CF, &extra_key, &[0], 0, &rollback_meta, start_ts);
                    }
                }
            }
        }

        let (result_tx, result_rx) = tikv_util::mpsc::bounded(1);
        apply_tx.send(ApplyTask::new_wb(batch, result_tx)).unwrap();
        result_rx.recv().unwrap().unwrap();
        let snap = engine.get_shard(1).unwrap().new_snap_access();
        KvEngineBacking {
            snap,
            _engine: engine,
        }
    }
}

fn write_modifies(engine: &BTreeEngine, modifies: Vec<Modify>) -> EngineResult<()> {
    // Validate the entire batch before locking or mutating any CF.
    for modify in &modifies {
        modify.assert_valid();
    }
    // Acquire every CF in a stable order before applying anything. Readers can
    // therefore observe either the old batch or the new batch, never a partial
    // cross-CF write.
    let mut trees = engine
        .cf_contents
        .iter()
        .map(|tree| tree.write().unwrap())
        .collect::<Vec<_>>();

    let cf_index = |cf: CfName| {
        engine
            .cf_names
            .iter()
            .position(|name| *name == cf)
            .unwrap_or_else(|| panic!("CF {} does not exist", cf))
    };

    for modify in modifies {
        match modify {
            Modify::DeleteLock(k) => {
                Arc::make_mut(&mut trees[cf_index(CF_LOCK)].data).remove(&k);
            }
            Modify::PutLock(k, v) => {
                Arc::make_mut(&mut trees[cf_index(CF_LOCK)].data).insert(k, v);
            }
            Modify::DeleteVersion(cf, key, ts) => {
                trees[cf_index(cf)].delete_version(&key, ts);
            }
            Modify::PutVersion(cf, k, ts, mut v) => {
                // The production commit log consumes the lock while applying
                // the commit. Preserve its inline value in this generic test
                // representation before the following lock deletion removes
                // the only other copy.
                if cf == CF_WRITE {
                    if let Ok(write) = WriteRef::parse(&v) {
                        if write.write_type == WriteType::Put && write.short_value.is_none() {
                            if let Some(lock_value) = trees[cf_index(CF_LOCK)].data.get(&k) {
                                if let tikv_util::Either::Left(lock) =
                                    txn_types::parse_lock(lock_value).unwrap()
                                {
                                    if let Some(short_value) = lock.short_value {
                                        let mut write = write.to_owned();
                                        write.short_value = Some(short_value);
                                        v = write.as_ref().to_bytes();
                                    }
                                }
                            }
                        }
                    }
                }
                Arc::make_mut(&mut trees[cf_index(cf)].versions)
                    .entry(k)
                    .or_default()
                    .insert(ts, v);
            }
            Modify::PessimisticLock(k, lock) => {
                let v = lock.into_lock().to_bytes();
                Arc::make_mut(&mut trees[cf_index(CF_LOCK)].data).insert(k, v);
            }
            Modify::DeleteRange(cf, start_key, end_key, notify_only) => {
                if notify_only {
                    continue;
                }
                trees[cf_index(cf)].delete_range(&start_key, &end_key);
            }
        };
    }
    Ok(())
}

#[cfg(test)]
pub mod tests {
    use engine_traits::{ALL_CFS, IterOptions};
    use txn_types::Write;

    use super::{
        super::{CfStatistics, TEST_ENGINE_CFS, tests::*},
        *,
    };
    use crate::cursor::{Cursor, ScanMode};

    #[test]
    fn test_btree_engine() {
        let mut engine = BTreeEngine::new(TEST_ENGINE_CFS);
        test_base_curd_options(&mut engine)
    }

    #[test]
    fn test_linear_of_btree_engine() {
        let mut engine = BTreeEngine::default();
        test_linear(&mut engine);
    }

    #[test]
    fn test_statistic_of_btree_engine() {
        let mut engine = BTreeEngine::default();
        test_cfs_statistics(&mut engine);
    }

    #[test]
    fn test_bounds_of_btree_engine() {
        let mut engine = BTreeEngine::default();
        let test_data = vec![
            (b"a1".to_vec(), b"v1".to_vec()),
            (b"a3".to_vec(), b"v3".to_vec()),
            (b"a5".to_vec(), b"v5".to_vec()),
            (b"a7".to_vec(), b"v7".to_vec()),
        ];
        for (k, v) in &test_data {
            must_put(&engine, k.as_slice(), v.as_slice());
        }
        let snap = engine.snapshot(Default::default()).unwrap();
        let mut statistics = CfStatistics::default();

        // lower bound > upper bound, seek() returns false.
        let mut iter_op = IterOptions::default();
        iter_op.set_lower_bound(b"a7", 0);
        iter_op.set_upper_bound(b"a3", 0);
        let mut cursor = Cursor::new(
            snap.iter(CF_DEFAULT, iter_op).unwrap(),
            ScanMode::Forward,
            false,
        );
        assert!(!cursor.seek(&Key::from_raw(b"a5"), &mut statistics).unwrap());

        let mut iter_op = IterOptions::default();
        iter_op.set_lower_bound(b"a3", 0);
        iter_op.set_upper_bound(b"a7", 0);
        let mut cursor = Cursor::new(
            snap.iter(CF_DEFAULT, iter_op).unwrap(),
            ScanMode::Forward,
            false,
        );

        assert!(cursor.seek(&Key::from_raw(b"a5"), &mut statistics).unwrap());
        assert!(!cursor.seek(&Key::from_raw(b"a8"), &mut statistics).unwrap());
        assert!(!cursor.seek(&Key::from_raw(b"a0"), &mut statistics).unwrap());

        assert!(cursor.seek_to_last(&mut statistics));

        let mut ret = vec![];
        loop {
            ret.push((
                Key::from_encoded(cursor.key(&mut statistics).to_vec())
                    .to_raw()
                    .unwrap(),
                cursor.value(&mut statistics).to_vec(),
            ));

            if !cursor.prev(&mut statistics) {
                break;
            }
        }
        ret.sort();
        assert_eq!(ret, test_data[1..3].to_vec());
    }

    #[test]
    fn test_iterator() {
        let engine = BTreeEngine::default();
        let test_data = vec![
            (b"a1".to_vec(), b"v1".to_vec()),
            (b"a3".to_vec(), b"v3".to_vec()),
            (b"a5".to_vec(), b"v5".to_vec()),
            (b"a7".to_vec(), b"v7".to_vec()),
        ];
        for (k, v) in &test_data {
            must_put(&engine, k.as_slice(), v.as_slice());
        }

        let iter_op = IterOptions::default();
        let tree = engine.get_cf(CF_DEFAULT).read().unwrap().encoded_entries();
        let mut iter = BTreeEngineIterator::new(tree, iter_op);
        assert!(!iter.valid().unwrap());

        assert!(iter.seek_to_first().unwrap());
        assert_eq!(iter.key(), Key::from_raw(b"a1").as_encoded().as_slice());
        assert!(!iter.prev().unwrap());
        assert!(iter.next().unwrap());
        assert_eq!(iter.key(), Key::from_raw(b"a3").as_encoded().as_slice());

        assert!(iter.seek(&Key::from_raw(b"a1")).unwrap());
        assert_eq!(iter.key(), Key::from_raw(b"a1").as_encoded().as_slice());

        assert!(iter.seek_to_last().unwrap());
        assert_eq!(iter.key(), Key::from_raw(b"a7").as_encoded().as_slice());
        assert!(!iter.next().unwrap());
        assert!(iter.prev().unwrap());
        assert_eq!(iter.key(), Key::from_raw(b"a5").as_encoded().as_slice());

        assert!(iter.seek(&Key::from_raw(b"a7")).unwrap());
        assert_eq!(iter.key(), Key::from_raw(b"a7").as_encoded().as_slice());

        assert!(!iter.seek_for_prev(&Key::from_raw(b"a0")).unwrap());

        assert!(iter.seek_for_prev(&Key::from_raw(b"a1")).unwrap());
        assert_eq!(iter.key(), Key::from_raw(b"a1").as_encoded().as_slice());

        assert!(iter.seek_for_prev(&Key::from_raw(b"a8")).unwrap());
        assert_eq!(iter.key(), Key::from_raw(b"a7").as_encoded().as_slice());
    }

    #[test]
    fn test_get_not_exist_cf() {
        let engine = BTreeEngine::new(&[]);
        ::panic_hook::recover_safe(|| {
            engine.get_cf("not_exist_cf");
        })
        .unwrap_err();
    }

    #[test]
    fn test_projected_kvengine_uses_api_key_layout() {
        fn check(api_version: ApiVersion, raw_key: &[u8]) {
            let mut engine = BTreeEngine::new_with_api_version(ALL_CFS, api_version);
            let commit_ts = 2.into();
            let value = b"value".to_vec();
            write_modifies(
                &engine,
                vec![Modify::PutVersion(
                    CF_WRITE,
                    Key::from_raw(raw_key),
                    commit_ts,
                    Write::new(WriteType::Put, 1.into(), Some(value.clone()))
                        .as_ref()
                        .to_bytes(),
                )],
            )
            .unwrap();

            let snapshot = engine.snapshot(Default::default()).unwrap();
            let item = snapshot
                .get_kvengine_snap()
                .unwrap()
                .core
                .get(kvengine::WRITE_CF, raw_key, commit_ts.into_inner())
                .unwrap();
            assert_eq!(item.get_value(), value);
        }

        check(ApiVersion::V1, b"key");
        check(ApiVersion::V1ttl, b"key");

        let mut api_v2_key = vec![b'x', 0, 0, 1];
        api_v2_key.extend_from_slice(b"key");
        check(ApiVersion::V2, &api_v2_key);
    }

    fn versioned_put(raw_key: &[u8], ts: u64, value: &[u8]) -> Modify {
        Modify::PutVersion(
            CF_WRITE,
            Key::from_raw(raw_key),
            ts.into(),
            Write::new(
                WriteType::Put,
                ts.saturating_sub(1).into(),
                Some(value.to_vec()),
            )
            .as_ref()
            .to_bytes(),
        )
    }

    #[test]
    fn test_invalid_modification_rejects_entire_batch() {
        let mut engine = BTreeEngine::default();
        let key = Key::from_raw(b"key");
        let valid = Modify::PutLock(key.clone(), b"value".to_vec());
        let encoded = key.clone().append_ts(42.into());
        for invalid in [
            Modify::PutLock(encoded.clone(), vec![]),
            Modify::DeleteLock(encoded.clone()),
            Modify::PutVersion(CF_WRITE, encoded.clone(), 43.into(), vec![]),
            Modify::DeleteVersion(CF_DEFAULT, encoded, 43.into()),
        ] {
            let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                write_modifies(&engine, vec![valid.clone(), invalid]).unwrap();
            }));
            result.expect_err("timestamped Modify key must reject the batch");
            // Validation must precede writes and CF locks, so a rejected batch
            // neither partially applies nor poisons the engine.
            let snapshot = engine.snapshot(Default::default()).unwrap();
            assert!(snapshot.get_cf(CF_LOCK, &key).unwrap().is_none());
        }
        write_modifies(&engine, vec![valid]).unwrap();
        assert_eq!(
            engine
                .snapshot(Default::default())
                .unwrap()
                .get_cf(CF_LOCK, &key)
                .unwrap(),
            Some(b"value".to_vec())
        );
    }

    #[test]
    fn test_point_reads_do_not_decode_versioned_keys() {
        let mut engine = BTreeEngine::default();
        let key = Key::from_raw(b"key");
        let ts = 20.into();
        for cf in [CF_DEFAULT, CF_WRITE] {
            write_modifies(
                &engine,
                vec![Modify::PutVersion(cf, key.clone(), ts, b"version".to_vec())],
            )
            .unwrap();
            engine.put_unversioned(cf, key.clone(), b"fixture".to_vec());
            let snapshot = engine.snapshot(Default::default()).unwrap();
            assert_eq!(
                snapshot.get_cf(cf, &key).unwrap(),
                Some(b"fixture".to_vec())
            );
            assert_eq!(
                snapshot.get_version(cf, &key, ts),
                Some(b"version".to_vec())
            );
            assert!(
                snapshot
                    .get_cf(cf, &key.clone().append_ts(ts))
                    .unwrap()
                    .is_none()
            );
        }
    }

    #[test]
    fn test_fixture_deletion_preserves_versions_and_old_snapshots() {
        let mut engine = BTreeEngine::default();
        let key = Key::from_raw(b"key");
        write_modifies(&engine, vec![versioned_put(b"key", 20, b"version")]).unwrap();
        engine.put_unversioned(CF_WRITE, key.clone(), b"fixture".to_vec());
        let old = engine.snapshot(Default::default()).unwrap();
        engine.delete_unversioned(CF_WRITE, &key);
        let new = engine.snapshot(Default::default()).unwrap();
        assert_eq!(
            old.get_cf(CF_WRITE, &key).unwrap(),
            Some(b"fixture".to_vec())
        );
        assert!(new.get_cf(CF_WRITE, &key).unwrap().is_none());
        assert_eq!(
            new.get_version(CF_WRITE, &key, 20.into()),
            old.get_version(CF_WRITE, &key, 20.into())
        );
        assert!(new.get_version(CF_WRITE, &key, 20.into()).is_some());
    }

    #[test]
    fn test_mixed_versioned_and_legacy_writes_preserve_old_snapshots() {
        // The generic request adapter represents callers still using encoded keys.
        let legacy = |modify| Modify::from(kvproto::raft_cmdpb::Request::from(modify));
        for raw_key in [b"".as_slice(), b"a\0", b"12345678", b"x\0\0\x01key"] {
            let mut engine = BTreeEngine::default();
            let key = Key::from_raw(raw_key);
            write_modifies(
                &engine,
                vec![
                    legacy(versioned_put(raw_key, 20, b"old")),
                    versioned_put(raw_key, 40, b"new"),
                ],
            )
            .unwrap();
            engine.put_unversioned(CF_DEFAULT, key.clone(), b"raw-old".to_vec());
            let old = engine.snapshot(Default::default()).unwrap();
            let mut old_iter = old.iter(CF_WRITE, IterOptions::default()).unwrap();

            // Overwrite through the new interface, then delete through the old one.
            write_modifies(
                &engine,
                vec![
                    versioned_put(raw_key, 20, b"updated"),
                    legacy(Modify::DeleteVersion(CF_WRITE, key.clone(), 40.into())),
                ],
            )
            .unwrap();
            engine.put_unversioned(CF_DEFAULT, key.clone(), b"raw-new".to_vec());
            let new = engine.snapshot(Default::default()).unwrap();
            assert!(old.get_version(CF_WRITE, &key, 40.into()).is_some());
            assert!(new.get_version(CF_WRITE, &key, 40.into()).is_none());
            assert!(new.get_version(CF_WRITE, &key, 21.into()).is_none());
            assert_eq!(old.get(&key).unwrap().unwrap(), b"raw-old");
            assert_eq!(new.get(&key).unwrap().unwrap(), b"raw-new");

            // Only iteration retains the timestamp-suffixed key format.
            assert!(old_iter.seek_to_first().unwrap());
            assert_eq!(
                old_iter.key(),
                key.clone().append_ts(40.into()).as_encoded()
            );
            assert!(old_iter.next().unwrap());
            assert_eq!(
                old_iter.key(),
                key.clone().append_ts(20.into()).as_encoded()
            );
            assert!(!old_iter.next().unwrap());

            // Build both lazy projections only after the engine has changed.
            let old_item = old
                .get_kvengine_snap()
                .unwrap()
                .core
                .get(kvengine::WRITE_CF, raw_key, 40)
                .unwrap();
            assert_eq!(old_item.get_value(), b"new");
            let old_item = old
                .get_kvengine_snap()
                .unwrap()
                .core
                .get(kvengine::WRITE_CF, raw_key, 20)
                .unwrap();
            assert_eq!(old_item.get_value(), b"old");
            let new_item = new
                .get_kvengine_snap()
                .unwrap()
                .core
                .get(kvengine::WRITE_CF, raw_key, 40)
                .unwrap();
            assert_eq!(new_item.get_value(), b"updated");
        }
    }

    #[test]
    fn test_legacy_requests_preserve_empty_encoded_keys() {
        let mut engine = BTreeEngine::default();
        let key = Key::from_encoded(vec![]);
        for ts in [TimeStamp::zero(), 20.into(), TimeStamp::max()] {
            let value = Write::new_rollback(ts, false).as_ref().to_bytes();
            let request = kvproto::raft_cmdpb::Request::from(Modify::PutVersion(
                CF_WRITE,
                key.clone(),
                ts,
                value.clone(),
            ));
            write_modifies(&engine, vec![Modify::from(request)]).unwrap();
            let snap = engine.snapshot(Default::default()).unwrap();
            assert_eq!(snap.get_version(CF_WRITE, &key, ts), Some(value));

            write_modifies(
                &engine,
                vec![Modify::DeleteVersion(CF_WRITE, key.clone(), ts)],
            )
            .unwrap();
            let new = engine.snapshot(Default::default()).unwrap();
            assert!(new.get_version(CF_WRITE, &key, ts).is_none());
            assert!(snap.get_version(CF_WRITE, &key, ts).is_some());
        }
    }

    #[test]
    fn test_legacy_iterator_preserves_version_order_and_bounds() {
        let mut engine = BTreeEngine::default();
        let raw_keys = [b"".as_slice(), b"a\0", b"a\0long", b"bbbbbbbb"];
        let mut expected = Vec::new();
        for raw_key in raw_keys {
            for ts in [0, 20, u64::MAX] {
                write_modifies(&engine, vec![versioned_put(raw_key, ts, b"value")]).unwrap();
                expected.push(Key::from_raw(raw_key).append_ts(ts.into()));
            }
        }
        expected.sort();
        let snap = engine.snapshot(Default::default()).unwrap();
        let mut iter = snap.iter(CF_WRITE, IterOptions::default()).unwrap();
        let mut actual = Vec::new();
        let mut valid = iter.seek_to_first().unwrap();
        while valid {
            actual.push(Key::from_encoded_slice(iter.key()));
            valid = iter.next().unwrap();
        }
        assert_eq!(actual, expected);
        actual.clear();
        let mut valid = iter.seek_to_last().unwrap();
        while valid {
            actual.push(Key::from_encoded_slice(iter.key()));
            valid = iter.prev().unwrap();
        }
        assert_eq!(actual, expected.iter().rev().cloned().collect::<Vec<_>>());

        let between = Key::from_raw(b"a\0").append_ts(21.into());
        assert!(iter.seek(&between).unwrap());
        assert_eq!(
            iter.key(),
            Key::from_raw(b"a\0").append_ts(20.into()).as_encoded()
        );
        assert!(iter.seek_for_prev(&between).unwrap());
        assert_eq!(
            iter.key(),
            Key::from_raw(b"a\0")
                .append_ts(TimeStamp::max())
                .as_encoded()
        );

        let mut options = IterOptions::default();
        options.set_lower_bound(b"a\0", 0);
        options.set_upper_bound(b"bbbbbbbb", 0);
        let mut iter = snap.iter(CF_WRITE, options).unwrap();
        actual.clear();
        let mut valid = iter.seek_to_first().unwrap();
        while valid {
            actual.push(Key::from_encoded_slice(iter.key()));
            valid = iter.next().unwrap();
        }
        assert_eq!(actual, expected[3..9]);
    }

    #[test]
    fn test_delete_range_respects_version_bounds_and_notify_only() {
        let mut engine = BTreeEngine::default();
        let raw_keys = [b"a".as_slice(), b"b", b"b\0", b"c"];
        for raw_key in raw_keys {
            engine.put_unversioned(CF_WRITE, Key::from_raw(raw_key), b"generic".to_vec());
            let mut modifies = vec![];
            for ts in [0, 20, u64::MAX] {
                modifies.push(versioned_put(raw_key, ts, b"value"));
            }
            write_modifies(&engine, modifies).unwrap();
        }
        let old = engine.snapshot(Default::default()).unwrap();
        let start = Key::from_raw(b"b").append_ts(TimeStamp::max());
        let end = Key::from_raw(b"b").append_ts(20.into());
        write_modifies(
            &engine,
            vec![Modify::DeleteRange(
                CF_WRITE,
                start.clone(),
                end.clone(),
                true,
            )],
        )
        .unwrap();
        let unchanged = engine.snapshot(Default::default()).unwrap();
        assert!(
            unchanged
                .get_version(CF_WRITE, &Key::from_raw(b"b"), TimeStamp::max())
                .is_some()
        );

        // Timestamp bounds delete just one version, leaving the exclusive endpoint.
        write_modifies(
            &engine,
            vec![Modify::DeleteRange(CF_WRITE, start, end, false)],
        )
        .unwrap();
        let partial = engine.snapshot(Default::default()).unwrap();
        assert!(
            partial
                .get_version(CF_WRITE, &Key::from_raw(b"b"), TimeStamp::max())
                .is_none()
        );
        assert!(
            partial
                .get_version(CF_WRITE, &Key::from_raw(b"b"), 20.into())
                .is_some()
        );
        assert!(
            partial
                .get_version(CF_WRITE, &Key::from_raw(b"b"), 0.into())
                .is_some()
        );
        assert_eq!(
            partial
                .get_cf(CF_WRITE, &Key::from_raw(b"b"))
                .unwrap()
                .unwrap(),
            b"generic"
        );

        // Logical key bounds delete all versions and ordinary KV entries in range.
        write_modifies(
            &engine,
            vec![Modify::DeleteRange(
                CF_WRITE,
                Key::from_raw(b"a"),
                Key::from_raw(b"c"),
                false,
            )],
        )
        .unwrap();
        let new = engine.snapshot(Default::default()).unwrap();
        for raw_key in raw_keys {
            let key = Key::from_raw(raw_key);
            assert_eq!(
                new.get_cf(CF_WRITE, &key).unwrap().is_some(),
                raw_key == b"c"
            );
            for ts in [0, 20, u64::MAX] {
                assert!(old.get_version(CF_WRITE, &key, ts.into()).is_some());
                assert_eq!(
                    new.get_version(CF_WRITE, &key, ts.into()).is_some(),
                    raw_key == b"c"
                );
            }
        }
    }

    #[test]
    fn test_trigger_not_leader_rejects_snapshot() {
        let mut engine = BTreeEngine::default();
        engine.trigger_not_leader();

        let error = engine.snapshot(Default::default()).unwrap_err();
        assert!(matches!(
            *error.0,
            EngineErrorInner::Request(ref request) if request.has_not_leader()
        ));
    }
}
