// Copyright 2019 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2022 PingCAP, Inc.
// #[PerformanceCriticalPath]
use std::{marker::PhantomData, num::NonZeroU64, sync::Arc};

use kvproto::kvrpcpb::Context;
use raftstore::store::TxnExt;
use tikv_kv::SnapshotExt;
use tikv_util::Either;
use txn_types::{Key, Lock, LockOrSharedLocks, OldValue, TimeStamp, Value, Write, WriteType};

use crate::storage::{
    config::ExtraCfScanMode,
    kv::{Error as KvError, Snapshot as EngineSnapshot, Statistics},
    mvcc::{
        ErrorInner, Result,
        reader::{
            TxnCommitRecord,
            cloud_reader::{CloudReader, InMemoryLockContext},
        },
    },
};

/// Read from an MVCC snapshot, i.e., a logical view of the database at a
/// specific timestamp (the start_ts).
///
/// This represents the view of the database from a single transaction.
///
/// Confusingly, there are two meanings of the word 'snapshot' here. In the name
/// of the struct, 'snapshot' means an mvcc snapshot. In the type parameter
/// bound (of `S`), 'snapshot' means a view of the underlying storage engine at
/// a given point in time. This latter snapshot will include values for keys at
/// multiple timestamps.
pub struct SnapshotReader<S> {
    pub start_ts: TimeStamp,
    pub cloud_reader: CloudReader,
    /// In-memory pessimistic locks are stored on the raft peer extension.
    ///
    /// CloudReader owns only the kvengine snapshot, so SnapshotReader keeps the
    /// peer extension metadata needed to check the in-memory lock table before
    /// reading persisted LOCK_CF records.
    txn_ext: Option<Arc<TxnExt>>,
    term: u64,
    version: u64,
    _phantom: PhantomData<S>,
}

impl<S: EngineSnapshot> SnapshotReader<S> {
    pub fn new(start_ts: TimeStamp, snapshot: S, fill_cache: bool) -> Self {
        let txn_ext = snapshot.ext().get_txn_ext().cloned();
        let term = snapshot.ext().get_term().map_or(0, NonZeroU64::get);
        let snap = snapshot.get_kvengine_snap().unwrap();
        let cloud_reader = CloudReader::new(snap.clone(), fill_cache);
        SnapshotReader {
            start_ts,
            cloud_reader,
            txn_ext,
            term,
            version: 0,
            _phantom: PhantomData,
        }
    }

    pub fn new_with_ctx(start_ts: TimeStamp, snapshot: S, ctx: &Context) -> Self {
        Self::new_with_ctx_and_scan_mode(start_ts, snapshot, ctx, ExtraCfScanMode::default())
    }

    /// Creates a reader with an explicitly owned EXTRA_CF scan mode.
    ///
    /// Storage commands that perform EXTRA_CF conflict checks must use this
    /// constructor so concurrent Storage instances cannot affect each other.
    pub fn new_with_ctx_and_scan_mode(
        start_ts: TimeStamp,
        snapshot: S,
        ctx: &Context,
        extra_cf_scan_mode: ExtraCfScanMode,
    ) -> Self {
        let txn_ext = snapshot.ext().get_txn_ext().cloned();
        let term = snapshot.ext().get_term().map_or(0, NonZeroU64::get);
        let snap = snapshot.get_kvengine_snap().unwrap();
        let cloud_reader = CloudReader::new_with_scan_mode(
            snap.clone(),
            !ctx.get_not_fill_cache(),
            extra_cf_scan_mode,
        );
        SnapshotReader {
            start_ts,
            cloud_reader,
            txn_ext,
            term,
            version: ctx.get_region_epoch().get_version(),
            _phantom: PhantomData,
        }
    }

    #[maybe_async::both]
    #[inline(always)]
    pub async fn get_txn_commit_record(&mut self, key: &Key) -> Result<TxnCommitRecord> {
        self.cloud_reader
            .get_txn_commit_record(key, self.start_ts)
            .await
    }

    #[inline(always)]
    pub fn load_lock(&mut self, key: &Key) -> Result<Option<LockOrSharedLocks>> {
        if let Some(pessimistic_lock) = self.load_in_memory_pessimistic_lock(key)? {
            return Ok(Some(Either::Left(pessimistic_lock)));
        }
        self.cloud_reader.load_lock(key)
    }

    /// Loads an in-memory pessimistic lock for the given key. Returns a
    /// StaleCommand / EpochNotMatch error if the snapshot is from a different
    /// leader term or region epoch than the current lock table.
    fn load_in_memory_pessimistic_lock(&self, key: &Key) -> Result<Option<Lock>> {
        self.txn_ext
            .as_ref()
            .and_then(|txn_ext| {
                let locks = txn_ext.pessimistic_locks.read();
                if let Err(e) = locks.check_term_version_status(self.term, self.version) {
                    return Some(Err(KvError::from(e).into()));
                }

                locks.get(key).map(|(lock, _deleted)| {
                    // For write commands that are executed in serial, it should be impossible
                    // to read a deleted lock.
                    // For read commands in the scheduler, it should read the lock marked deleted
                    // because the lock is not actually deleted from the underlying storage.
                    Ok(lock.to_lock())
                })
            })
            .transpose()
    }

    #[maybe_async::both]
    #[inline(always)]
    pub async fn key_exist(&mut self, key: &Key, ts: TimeStamp) -> Result<bool> {
        Ok(self
            .cloud_reader
            .get_write(key, ts, Some(self.start_ts))
            .await?
            .is_some())
    }

    #[maybe_async::both]
    #[inline(always)]
    pub async fn get(&mut self, key: &Key, ts: TimeStamp) -> Result<Option<Value>> {
        self.cloud_reader.get(key, ts, Some(self.start_ts)).await
    }

    #[maybe_async::both]
    #[inline(always)]
    pub async fn get_write(&mut self, key: &Key, ts: TimeStamp) -> Result<Option<Write>> {
        self.cloud_reader
            .get_write(key, ts, Some(self.start_ts))
            .await
    }

    #[maybe_async::both]
    #[inline(always)]
    pub async fn get_write_with_commit_ts(
        &mut self,
        key: &Key,
        ts: TimeStamp,
    ) -> Result<Option<(Write, TimeStamp)>> {
        match self.cloud_reader.seek_write(key, ts).await? {
            Some((commit_ts, write)) => Ok(match write.write_type {
                WriteType::Put => Some((write, commit_ts)),
                WriteType::Delete => None,
                _ => {
                    return Err(ErrorInner::Other(box_err!(
                        "unexpected write type in WRITE CF: key={:?}, write={:?}",
                        key,
                        write
                    ))
                    .into());
                }
            }),
            None => Ok(None),
        }
    }

    #[maybe_async::both]
    #[inline(always)]
    pub async fn seek_write(
        &mut self,
        key: &Key,
        ts: TimeStamp,
    ) -> Result<Option<(TimeStamp, Write)>> {
        self.cloud_reader.seek_write(key, ts).await
    }

    #[inline(always)]
    pub fn load_data(&mut self, _key: &Key, write: Write) -> Result<Value> {
        Ok(write.short_value.unwrap())
    }

    #[maybe_async::both]
    #[inline(always)]
    pub async fn get_old_value(
        &mut self,
        key: &Key,
        ts: TimeStamp,
        _prev_write_loaded: bool,
        prev_write: Option<Write>,
    ) -> Result<OldValue> {
        self.cloud_reader.get_old_value(key, ts, prev_write).await
    }

    #[inline(always)]
    pub fn take_statistics(&mut self) -> Statistics {
        self.cloud_reader.take_statistics()
    }

    pub fn scan_values_in_default(&mut self, _key: &Key) -> Result<Vec<(TimeStamp, Value)>> {
        Ok(vec![])
    }

    #[maybe_async::both]
    pub async fn seek_ts(&mut self, ts: TimeStamp) -> Result<Option<Key>> {
        self.cloud_reader.seek_ts(ts).await
    }

    /// Scans locks from both storage and in-memory pessimistic locks.
    ///
    /// This method scans locks from two sources:
    /// 1. Storage locks (persisted in LOCK_CF)
    /// 2. In-memory pessimistic locks (for pipelined pessimistic locking)
    ///
    /// The results are merged and sorted by key, with in-memory locks taking
    /// precedence over storage locks for the same key.
    #[maybe_async::both]
    pub async fn scan_locks<F>(
        &mut self,
        start: Option<&Key>,
        end: Option<&Key>,
        filter: F,
        limit: usize,
    ) -> Result<(Vec<(Key, LockOrSharedLocks)>, bool)>
    where
        F: Fn(&Lock) -> bool,
    {
        let in_memory_ctx = self.txn_ext.as_ref().map(|txn_ext| InMemoryLockContext {
            txn_ext: txn_ext.clone(),
            term: self.term,
            version: self.version,
        });
        self.cloud_reader
            .scan_locks(in_memory_ctx, start, end, filter, limit)
            .await
    }
}

#[cfg(test)]
pub mod tests {
    use concurrency_manager::ConcurrencyManager;
    use kvproto::{
        kvrpcpb::{AssertionLevel, Context, PrewriteRequestPessimisticAction::*},
        metapb::{Peer, Region},
    };
    use tikv_kv::{BTreeEngine, BTreeEngineSnapshot};
    use txn_types::{LockType, Mutation};

    use super::*;
    use crate::storage::{
        Engine, TestEngineBuilder,
        kv::{Modify, WriteData},
        mvcc::MvccTxn,
        txn::{
            CommitKind, TransactionKind, TransactionProperties, acquire_pessimistic_lock, cleanup,
            commit, prewrite,
        },
    };

    pub struct RegionEngine {
        db: BTreeEngine,
    }

    impl RegionEngine {
        pub fn new(db: &BTreeEngine, _region: &Region) -> RegionEngine {
            RegionEngine { db: db.clone() }
        }

        pub fn snapshot(&self) -> BTreeEngineSnapshot {
            let mut db = self.db.clone();
            db.snapshot(Default::default()).unwrap()
        }

        pub fn lock(
            &mut self,
            pk: &[u8],
            start_ts: impl Into<TimeStamp>,
            commit_ts: impl Into<TimeStamp>,
        ) {
            let start_ts = start_ts.into();
            let m = Mutation::make_lock(Key::from_raw(pk));
            self.prewrite(m, pk, start_ts);
            self.commit(pk, start_ts, commit_ts);
        }

        pub fn delete(
            &mut self,
            pk: &[u8],
            start_ts: impl Into<TimeStamp>,
            commit_ts: impl Into<TimeStamp>,
        ) {
            let start_ts = start_ts.into();
            let m = Mutation::make_delete(Key::from_raw(pk));
            self.prewrite(m, pk, start_ts);
            self.commit(pk, start_ts, commit_ts);
        }

        pub fn txn_props(
            start_ts: TimeStamp,
            primary: &[u8],
            pessimistic: bool,
        ) -> TransactionProperties<'_> {
            let kind = if pessimistic {
                TransactionKind::Pessimistic(TimeStamp::default())
            } else {
                TransactionKind::Optimistic(false)
            };

            TransactionProperties {
                start_ts,
                kind,
                commit_kind: CommitKind::TwoPc,
                primary,
                txn_size: 0,
                lock_ttl: 0,
                min_commit_ts: TimeStamp::default(),
                need_old_value: false,
                is_retry_request: false,
                assertion_level: AssertionLevel::Off,
                txn_source: 0,
            }
        }

        pub fn prewrite(&mut self, m: Mutation, pk: &[u8], start_ts: impl Into<TimeStamp>) {
            let snap = self.snapshot();
            let start_ts = start_ts.into();
            let cm = ConcurrencyManager::new(start_ts);
            let mut txn = MvccTxn::new(start_ts, cm);
            let mut reader = SnapshotReader::new(start_ts, snap, true);

            prewrite(
                &mut txn,
                &mut reader,
                &Self::txn_props(start_ts, pk, false),
                m,
                &None,
                SkipPessimisticCheck,
            )
            .unwrap();
            self.write(txn.into_modifies());
        }

        pub fn prewrite_pessimistic_lock(
            &mut self,
            m: Mutation,
            pk: &[u8],
            start_ts: impl Into<TimeStamp>,
        ) {
            let snap = self.snapshot();
            let start_ts = start_ts.into();
            let cm = ConcurrencyManager::new(start_ts);
            let mut txn = MvccTxn::new(start_ts, cm);
            let mut reader = SnapshotReader::new(start_ts, snap, true);

            prewrite(
                &mut txn,
                &mut reader,
                &Self::txn_props(start_ts, pk, true),
                m,
                &None,
                DoPessimisticCheck,
            )
            .unwrap();
            self.write(txn.into_modifies());
        }

        pub fn acquire_pessimistic_lock(
            &mut self,
            k: Key,
            pk: &[u8],
            start_ts: impl Into<TimeStamp>,
            for_update_ts: impl Into<TimeStamp>,
        ) {
            let snap = self.snapshot();
            let for_update_ts = for_update_ts.into();
            let cm = ConcurrencyManager::new(for_update_ts);
            let start_ts = start_ts.into();
            let mut txn = MvccTxn::new(start_ts, cm);
            let mut reader = SnapshotReader::new(start_ts, snap, true);
            acquire_pessimistic_lock(
                &mut txn,
                &mut reader,
                k,
                pk,
                false,
                0,
                for_update_ts,
                false,
                false,
                TimeStamp::zero(),
                true,
                false,
                false,
                false,
            )
            .unwrap();
            self.write(txn.into_modifies());
        }

        pub fn commit(
            &mut self,
            pk: &[u8],
            start_ts: impl Into<TimeStamp>,
            commit_ts: impl Into<TimeStamp>,
        ) {
            let snap = self.snapshot();
            let start_ts = start_ts.into();
            let cm = ConcurrencyManager::new(start_ts);
            let mut txn = MvccTxn::new(start_ts, cm);
            let mut reader = SnapshotReader::new(start_ts, snap, true);
            commit(&mut txn, &mut reader, Key::from_raw(pk), commit_ts.into()).unwrap();
            self.write(txn.into_modifies());
        }

        pub fn rollback(&mut self, pk: &[u8], start_ts: impl Into<TimeStamp>) {
            let snap = self.snapshot();
            let start_ts = start_ts.into();
            let cm = ConcurrencyManager::new(start_ts);
            let mut txn = MvccTxn::new(start_ts, cm);
            let mut reader = SnapshotReader::new(start_ts, snap, true);
            cleanup(
                &mut txn,
                &mut reader,
                Key::from_raw(pk),
                TimeStamp::zero(),
                true,
            )
            .unwrap();
            self.write(txn.into_modifies());
        }

        pub fn write(&mut self, modifies: Vec<Modify>) {
            if modifies.is_empty() {
                return;
            }
            self.db
                .write(&Context::default(), WriteData::from_modifies(modifies))
                .unwrap();
        }
    }

    pub fn open_db(_path: &str, _with_properties: bool) -> BTreeEngine {
        TestEngineBuilder::new().build().unwrap()
    }

    struct RegionSnapshot;

    impl RegionSnapshot {
        fn from_raw(mut db: BTreeEngine, _region: Region) -> BTreeEngineSnapshot {
            db.snapshot(Default::default()).unwrap()
        }
    }

    pub fn make_region(id: u64, start_key: Vec<u8>, end_key: Vec<u8>) -> Region {
        let mut peer = Peer::default();
        peer.set_id(id);
        peer.set_store_id(id);
        let mut region = Region::default();
        region.set_id(id);
        region.set_start_key(start_key);
        region.set_end_key(end_key);
        region.mut_peers().push(peer);
        region
    }

    #[test]
    fn test_get_txn_commit_record() {
        let path = tempfile::Builder::new()
            .prefix("_test_storage_mvcc_reader_get_txn_commit_record")
            .tempdir()
            .unwrap();
        let path = path.path().to_str().unwrap();
        let region = make_region(1, vec![], vec![]);
        let db = open_db(path, true);
        let mut engine = RegionEngine::new(&db, &region);

        let (k, v) = (b"k", b"v");
        let m = Mutation::make_put(Key::from_raw(k), v.to_vec());
        engine.prewrite(m, k, 1);
        engine.commit(k, 1, 10);

        engine.rollback(k, 5);
        engine.rollback(k, 20);

        let m = Mutation::make_put(Key::from_raw(k), v.to_vec());
        engine.prewrite(m, k, 25);
        engine.commit(k, 25, 30);

        let m = Mutation::make_put(Key::from_raw(k), v.to_vec());
        engine.prewrite(m, k, 35);
        engine.commit(k, 35, 40);

        let m = Mutation::make_put(Key::from_raw(k), v.to_vec());
        engine.acquire_pessimistic_lock(Key::from_raw(k), k, 45, 45);
        engine.prewrite_pessimistic_lock(m, k, 45);
        engine.commit(k, 45, 50);

        let snap = RegionSnapshot::from_raw(db, region);
        let mut reader = SnapshotReader::new(TimeStamp::max(), snap, false);

        // Let's assume `50_45 PUT` means a commit version with start ts is 45 and
        // commit ts is 50.
        // Commit versions: [50_45 PUT, 40_35 PUT, 30_25 PUT, 20_20 Rollback,
        // 10_1 PUT, 5_5 Rollback].
        let key = Key::from_raw(k);
        let overlapped_write = reader
            .cloud_reader
            .get_txn_commit_record(&key, 55.into())
            .unwrap()
            .unwrap_none();
        assert!(overlapped_write.is_none());

        let (commit_ts, write_type) = reader
            .cloud_reader
            .get_txn_commit_record(&key, 45.into())
            .unwrap()
            .unwrap_single_record();
        assert_eq!(commit_ts, 50.into());
        assert_eq!(write_type, WriteType::Put);

        let (commit_ts, write_type) = reader
            .cloud_reader
            .get_txn_commit_record(&key, 35.into())
            .unwrap()
            .unwrap_single_record();
        assert_eq!(commit_ts, 40.into());
        assert_eq!(write_type, WriteType::Put);

        let (commit_ts, write_type) = reader
            .cloud_reader
            .get_txn_commit_record(&key, 25.into())
            .unwrap()
            .unwrap_single_record();
        assert_eq!(commit_ts, 30.into());
        assert_eq!(write_type, WriteType::Put);

        let (commit_ts, write_type) = reader
            .cloud_reader
            .get_txn_commit_record(&key, 20.into())
            .unwrap()
            .unwrap_single_record();
        assert_eq!(commit_ts, 20.into());
        assert_eq!(write_type, WriteType::Rollback);

        let (commit_ts, write_type) = reader
            .cloud_reader
            .get_txn_commit_record(&key, 1.into())
            .unwrap()
            .unwrap_single_record();
        assert_eq!(commit_ts, 10.into());
        assert_eq!(write_type, WriteType::Put);

        let (commit_ts, write_type) = reader
            .cloud_reader
            .get_txn_commit_record(&key, 5.into())
            .unwrap()
            .unwrap_single_record();
        assert_eq!(commit_ts, 5.into());
        assert_eq!(write_type, WriteType::Rollback);

        assert!(
            !reader
                .cloud_reader
                .get_txn_commit_record(&key, 30.into())
                .unwrap()
                .exist()
        );
    }

    #[test]
    fn test_get_txn_commit_record_of_pessimistic_txn() {
        let path = tempfile::Builder::new()
            .prefix("_test_storage_mvcc_reader_get_txn_commit_record_of_pessimistic_txn")
            .tempdir()
            .unwrap();
        let path = path.path().to_str().unwrap();
        let region = make_region(1, vec![], vec![]);
        let db = open_db(path, true);
        let mut engine = RegionEngine::new(&db, &region);

        let (k, v) = (b"k", b"v");
        let key = Key::from_raw(k);
        let m = Mutation::make_put(key.clone(), v.to_vec());

        // txn: start_ts = 2, commit_ts = 3
        engine.acquire_pessimistic_lock(key.clone(), k, 2, 2);
        engine.prewrite_pessimistic_lock(m.clone(), k, 2);
        engine.commit(k, 2, 3);
        // txn: start_ts = 1, commit_ts = 4
        engine.acquire_pessimistic_lock(key.clone(), k, 1, 3);
        engine.prewrite_pessimistic_lock(m, k, 1);
        engine.commit(k, 1, 4);

        let snap = RegionSnapshot::from_raw(db, region);
        let mut reader = SnapshotReader::new(TimeStamp::max(), snap, false);

        let (commit_ts, write_type) = reader
            .cloud_reader
            .get_txn_commit_record(&key, 2.into())
            .unwrap()
            .unwrap_single_record();
        assert_eq!(commit_ts, 3.into());
        assert_eq!(write_type, WriteType::Put);

        let (commit_ts, write_type) = reader
            .cloud_reader
            .get_txn_commit_record(&key, 1.into())
            .unwrap()
            .unwrap_single_record();
        assert_eq!(commit_ts, 4.into());
        assert_eq!(write_type, WriteType::Put);
    }

    #[test]
    fn test_get_write() {
        let path = tempfile::Builder::new()
            .prefix("_test_storage_mvcc_reader_get_write")
            .tempdir()
            .unwrap();
        let path = path.path().to_str().unwrap();
        let region = make_region(1, vec![], vec![]);
        let db = open_db(path, true);
        let mut engine = RegionEngine::new(&db, &region);

        let (k, v) = (b"k", b"v");
        let m = Mutation::make_put(Key::from_raw(k), v.to_vec());
        engine.prewrite(m, k, 1);
        engine.commit(k, 1, 2);

        engine.rollback(k, 5);

        engine.lock(k, 6, 7);

        engine.delete(k, 8, 9);

        let m = Mutation::make_put(Key::from_raw(k), v.to_vec());
        engine.prewrite(m, k, 12);
        engine.commit(k, 12, 14);

        let m = Mutation::make_lock(Key::from_raw(k));
        engine.acquire_pessimistic_lock(Key::from_raw(k), k, 13, 15);
        engine.prewrite_pessimistic_lock(m, k, 13);
        engine.commit(k, 13, 15);

        let m = Mutation::make_put(Key::from_raw(k), v.to_vec());
        engine.acquire_pessimistic_lock(Key::from_raw(k), k, 18, 18);
        engine.prewrite_pessimistic_lock(m, k, 18);
        engine.commit(k, 18, 20);

        let m = Mutation::make_lock(Key::from_raw(k));
        engine.acquire_pessimistic_lock(Key::from_raw(k), k, 17, 21);
        engine.prewrite_pessimistic_lock(m, k, 17);
        engine.commit(k, 17, 21);

        let m = Mutation::make_put(Key::from_raw(k), v.to_vec());
        engine.prewrite(m, k, 24);

        let snap = RegionSnapshot::from_raw(db, region);
        let mut reader = SnapshotReader::new(TimeStamp::max(), snap, false);

        // Let's assume `2_1 PUT` means a commit version with start ts is 1 and commit
        // ts is 2.
        // Commit versions: [21_17 LOCK, 20_18 PUT, 15_13 LOCK, 14_12 PUT, 9_8 DELETE,
        // 7_6 LOCK, 5_5 Rollback, 2_1 PUT].
        let key = Key::from_raw(k);

        assert!(reader.get_write(&key, 1.into()).unwrap().is_none());

        let write = reader.get_write(&key, 2.into()).unwrap().unwrap();
        assert_eq!(write.write_type, WriteType::Put);
        assert_eq!(write.start_ts, 1.into());

        let write = reader.get_write(&key, 5.into()).unwrap().unwrap();
        assert_eq!(write.write_type, WriteType::Put);
        assert_eq!(write.start_ts, 1.into());

        let write = reader.get_write(&key, 7.into()).unwrap().unwrap();
        assert_eq!(write.write_type, WriteType::Put);
        assert_eq!(write.start_ts, 1.into());

        let write = reader.get_write(&key, 9.into()).unwrap().unwrap();
        assert_eq!(write.write_type, WriteType::Delete);
        assert_eq!(write.start_ts, 8.into());

        let write = reader.get_write(&key, 14.into()).unwrap().unwrap();
        assert_eq!(write.write_type, WriteType::Put);
        assert_eq!(write.start_ts, 12.into());

        let write = reader.get_write(&key, 16.into()).unwrap().unwrap();
        assert_eq!(write.write_type, WriteType::Put);
        assert_eq!(write.start_ts, 12.into());

        let write = reader.get_write(&key, 20.into()).unwrap().unwrap();
        assert_eq!(write.write_type, WriteType::Put);
        assert_eq!(write.start_ts, 18.into());

        let write = reader.get_write(&key, 24.into()).unwrap().unwrap();
        assert_eq!(write.write_type, WriteType::Put);
        assert_eq!(write.start_ts, 18.into());

        assert!(
            reader
                .get_write(&Key::from_raw(b"j"), 100.into())
                .unwrap()
                .is_none()
        );
    }

    #[test]
    fn test_scan_locks() {
        let path = tempfile::Builder::new()
            .prefix("_test_storage_mvcc_reader_scan_locks")
            .tempdir()
            .unwrap();
        let path = path.path().to_str().unwrap();
        let region = make_region(1, vec![], vec![]);
        let db = open_db(path, true);
        let mut engine = RegionEngine::new(&db, &region);

        // Put some locks to the db.
        engine.prewrite(
            Mutation::make_put(Key::from_raw(b"k1"), b"v1".to_vec()),
            b"k1",
            5,
        );
        engine.prewrite(
            Mutation::make_put(Key::from_raw(b"k2"), b"v2".to_vec()),
            b"k1",
            10,
        );
        engine.prewrite(Mutation::make_delete(Key::from_raw(b"k3")), b"k1", 10);
        engine.prewrite(Mutation::make_lock(Key::from_raw(b"k3\x00")), b"k1", 10);
        engine.prewrite(Mutation::make_delete(Key::from_raw(b"k4")), b"k1", 12);
        engine.acquire_pessimistic_lock(Key::from_raw(b"k5"), b"k1", 10, 12);
        engine.acquire_pessimistic_lock(Key::from_raw(b"k6"), b"k1", 12, 12);

        // All locks whose ts <= 10.
        let visible_locks: Vec<_> = vec![
            // key, lock_type, short_value, ts, for_update_ts
            (
                b"k1".to_vec(),
                LockType::Put,
                Some(b"v1".to_vec()),
                5.into(),
                TimeStamp::zero(),
            ),
            (
                b"k2".to_vec(),
                LockType::Put,
                Some(b"v2".to_vec()),
                10.into(),
                TimeStamp::zero(),
            ),
            (
                b"k3".to_vec(),
                LockType::Delete,
                None,
                10.into(),
                TimeStamp::zero(),
            ),
            (
                b"k3\x00".to_vec(),
                LockType::Lock,
                None,
                10.into(),
                TimeStamp::zero(),
            ),
            (
                b"k5".to_vec(),
                LockType::Pessimistic,
                None,
                10.into(),
                12.into(),
            ),
        ]
        .into_iter()
        .map(|(k, lock_type, short_value, ts, for_update_ts)| {
            (
                Key::from_raw(&k),
                Lock::new(
                    lock_type,
                    b"k1".to_vec(),
                    ts,
                    0,
                    short_value,
                    for_update_ts,
                    0,
                    TimeStamp::zero(),
                )
                .set_last_change(
                    TimeStamp::zero(),
                    (lock_type == LockType::Pessimistic) as u64,
                ),
            )
        })
        .collect();

        // Creates a reader and scan locks,
        let check_scan_lock = |start_key: Option<Key>,
                               end_key: Option<Key>,
                               limit,
                               expect_res: &[_],
                               expect_is_remain| {
            let snap = RegionSnapshot::from_raw(db.clone(), region.clone());
            let mut reader = SnapshotReader::new(TimeStamp::max(), snap, false);
            let res = reader
                .scan_locks(
                    start_key.as_ref(),
                    end_key.as_ref(),
                    |l| l.ts <= 10.into(),
                    limit,
                )
                .unwrap();
            let locks: Vec<_> = res
                .0
                .into_iter()
                .map(|(key, lock)| {
                    (
                        key,
                        lock.left().expect("expected non-shared locks in this test"),
                    )
                })
                .collect();
            assert_eq!(locks, expect_res);
            assert_eq!(res.1, expect_is_remain);
        };

        check_scan_lock(None, None, 6, &visible_locks, false);
        check_scan_lock(None, None, 5, &visible_locks, true);
        check_scan_lock(None, None, 4, &visible_locks[0..4], true);
        check_scan_lock(
            Some(Key::from_raw(b"k2")),
            None,
            3,
            &visible_locks[1..4],
            true,
        );
        check_scan_lock(
            Some(Key::from_raw(b"k3\x00")),
            None,
            1,
            &visible_locks[3..4],
            true,
        );
        check_scan_lock(
            Some(Key::from_raw(b"k3\x00")),
            None,
            10,
            &visible_locks[3..],
            false,
        );
        // limit = 0 means unlimited.
        check_scan_lock(None, None, 0, &visible_locks, false);
        // Test scanning with limited end_key
        check_scan_lock(
            None,
            Some(Key::from_raw(b"k3")),
            0,
            &visible_locks[..2],
            false,
        );
        check_scan_lock(
            None,
            Some(Key::from_raw(b"k3\x00")),
            0,
            &visible_locks[..3],
            false,
        );
        check_scan_lock(
            None,
            Some(Key::from_raw(b"k3\x00")),
            3,
            &visible_locks[..3],
            true,
        );
        check_scan_lock(
            None,
            Some(Key::from_raw(b"k3\x00")),
            2,
            &visible_locks[..2],
            true,
        );
    }
}
