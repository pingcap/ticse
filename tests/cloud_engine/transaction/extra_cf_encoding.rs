// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
// Copyright 2026 PingCAP, Inc.

use std::sync::{
    Arc,
    atomic::{AtomicU64, Ordering},
};

use async_trait::async_trait;
use cloud_encryption::MasterKey;
use file_system::IoRateLimiter;
use kvengine::{
    EXTRA_CF, Engine, MetaChangeListener, MetaIterator, Options, RecoverHandler, UserMeta,
    WriteBatch, dfs::InMemFs, limiter::StoreLimiter,
};
use kvenginepb::{ChangeSet as PbChangeSet, Properties, Snapshot};
use security::SecurityManager;
use tempfile::TempDir;
use tikv::storage::mvcc::{CloudReader, TxnCommitRecord};
use txn_types::{Key, TimeStamp, WriteType};

struct EmptyMetaIter {
    engine_id: u64,
}

impl MetaIterator for EmptyMetaIter {
    fn iterate<F>(&mut self, _f: F) -> kvengine::Result<()>
    where
        F: FnMut(PbChangeSet),
    {
        Ok(())
    }

    fn engine_id(&self) -> u64 {
        self.engine_id
    }
}

#[derive(Clone)]
struct NoopRecoverer;

impl RecoverHandler for NoopRecoverer {
    fn recover(
        &self,
        _engine: &Engine,
        _shard: &Arc<kvengine::Shard>,
        _info: &kvengine::ShardMeta,
        _is_parent: bool,
    ) -> kvengine::Result<()> {
        Ok(())
    }
}

#[derive(Clone)]
struct NoopMetaChangeListener;

impl MetaChangeListener for NoopMetaChangeListener {
    fn on_change_set(&self, _cs: PbChangeSet) {}
}

#[derive(Default)]
struct TestIdAllocator {
    next_id: AtomicU64,
}

#[async_trait]
impl kvengine::IdAllocator for TestIdAllocator {
    fn alloc_id(&self, count: usize) -> kvengine::Result<Vec<u64>> {
        let start_id = self.next_id.fetch_add(count as u64, Ordering::Relaxed) + 1;
        Ok((start_id..start_id + count as u64).collect())
    }

    async fn alloc_id_async(&self, count: usize) -> kvengine::Result<Vec<u64>> {
        self.alloc_id(count)
    }
}

fn open_test_engine() -> (Engine, TempDir) {
    std::fs::create_dir_all("target").unwrap();
    let tmp_dir = tempfile::Builder::new()
        .prefix("extra-cf-encoding")
        .tempdir_in("target")
        .unwrap();

    let mut opts = Options::default();
    opts.local_dirs = vec![tmp_dir.path().to_path_buf()];

    let fs = Arc::new(InMemFs::new());
    let mut meta_iter = EmptyMetaIter { engine_id: 1 };
    let rate_limiter = Arc::new(IoRateLimiter::new_for_test());
    let store_limiter = Arc::new(StoreLimiter::dummy());

    let engine = Engine::open(
        fs,
        Arc::new(opts),
        kvengine::KvEngineConfig::default(),
        &mut meta_iter,
        NoopRecoverer,
        Arc::new(TestIdAllocator::default()),
        Box::new(NoopMetaChangeListener),
        rate_limiter,
        store_limiter,
        None,
        MasterKey::new(&[1u8; 32]),
        Arc::new(SecurityManager::default()),
        true,
    )
    .unwrap();

    (engine, tmp_dir)
}

fn make_single_shard_changeset(shard_id: u64, sequence: u64) -> PbChangeSet {
    let mut props = Properties::default();
    props.set_shard_id(shard_id);

    let mut snap = Snapshot::default();
    snap.set_properties(props);
    snap.set_outer_start(Vec::new());
    snap.set_outer_end(vec![0xFF]);
    snap.set_base_version(0);
    snap.set_data_sequence(sequence);
    snap.set_inner_key_off(0);
    snap.set_max_ts(0);

    let mut cs = PbChangeSet::default();
    cs.set_shard_id(shard_id);
    cs.set_shard_ver(1);
    cs.set_sequence(sequence);
    cs.set_snapshot(snap);
    cs
}

#[test]
fn test_extra_cf_point_lookup_uses_descending_encoding_only() {
    let (engine, _tmp_dir) = open_test_engine();
    let shard_id = 1;
    let pb_cs = make_single_shard_changeset(shard_id, 1);
    engine
        .ingest(kvengine::ChangeSet::new(pb_cs), true)
        .unwrap();
    let shard = engine.get_shard(shard_id).unwrap();
    let raw_key = b"xkey_00000001";
    let key = Key::from_raw(raw_key);

    // Cover committed lock records and rollback records, including legacy-only
    // misses. Fixed historical suffixes keep the removed encoder out of the API.
    for (start_ts, commit_ts, legacy_suffix, write_type) in [
        (100, 120, [0x26, 0, 0, 0, 0, 0, 0, 0], WriteType::Lock),
        (200, 0, [0x13, 0, 0, 0, 0, 0, 0, 0], WriteType::Rollback),
    ] {
        let version = if commit_ts == 0 { start_ts } else { commit_ts };
        let user_meta = UserMeta::new(start_ts, commit_ts).to_array();
        let mut legacy_key = raw_key.to_vec();
        legacy_key.extend_from_slice(&legacy_suffix);
        let encoded_key = kvengine::encode_extra_txn_status_key(raw_key, start_ts);
        assert_ne!(encoded_key.as_ref(), legacy_key.as_slice());

        // A record available only under the old encoding must not satisfy a
        // transaction-status point lookup.
        let mut wb = WriteBatch::default();
        wb.reset(shard_id);
        wb.set_sequence(shard.get_write_sequence() + 1);
        wb.put(EXTRA_CF, &legacy_key, &[0], 0, &user_meta, version);
        engine.write(&mut wb, &[]);

        let snapshot = engine.get_snap_access(shard_id).unwrap();
        let mut reader = CloudReader::new(snapshot, false);
        assert!(
            reader
                .get_extra(&key, TimeStamp::new(start_ts))
                .unwrap()
                .is_none()
        );
        assert!(matches!(
            reader
                .get_txn_commit_record(&key, TimeStamp::new(start_ts))
                .unwrap(),
            TxnCommitRecord::None {
                overlapped_write: None
            }
        ));

        // The same status stored under the descending encoding is readable.
        wb.reset(shard_id);
        wb.set_sequence(shard.get_write_sequence() + 1);
        wb.put(EXTRA_CF, &encoded_key, &[0], 0, &user_meta, version);
        engine.write(&mut wb, &[]);

        let snapshot = engine.get_snap_access(shard_id).unwrap();
        let mut reader = CloudReader::new(snapshot, false);
        let record = reader
            .get_txn_commit_record(&key, TimeStamp::new(start_ts))
            .unwrap();
        let TxnCommitRecord::SingleRecord { commit_ts, write } = record else {
            panic!("unexpected txn commit record: {:?}", record);
        };
        assert_eq!(commit_ts.into_inner(), version);
        assert_eq!(write.write_type, write_type);
        assert_eq!(write.start_ts.into_inner(), start_ts);
        assert!(
            reader
                .get_extra(&key, TimeStamp::new(start_ts + 1))
                .unwrap()
                .is_none()
        );
    }
}
