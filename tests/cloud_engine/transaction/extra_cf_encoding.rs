// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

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
use tikv::storage::{
    config::ExtraCfScanMode,
    mvcc::{CloudReader, TxnCommitRecord},
};
use txn_types::{Key, TimeStamp, Write, WriteType};

const RAW_KEY: &[u8] = b"xkey_00000001";
const SHARD_ID: u64 = 1;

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

fn write_extra_status(extra_key: &[u8], start_ts: u64, commit_ts: u64) -> (Engine, TempDir) {
    let (engine, _tmp_dir) = open_test_engine();

    let pb_cs = make_single_shard_changeset(SHARD_ID, 1);
    engine
        .ingest(kvengine::ChangeSet::new(pb_cs), true)
        .unwrap();

    let shard = engine.get_shard(SHARD_ID).unwrap();
    let mut wb = WriteBatch::default();
    wb.reset(SHARD_ID);
    wb.set_sequence(shard.get_write_sequence() + 1);
    let user_meta = UserMeta::new(start_ts, commit_ts).to_array();
    let version = if commit_ts == 0 { start_ts } else { commit_ts };
    wb.put(EXTRA_CF, extra_key, &[0], 0, &user_meta, version);
    engine.write(&mut wb, &[]);

    (engine, _tmp_dir)
}

fn write_and_read_extra_status(start_ts: u64, commit_ts: u64) -> (TimeStamp, Write) {
    let extra_key = kvengine::encode_extra_txn_status_key(RAW_KEY, start_ts);
    let (engine, _tmp_dir) = write_extra_status(&extra_key, start_ts, commit_ts);

    let snapshot = engine.get_snap_access(SHARD_ID).unwrap();
    let mut reader = CloudReader::new(snapshot, false);
    match reader
        .get_txn_commit_record(&Key::from_raw(RAW_KEY), TimeStamp::new(start_ts))
        .expect("extra lookup succeeds")
    {
        TxnCommitRecord::SingleRecord { commit_ts, write } => (commit_ts, write),
        record => panic!("unexpected txn commit record: {:?}", record),
    }
}

#[test]
fn test_extra_cf_reads_lock_status_with_current_encoding() {
    let start_ts = 100;
    let commit_ts = 120;

    let (actual_commit_ts, write) = write_and_read_extra_status(start_ts, commit_ts);

    assert_eq!(actual_commit_ts.into_inner(), commit_ts);
    assert_eq!(write.write_type, WriteType::Lock);
    assert_eq!(write.start_ts.into_inner(), start_ts);
}

#[test]
fn test_extra_cf_reads_rollback_status_with_current_encoding() {
    let start_ts = 200;

    let (actual_commit_ts, write) = write_and_read_extra_status(start_ts, 0);

    assert_eq!(actual_commit_ts.into_inner(), start_ts);
    assert_eq!(write.write_type, WriteType::Rollback);
    assert_eq!(write.start_ts.into_inner(), start_ts);
}

#[test]
fn test_extra_cf_point_lookup_rejects_legacy_encoding_collision() {
    let legacy_start_ts = TimeStamp::compose(1_000, 0).into_inner();
    let requested_start_ts = !legacy_start_ts.reverse_bits();
    assert_ne!(legacy_start_ts, requested_start_ts);

    // A legacy key for one timestamp can have the same bytes as a current key
    // for another timestamp. The status metadata must disambiguate them.
    let mut legacy_key = RAW_KEY.to_vec();
    legacy_key.extend_from_slice(&legacy_start_ts.reverse_bits().to_be_bytes());
    assert_eq!(
        legacy_key,
        kvengine::encode_extra_txn_status_key(RAW_KEY, requested_start_ts).as_ref()
    );

    for commit_ts in [0, legacy_start_ts + 10] {
        let (engine, _tmp_dir) = write_extra_status(&legacy_key, legacy_start_ts, commit_ts);
        let snapshot = engine.get_snap_access(SHARD_ID).unwrap();
        let mut reader = CloudReader::new(snapshot, false);

        let record = reader
            .get_txn_commit_record(&Key::from_raw(RAW_KEY), TimeStamp::new(requested_start_ts))
            .expect("extra lookup succeeds");
        assert!(
            matches!(record, TxnCommitRecord::None { .. }),
            "legacy status with commit_ts {} must not be attributed to another transaction",
            commit_ts,
        );
    }
}

#[test]
fn test_extra_cf_ignores_legacy_encoded_rollback_status() {
    let start_ts = TimeStamp::compose(1_000, 0);
    let mut legacy_key = RAW_KEY.to_vec();
    legacy_key.extend_from_slice(&start_ts.into_inner().reverse_bits().to_be_bytes());
    let (engine, _tmp_dir) = write_extra_status(&legacy_key, start_ts.into_inner(), 0);

    let snapshot = engine.get_snap_access(SHARD_ID).unwrap();
    let mut reader = CloudReader::new(snapshot.clone(), false);
    let record = reader
        .get_txn_commit_record(&Key::from_raw(RAW_KEY), start_ts)
        .expect("extra lookup succeeds");
    assert!(matches!(record, TxnCommitRecord::None { .. }));
    let extras = reader
        .get_extras(&Key::from_raw(RAW_KEY))
        .expect("extra scan succeeds");
    assert!(extras.is_empty());

    let far_ts = TimeStamp::compose(start_ts.physical() + 2_000, 0);
    for (mode, max_allowed_write) in [
        (ExtraCfScanMode::Legacy, start_ts),
        (ExtraCfScanMode::Pruned, start_ts),
        (ExtraCfScanMode::Both, start_ts),
        (ExtraCfScanMode::Pruned, far_ts),
        (ExtraCfScanMode::Both, far_ts),
    ] {
        let mut reader = CloudReader::new_with_scan_mode(snapshot.clone(), false, mode);
        let conflict = reader
            .find_extra_cf_conflict_record(&Key::from_raw(RAW_KEY), start_ts, max_allowed_write)
            .expect("extra conflict scan succeeds");
        assert!(
            conflict.is_none(),
            "legacy EXTRA_CF rollback should be ignored in {:?} mode",
            mode,
        );
    }
}
