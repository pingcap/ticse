// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    thread,
    time::{Duration, Instant},
};

use async_trait::async_trait;
use cloud_encryption::MasterKey;
use file_system::IoRateLimiter;
use futures::executor::block_on;
use kvengine::{
    Engine, MetaChangeListener, MetaIterator, PrepareOpts, RecoverHandler, ShardMeta, UserMeta,
    WRITE_CF, WriteBatch,
    dfs::{Dfs, FileType},
    limiter::StoreLimiter,
    test_engine::{ApplyTask, DEF_BLOCK_SIZE, new_test_engine_api_v2, new_test_options},
};
use kvenginepb::ChangeSet as PbChangeSet;
use native_br::snapshot_reader::{
    SnapshotKvScanner, new_default_snapshot_read_ctx, new_default_snapshot_txn_chunk_manager,
};
use schema::KvScanner;
use security::SecurityManager;
use tempfile::{Builder, TempDir};
use tikv_util::mpsc;
use txn_types::TimeStamp;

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

fn write_data(wb: WriteBatch, applier_tx: &mpsc::Sender<ApplyTask>) {
    let (result_tx, result_rx) = mpsc::bounded(1);
    applier_tx.send(ApplyTask::new_wb(wb, result_tx)).unwrap();
    result_rx.recv().unwrap().unwrap();
}

fn open_restore_engine(fs: Arc<dyn Dfs>) -> (Engine, TempDir) {
    std::fs::create_dir_all("target").unwrap();
    let tmp_dir = Builder::new()
        .prefix("snapshot-reader-deferred")
        .tempdir_in("target")
        .unwrap();

    let mut opts = new_test_options(tmp_dir.path(), true, DEF_BLOCK_SIZE);
    opts.for_restore = true;

    let mut meta_iter = EmptyMetaIter { engine_id: 2 };
    let engine = Engine::open(
        fs,
        Arc::new(opts),
        kvengine::KvEngineConfig::default(),
        &mut meta_iter,
        NoopRecoverer,
        Arc::new(TestIdAllocator::default()),
        Box::new(NoopMetaChangeListener),
        Arc::new(IoRateLimiter::new_for_test()),
        Arc::new(StoreLimiter::dummy()),
        None,
        MasterKey::new(&[1u8; 32]),
        Arc::new(SecurityManager::default()),
        true,
    )
    .unwrap();

    (engine, tmp_dir)
}

fn wait_for_flushed_snapshot(engine: &Engine, shard_id: u64) -> PbChangeSet {
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let snapshot = engine.get_snap_access(shard_id).unwrap().display();
        if !snapshot.get_snapshot().get_l0_creates().is_empty() {
            return snapshot;
        }
        assert!(
            Instant::now() < deadline,
            "timed out waiting for flushed snapshot"
        );
        thread::sleep(Duration::from_millis(50));
    }
}

#[test]
fn test_snapshot_scanner_loads_unloaded_tables_on_demand() {
    let (source_engine, applier_tx) = new_test_engine_api_v2();
    let start_key = source_engine.key_builder().i_to_outer_key(1);
    let end_key = source_engine.key_builder().i_to_outer_key(2);

    let mut wb = WriteBatch::default();
    wb.reset(1);
    let user_meta = UserMeta::new(1, 1).to_array();
    wb.put(WRITE_CF, &start_key, b"v1", 0, &user_meta, 1);
    write_data(wb, &applier_tx);

    let source_shard = source_engine.get_shard(1).unwrap();
    source_engine
        .flush_shard_for_restore(&source_shard)
        .unwrap();
    let snapshot = wait_for_flushed_snapshot(&source_engine, 1);

    let (restore_engine, _tmp_dir) = open_restore_engine(source_engine.fs.clone());
    let prepared = restore_engine
        .prepare_change_set(
            snapshot.clone(),
            PrepareOpts {
                table_filter: Some(Arc::new(|_, file_meta| {
                    file_meta.file_type != FileType::Sst
                })),
                ..Default::default()
            },
        )
        .unwrap();
    assert!(!prepared.unloaded_tables.is_empty());
    restore_engine.ingest(prepared, true).unwrap();
    assert!(restore_engine.get_shard(1).is_some());
    assert!(
        restore_engine
            .get_snap_access(1)
            .unwrap()
            .has_unloaded_tables()
    );
    let restore_meta = ShardMeta::new(2, &restore_engine.get_snap_access(1).unwrap().display());

    let dfs = restore_engine.fs.clone();
    let scanner = SnapshotKvScanner::new(
        TimeStamp::new(1),
        restore_engine.clone(),
        vec![restore_meta],
        new_default_snapshot_read_ctx(
            dfs.clone(),
            MasterKey::new(&[7u8; 32]),
            new_default_snapshot_txn_chunk_manager(dfs),
        ),
    );

    let pairs = block_on(scanner.scan(&start_key, &end_key, TimeStamp::new(1))).unwrap();

    assert_eq!(pairs, vec![(start_key, b"v1".to_vec())]);
    assert!(
        !restore_engine
            .get_snap_access(1)
            .unwrap()
            .has_unloaded_tables()
    );
}
