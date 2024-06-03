// Copyright 2021 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    collections::HashMap,
    env,
    iter::Iterator,
    ops::Deref,
    path::Path,
    rc::Rc,
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc,
    },
    thread,
    time::Duration,
    vec,
};

use bytes::{Buf, Bytes};
use cloud_encryption::MasterKey;
use file_system::IoRateLimiter;
use kvenginepb as pb;
use kvenginepb::{TxnFileRef, TxnFileRefs};
use limiter::WriteRateLimiter;
use protobuf::Message;
use rand::Rng;
use security::SecurityManager;
use table::columnar::{
    builder::ColumnarTableBuilder,
    columnar::{ColumnarFile, COLUMN_NORMAL_FLAG},
    row_decoder::encode_i64_to_comparable_u64,
};
use tempfile::TempDir;
use tidb_query_datatype::codec::row::v2::RowSlice;
use tikv_util::{mpsc, time::Instant};

use self::table::columnar::{
    builder::SchemaLoader,
    columnar::Schema,
    row_decoder::RowDecoder,
    tests::tests::{encode_row, TestSchemaLoader},
};
use crate::{
    dfs::InMemFs,
    limiter::{RegionLimiter, StoreLimiter},
    shard::TruncateTs,
    table::{
        columnar::columnar::COL_ID_OFFSET,
        memtable::CfTable,
        sstable::{File, InMemFile, L0Builder, L0Table, SsTable},
        InnerKey, TxnChunkBuilder, TxnCtx, TxnFile, TxnFileId, BIT_DELETE, OP_PUT,
    },
    *,
};

macro_rules! unwrap_or_return {
    ($e:expr, $m:expr) => {
        match $e {
            Ok(x) => x,
            Err(y) => {
                error!("{:?} {:?}", y, $m);
                return;
            }
        }
    };
}

const DEF_BLOCK_SIZE: usize = 4 << 10;
const DEF_MIN_BLOB_SIZE: u32 = 64;

enum CompactionType {
    Flush,
    ColumnarBaseCompaction,
    ColumnarCompaction,
    ColumnarMajorCompaction,
    DestroyRange,
    TruncateTs,
    TrimOverBound,
}

/// Wrap `Engine` to make sure that it will be closed after the test, and not
/// interfere with other tests.
struct TestEngine {
    engine: Engine,
}

impl std::ops::Deref for TestEngine {
    type Target = Engine;

    fn deref(&self) -> &Self::Target {
        &self.engine
    }
}

impl Drop for TestEngine {
    fn drop(&mut self) {
        self.engine.close();
    }
}

fn new_test_engine() -> (TestEngine, mpsc::Sender<ApplyTask>) {
    new_test_engine_opt(false, DEF_BLOCK_SIZE, None)
}

fn new_test_engine_for_columnar(
    schema_loader: Arc<dyn SchemaLoader>,
) -> (TestEngine, mpsc::Sender<ApplyTask>) {
    new_test_engine_opt(true, DEF_BLOCK_SIZE, Some(schema_loader))
}

fn new_test_engine_opt(
    enable_inner_key_off: bool,
    block_size: usize,
    schema_loader: Option<Arc<dyn SchemaLoader>>,
) -> (TestEngine, mpsc::Sender<ApplyTask>) {
    let (listener_tx, listener_rx) = mpsc::unbounded();
    let tester = EngineTester::new(enable_inner_key_off, block_size);
    let meta_change_listener = Box::new(TestMetaChangeListener {
        sender: listener_tx,
    });
    let rate_limiter = Arc::new(IoRateLimiter::new_for_test());
    let store_limiter = Arc::new(StoreLimiter::dummy());
    let mut meta_iter = tester.clone();
    let engine = Engine::open(
        tester.fs.clone(),
        tester.opts.clone(),
        tester.config.clone(),
        &mut meta_iter,
        tester.clone(),
        tester.core.clone(),
        meta_change_listener,
        rate_limiter,
        store_limiter,
        None,
        MasterKey::new(&[1u8; 32]),
        schema_loader,
        Arc::new(SecurityManager::default()),
    )
    .unwrap();
    {
        let shard = engine.get_shard(1).unwrap();
        store_bool(&shard.active, true);
    }
    let (applier_tx, applier_rx) = mpsc::unbounded();
    let meta_listener = MetaListener::new(listener_rx, applier_tx.clone());
    thread::spawn(move || {
        meta_listener.run();
    });
    let applier = Applier::new(engine.clone(), applier_rx);
    thread::spawn(move || {
        applier.run();
    });
    (TestEngine { engine }, applier_tx)
}

#[test]
fn test_engine() {
    ::test_util::init_log_for_test();
    let (engine, applier_tx) = new_test_engine();
    // FIXME(youjiali1995): split has bugs.
    //
    // let mut keys = vec![];
    // for i in &[1000, 3000, 6000, 9000] {
    // keys.push(i_to_key(*i,
    // engine.opts.blob_table_build_options.min_blob_size)); }
    // let mut splitter = Splitter::new(keys.clone(), applier_tx.clone());
    // let handle = thread::spawn(move || {
    // splitter.run();
    // });
    let (begin, end) = (0, 10000);
    load_data(
        begin,
        end,
        1,
        applier_tx,
        engine.opts.blob_table_build_options.min_blob_size,
    );
    // handle.join().unwrap();
    check_get(
        begin,
        end,
        2,
        &[0, 1, 2],
        &engine,
        true,
        None,
        engine.opts.blob_table_build_options.min_blob_size,
    );
    check_iterater(begin, end, &engine);
}

#[test]
fn test_destroy_range() {
    ::test_util::init_log_for_test();
    let (engine, applier_tx) = new_test_engine();
    let mem_table_count = engine.get_shard_stat(1).mem_table_count;
    load_data(
        10,
        50,
        1,
        applier_tx.clone(),
        engine.opts.blob_table_build_options.min_blob_size,
    );
    // Unsafe destroy keys [10, 30).
    for prefix in [10, 20] {
        let mut wb = WriteBatch::new(1, 0);
        let key = i_to_key(prefix, engine.opts.blob_table_build_options.min_blob_size);
        wb.set_property(DEL_PREFIXES_KEY, key[..key.len() - 1].as_bytes());
        write_data(wb, &applier_tx);
    }
    assert!(!engine.get_shard(1).unwrap().get_del_prefixes().is_empty());
    // Memtable is switched because it contains data covered by the delete-prefixes.
    let stats = engine.get_shard_stat(1);
    assert_eq!(
        stats.mem_table_count + stats.l0_table_count + stats.blob_table_count,
        mem_table_count + 1
    );
    let wait_for_destroying_range = || {
        for _ in 0..30 {
            let shard = engine.get_shard(1).unwrap();
            let data = shard.get_data();
            let del_prefixes = shard.get_del_prefixes();
            if del_prefixes.is_empty() {
                break;
            }
            if Shard::ready_to_destroy_range(&del_prefixes, &data) {
                engine.trigger_compact(shard.id_ver());
            }
            thread::sleep(Duration::from_millis(100));
        }
        let shard = engine.get_shard(1).unwrap();
        let length = shard
            .get_property(DEL_PREFIXES_KEY)
            .map(|v| v.len())
            .unwrap_or_default();
        // Delete-prefixes is cleaned up.
        assert_eq!(length, 0);
    };
    wait_for_destroying_range();
    // After destroying range, key [10, 30) should be removed.
    check_get(
        10,
        30,
        2,
        &[0, 1, 2],
        &engine,
        false,
        None,
        engine.opts.blob_table_build_options.min_blob_size,
    );
    check_get(
        30,
        50,
        2,
        &[0, 1, 2],
        &engine,
        true,
        None,
        engine.opts.blob_table_build_options.min_blob_size,
    );
    check_iterater(30, 50, &engine);

    // Trigger L0 compaction.
    for i in 1..=10 {
        load_data(
            50 + (i - 1) * 10,
            50 + i * 10,
            1,
            applier_tx.clone(),
            engine.opts.blob_table_build_options.min_blob_size,
        );
        let mut wb = WriteBatch::new(1, 0);
        wb.set_switch_mem_table();
        write_data(wb, &applier_tx);
    }
    // Waiting for L0 compaction.
    for _ in 0..30 {
        if engine.get_shard_stat(1).l0_table_count == 0 {
            break;
        }
        thread::sleep(Duration::from_millis(100));
    }
    assert!(engine.get_shard_stat(1).l0_table_count < 10);
    // Unsafe destroy keys [100, 150).
    let mut wb = WriteBatch::new(1, 0);
    let key = i_to_key(100, engine.opts.blob_table_build_options.min_blob_size);
    wb.set_property(DEL_PREFIXES_KEY, key[..key.len() - 2].as_bytes());
    write_data(wb, &applier_tx);
    wait_for_destroying_range();
    check_get(
        100,
        150,
        2,
        &[0, 1, 2],
        &engine,
        false,
        None,
        engine.opts.blob_table_build_options.min_blob_size,
    );
    check_get(
        50,
        100,
        2,
        &[0, 1, 2],
        &engine,
        true,
        None,
        engine.opts.blob_table_build_options.min_blob_size,
    );

    // Clean all data.
    let mut wb = WriteBatch::new(1, 0);
    wb.set_property(DEL_PREFIXES_KEY, b"key");
    write_data(wb, &applier_tx);
    wait_for_destroying_range();
    check_get(
        10,
        150,
        2,
        &[0, 1, 2],
        &engine,
        false,
        None,
        engine.opts.blob_table_build_options.min_blob_size,
    );

    // No data exists and delete-prefixes can be cleaned too.
    let mut wb = WriteBatch::new(1, 0);
    wb.set_property(DEL_PREFIXES_KEY, b"key");
    write_data(wb, &applier_tx);
    wait_for_destroying_range();
}

#[test]
fn test_truncate_ts_request() {
    ::test_util::init_log_for_test();
    // TODO: disable compaction, otherwise this case would be unstable.
    let (engine, applier_tx) = new_test_engine();
    let version = 1000;
    load_data(
        10,
        50,
        version,
        applier_tx.clone(),
        engine.opts.blob_table_build_options.min_blob_size,
    );
    // In case auto truncate_ts compaction finishes too fast.
    engine.get_shard(1).unwrap().set_active(false);
    // truncate ts.
    let mut wb = WriteBatch::new(1, 0);
    let truncate_ts = TruncateTs::from(version + 10);
    wb.set_property(TRUNCATE_TS_KEY, truncate_ts.marshal().as_slice());
    write_data(wb, &applier_tx);
    assert_eq!(
        Some(truncate_ts),
        engine.get_shard(1).unwrap().get_truncate_ts()
    );
    assert_eq!(
        truncate_ts.marshal().as_slice(),
        engine
            .get_shard(1)
            .unwrap()
            .get_property(TRUNCATE_TS_KEY)
            .unwrap()
    );
    let mut cs = pb::ChangeSet::new();
    cs.set_shard_id(1);
    cs.set_shard_ver(1);
    cs.set_sequence(2);
    let tc = pb::TableChange::new();
    cs.set_truncate_ts(tc);
    cs.set_property_key(TRUNCATE_TS_KEY.to_owned());

    // truncated_ts is larger than current truncate ts, don't change it.
    let truncated_ts = TruncateTs::from(version + 20);
    cs.set_property_value(truncated_ts.marshal().to_vec());
    let ret = engine.apply_change_set(apply::ChangeSet::new(cs.clone()));
    ret.unwrap();
    assert_eq!(
        Some(truncate_ts),
        engine.get_shard(1).unwrap().get_truncate_ts()
    );

    // truncated_ts is equal than current truncate ts, remove truncate ts in shard.
    let truncated_ts = TruncateTs::from(version + 10);
    cs.set_sequence(3);
    cs.set_property_value(truncated_ts.marshal().to_vec());
    let ret = engine.apply_change_set(apply::ChangeSet::new(cs));
    ret.unwrap();
    assert_eq!(None, engine.get_shard(1).unwrap().get_truncate_ts());
}

#[test]
fn test_truncate_ts() {
    ::test_util::init_log_for_test();
    let (engine, applier_tx) = new_test_engine();

    // `tolerate_none`: set `true` when there is no data to be truncated.
    // In this scene, truncate ts may have been done before we check
    // `ShardData.truncate_ts`.
    let set_truncate_ts = |ts: u64, tolerate_none: bool| {
        let mut wb = WriteBatch::new(1, 0);
        let truncate_ts = TruncateTs::from(ts);
        wb.set_property(TRUNCATE_TS_KEY, truncate_ts.marshal().as_slice());
        write_data(wb, &applier_tx);

        let res = engine.get_shard(1).unwrap().get_truncate_ts();
        if res.is_none() && tolerate_none {
            return;
        }
        assert_eq!(Some(truncate_ts), res);

        let res_bin = engine
            .get_shard(1)
            .unwrap()
            .get_property(TRUNCATE_TS_KEY)
            .unwrap();
        if res_bin.is_empty() && tolerate_none {
            return;
        }
        assert_eq!(truncate_ts.marshal().as_slice(), res_bin);
    };

    let wait_for_truncate_ts = || {
        let ok = try_wait(
            || engine.get_shard(1).unwrap().get_truncate_ts().is_none(),
            10,
        );
        assert!(
            ok,
            "wait_for_truncate_ts timeout, shard:{:?}",
            engine.get_shard_stat(1)
        );
        let shard = engine.get_shard(1).unwrap();
        let length = shard
            .get_property(TRUNCATE_TS_KEY)
            .map(|v| v.len())
            .unwrap_or_default();
        assert_eq!(length, 0);
    };

    load_data(
        0,
        300,
        1000,
        applier_tx.clone(),
        engine.opts.blob_table_build_options.min_blob_size,
    );
    load_data(
        100,
        400,
        2000,
        applier_tx.clone(),
        engine.opts.blob_table_build_options.min_blob_size,
    );
    load_data(
        200,
        500,
        3000,
        applier_tx.clone(),
        engine.opts.blob_table_build_options.min_blob_size,
    );

    const ALL_CFS: &[usize] = &[0, 1, 2];
    const WRT_EXT_CFS: &[usize] = &[0, 2];

    {
        // No truncate.
        set_truncate_ts(3000, true);
        thread::sleep(Duration::from_secs(1));
        wait_for_truncate_ts();
        check_get(
            0,
            100,
            u64::MAX,
            ALL_CFS,
            &engine,
            true,
            Some(1000),
            engine.opts.blob_table_build_options.min_blob_size,
        );
        check_get(
            100,
            300,
            1000,
            ALL_CFS,
            &engine,
            true,
            Some(1000),
            engine.opts.blob_table_build_options.min_blob_size,
        );
        check_get(
            100,
            200,
            u64::MAX,
            ALL_CFS,
            &engine,
            true,
            Some(2000),
            engine.opts.blob_table_build_options.min_blob_size,
        );
        check_get(
            200,
            400,
            2000,
            ALL_CFS,
            &engine,
            true,
            Some(2000),
            engine.opts.blob_table_build_options.min_blob_size,
        );
        check_get(
            200,
            500,
            u64::MAX,
            ALL_CFS,
            &engine,
            true,
            Some(3000),
            engine.opts.blob_table_build_options.min_blob_size,
        );
    }

    for (i, truncate_ts) in [2999, 2000].iter().enumerate() {
        set_truncate_ts(*truncate_ts as u64, i > 0);
        wait_for_truncate_ts();
        check_get(
            0,
            100,
            u64::MAX,
            ALL_CFS,
            &engine,
            true,
            Some(1000),
            engine.opts.blob_table_build_options.min_blob_size,
        );
        check_get(
            100,
            300,
            1000,
            ALL_CFS,
            &engine,
            true,
            Some(1000),
            engine.opts.blob_table_build_options.min_blob_size,
        );
        check_get(
            100,
            400,
            u64::MAX,
            ALL_CFS,
            &engine,
            true,
            Some(2000),
            engine.opts.blob_table_build_options.min_blob_size,
        );
        check_get(
            400,
            500,
            u64::MAX,
            WRT_EXT_CFS,
            &engine,
            false,
            None,
            engine.opts.blob_table_build_options.min_blob_size,
        );
    }

    for (i, truncate_ts) in [1999, 1000].iter().enumerate() {
        set_truncate_ts(*truncate_ts as u64, i > 0);
        wait_for_truncate_ts();
        check_get(
            0,
            300,
            u64::MAX,
            ALL_CFS,
            &engine,
            true,
            Some(1000),
            engine.opts.blob_table_build_options.min_blob_size,
        );
        check_get(
            300,
            500,
            u64::MAX,
            WRT_EXT_CFS,
            &engine,
            false,
            None,
            engine.opts.blob_table_build_options.min_blob_size,
        );
    }

    {
        // Truncate all.
        set_truncate_ts(999, false);
        wait_for_truncate_ts();
        check_get(
            0,
            500,
            u64::MAX,
            WRT_EXT_CFS,
            &engine,
            false,
            None,
            engine.opts.blob_table_build_options.min_blob_size,
        );
    }
}

// This test case construct a LSM tree and trigger a particular compaction to
// verify deleted entry will not reappear after the compaction.
// In the LSM true, L3 contains data, L2 contains tombstone, L1 contains data.
// The range for overlap check should use both L1 and L2 instead of only L1.
// The tombstone entries will be discarded when the compaction is
// non-overlapping. If only use L1's range for overlap check, some of the L2's
// tombstone will be lost, cause deleted entries reappear.
#[test]
fn test_lost_tombstone_issue() {
    ::test_util::init_log_for_test();
    let (engine, _) = new_test_engine();
    let shard = engine.get_shard(1).unwrap();

    let mut cf_builder = ShardCfBuilder::new(0);
    let mut saved_vals: Vec<Rc<String>> = Vec::new();

    cf_builder.add_table(
        new_table(&engine, 11, 0, 100, 101, false, &mut saved_vals),
        3,
    );
    cf_builder.add_table(
        new_table(&engine, 12, 50, 150, 102, true, &mut saved_vals),
        2,
    );
    cf_builder.add_table(
        new_table(&engine, 13, 120, 200, 103, false, &mut saved_vals),
        1,
    );
    let data = ShardData::new(
        shard.range.clone(),
        vec![CfTable::new()],
        vec![],
        Arc::new(HashMap::default()),
        [cf_builder.build(), ShardCf::new(1), ShardCf::new(2)],
        HashMap::new(),
        Arc::new(vec![]),
        vec![],
        RegionLimiter::dummy(),
    );
    shard.set_data(data);
    let pri = CompactionPriority::L1Plus {
        cf: 0,
        score: 2.0,
        level: 1,
    };
    let mut guard = shard.compaction_priority.write().unwrap();
    *guard = Some(pri);
    drop(guard);
    engine.update_managed_safe_ts(104);
    engine.trigger_compact(IdVer::new(1, 1));
    thread::sleep(Duration::from_secs(1));
    check_get(50, 100, 104, &[0], &engine, false, None, 0);
}

// This test case consturct a three level LSM tree and with different version
// and add tombstone with latest version. Iterator should return all versions of
// the key, excluding the tombstoned key.
#[test]
fn test_read_iterator_all_versions() {
    ::test_util::init_log_for_test();
    let (engine, _) = new_test_engine();
    let shard = engine.get_shard(1).unwrap();
    let cf = 0;

    let mut cf_builder = ShardCfBuilder::new(cf);
    let mut saved_vals: Vec<Rc<String>> = Vec::new();

    // 0..50 has only version 101
    // 50..70 has version 101 and 102
    // 70..90 has version 103 marked deleted, and older version 101 and 102
    // 90..100 has version 101 and 102
    // 100..150 has version 102
    cf_builder.add_table(
        new_table(&engine, 11, 0, 100, 101, false, &mut saved_vals),
        3,
    );
    cf_builder.add_table(
        new_table(&engine, 12, 50, 150, 102, false, &mut saved_vals),
        2,
    );
    cf_builder.add_table(
        new_table(&engine, 13, 70, 90, 103, true, &mut saved_vals),
        1,
    );

    let data = ShardData::new(
        shard.range.clone(),
        vec![CfTable::new()],
        vec![],
        Arc::new(HashMap::default()),
        [cf_builder.build(), ShardCf::new(1), ShardCf::new(2)],
        HashMap::new(),
        Arc::new(vec![]),
        vec![],
        RegionLimiter::dummy(),
    );
    shard.set_data(data);

    let snap = SnapAccess::new(&shard);
    let mut iter = snap.new_iterator(cf, false, true, None, false);
    iter.seek(shard.outer_start.chunk());

    let mut expected_keys = Vec::with_capacity(160);
    for i in 0..50 {
        expected_keys.push(i);
    }
    for i in 50..70 {
        expected_keys.push(i);
        expected_keys.push(i);
    }

    // 70..90 should not returned

    for i in 90..100 {
        expected_keys.push(i);
        expected_keys.push(i);
    }
    for i in 100..150 {
        expected_keys.push(i);
    }
    let mut expected_keys_iter = expected_keys.iter();

    while iter.valid() {
        let key = i_to_key(expected_keys_iter.next().unwrap().to_owned(), 0);
        assert_eq!(iter.key(), key.as_bytes());
        assert_eq!(iter.val(), key.repeat(2).as_bytes());
        iter.next();
    }
}

#[test]
fn test_level_overlapping_tables() {
    ::test_util::init_log_for_test();
    test_level_overlapping_tables_impl(false);
    test_level_overlapping_tables_impl(true);
}

fn test_level_overlapping_tables_impl(enable_inner_key_off: bool) {
    let (engine, _) = new_test_engine_opt(enable_inner_key_off, DEF_BLOCK_SIZE, None);
    let shard = engine.get_shard(1).unwrap();

    let mut cf_builder = ShardCfBuilder::new(0);
    let mut saved_vals: Vec<Rc<String>> = Vec::new();

    let table_ranges: Vec<(usize, usize)> = vec![(10, 20), (50, 100), (120, 200)];
    for (i, (start, end)) in table_ranges.into_iter().enumerate() {
        cf_builder.add_table(
            new_table(
                &engine,
                i as u64,
                start,
                end,
                i as u64 + 100,
                false,
                &mut saved_vals,
            ),
            1, // level
        );
    }
    let data = ShardData::new(
        shard.range.clone(),
        vec![CfTable::new()],
        vec![],
        Arc::new(HashMap::default()),
        [cf_builder.build(), ShardCf::new(1), ShardCf::new(2)],
        HashMap::new(),
        Arc::new(vec![]),
        vec![],
        RegionLimiter::dummy(),
    );

    let cf0 = data.get_cf(0);
    let level1 = cf0.get_level(1);
    let get_overlapping_tables = |start: i32, end: i32| -> (usize, usize) {
        level1.overlapping_tables_exclusive_end(
            InnerKey::from_inner_buf(&i_to_key(start, 0).into_bytes()),
            InnerKey::from_inner_buf(&i_to_key(end, 0).into_bytes()),
        )
    };

    assert_eq!(get_overlapping_tables(0, 10), (0, 0));
    assert_eq!(get_overlapping_tables(0, 20), (0, 1));
    assert_eq!(get_overlapping_tables(0, 50), (0, 1));
    assert_eq!(get_overlapping_tables(0, 100), (0, 2));
    assert_eq!(get_overlapping_tables(0, 120), (0, 2));
    assert_eq!(get_overlapping_tables(0, 200), (0, 3));
    assert_eq!(get_overlapping_tables(0, 300), (0, 3));

    assert_eq!(get_overlapping_tables(10, 20), (0, 1));
    assert_eq!(get_overlapping_tables(10, 50), (0, 1));
    assert_eq!(get_overlapping_tables(10, 100), (0, 2));
    assert_eq!(get_overlapping_tables(10, 120), (0, 2));
    assert_eq!(get_overlapping_tables(10, 200), (0, 3));
    assert_eq!(get_overlapping_tables(10, 300), (0, 3));

    assert_eq!(get_overlapping_tables(20, 50), (1, 1));
    assert_eq!(get_overlapping_tables(20, 100), (1, 2));
    assert_eq!(get_overlapping_tables(20, 120), (1, 2));
    assert_eq!(get_overlapping_tables(20, 200), (1, 3));
    assert_eq!(get_overlapping_tables(20, 300), (1, 3));

    assert_eq!(get_overlapping_tables(50, 100), (1, 2));
    assert_eq!(get_overlapping_tables(50, 120), (1, 2));
    assert_eq!(get_overlapping_tables(50, 200), (1, 3));
    assert_eq!(get_overlapping_tables(50, 300), (1, 3));

    assert_eq!(get_overlapping_tables(100, 120), (2, 2));
    assert_eq!(get_overlapping_tables(100, 200), (2, 3));
    assert_eq!(get_overlapping_tables(100, 300), (2, 3));

    assert_eq!(get_overlapping_tables(120, 200), (2, 3));
    assert_eq!(get_overlapping_tables(120, 300), (2, 3));

    assert_eq!(get_overlapping_tables(200, 300), (3, 3));
}

#[test]
fn test_get_suggest_split_key() {
    ::test_util::init_log_for_test();
    test_get_suggest_split_key_impl(false);
    test_get_suggest_split_key_impl(true);
}

fn test_get_suggest_split_key_impl(enable_inner_key_off: bool) {
    let (engine, _) = new_test_engine_opt(enable_inner_key_off, 4096, None);
    let shard = engine.get_shard(1).unwrap();

    let range = ShardRange::new(
        &i_to_key(30, 0).into_bytes(),
        &i_to_key(600, 0).into_bytes(),
        shard.inner_key_off,
    );
    let shard = Shard::new(
        shard.engine_id,
        &shard.properties.to_pb(shard.id),
        shard.ver,
        range.clone(),
        engine.opts.clone(),
        &engine.master_key,
    );

    let cases: Vec<(
        Vec<(usize, usize)>,
        Vec<(i32, i32)>, // table ranges
        Option<i32>,     // expected suggest split key,
    )> = vec![
        (vec![], vec![(20, 50)], None),
        (vec![], vec![(20, 50), (100, 150), (150, 180)], Some(150)),
        (
            vec![],
            vec![
                (20, 50),
                (100, 150), // in range
                (150, 180), // in range
                (180, 300), // in range
                (300, 400),
            ],
            Some(180),
        ),
        (
            vec![],
            vec![
                (20, 50),
                (100, 150), // in range, key in block
            ],
            Some(100),
        ),
        (
            vec![(50, 400), (60, 460), (70, 670)], // L0 only
            vec![],
            Some(320),
        ),
        (
            vec![(70, 370)], // L0 + L1+
            vec![(50, 80), (80, 100), (100, 120)],
            Some(100),
        ),
        (
            vec![(80, 380), (190, 570)], // more L0 + L1+
            vec![(50, 80), (80, 100), (100, 120)],
            Some(333),
        ),
    ];
    let mut id_alloc = 1000;
    for (idx, (l0_ranges, table_ranges, expect_split_key)) in cases.into_iter().enumerate() {
        let mut l0_tables = vec![];
        for (start, end) in l0_ranges {
            let id = id_alloc;
            id_alloc += 1;
            let (begins, ends) = if idx % 2 == 0 {
                ([start, 0, 0], [end, 0, 0])
            } else {
                ([0, start, 0], [0, end, 0])
            };
            let l0_file = new_l0table_file(&engine, id, begins, ends, id, [false, false, false]);
            let l0_tbl = L0Table::new(l0_file, None, false, None).unwrap().unwrap();
            l0_tables.push(l0_tbl);
        }
        let mut cf_builder = ShardCfBuilder::new(idx % 2);
        let mut saved_vals: Vec<Rc<String>> = Vec::new();

        for (i, (start, end)) in table_ranges.into_iter().enumerate() {
            cf_builder.add_table(
                new_table(
                    &engine,
                    i as u64 + 1,
                    start as usize,
                    end as usize,
                    100 + i as u64,
                    false,
                    &mut saved_vals,
                ),
                1,
            );
        }

        let data = ShardData::new(
            range.clone(),
            vec![CfTable::new()],
            l0_tables,
            Arc::new(HashMap::default()),
            [cf_builder.build(), ShardCf::new(1), ShardCf::new(2)],
            HashMap::new(),
            Arc::new(vec![]),
            vec![],
            RegionLimiter::dummy(),
        );
        shard.set_data(data);

        let key = shard.get_suggest_split_key();
        assert_eq!(
            key.map(|k| k.to_vec()),
            expect_split_key.map(|i| i_to_key(i, 0).into_bytes()),
            "case {}",
            idx
        );
    }
}

#[test]
fn test_get_evenly_split_keys() {
    ::test_util::init_log_for_test();
    test_get_evenly_split_keys_impl(false);
    test_get_evenly_split_keys_impl(true);
}

fn test_get_evenly_split_keys_impl(enable_inner_key_off: bool) {
    let (engine, _) = new_test_engine_opt(enable_inner_key_off, 4096, None);
    let shard = engine.get_shard(1).unwrap();

    let range = ShardRange::new(
        &i_to_key(30, 0).into_bytes(),
        &i_to_key(600, 0).into_bytes(),
        shard.inner_key_off,
    );
    let shard = Shard::new(
        shard.engine_id,
        &shard.properties.to_pb(shard.id),
        shard.ver,
        range.clone(),
        engine.opts.clone(),
        &engine.master_key,
    );

    let cases: Vec<(
        Vec<(usize, usize)>, // l0 ranges
        Vec<(i32, i32)>,     // table ranges
        usize,               // split count
        Option<Vec<i32>>,    // expected evenly split keys,
    )> = vec![
        (vec![], vec![(20, 50), (50, 100)], 1, None),
        (vec![], vec![(20, 50), (50, 100)], 2, None),
        (
            vec![],
            vec![(0, 20), (20, 50), (100, 150), (150, 180)],
            2,
            Some(vec![150]),
        ),
        (
            vec![],
            vec![
                (20, 50),
                (100, 150), // in range
                (150, 180), // in range
                (180, 300), // in range
                (300, 400),
            ],
            1,
            None,
        ),
        (
            vec![],
            vec![
                (20, 50),
                (100, 150), // in range
                (150, 180), // in range
                (180, 300), // in range
            ],
            2,
            Some(vec![180]),
        ),
        (
            vec![],
            vec![
                (100, 120), // in range
                (120, 150), // in range
                (150, 180), // in range
                (180, 300), // in range
            ],
            3,
            Some(vec![150, 180]),
        ),
        (
            vec![],
            vec![
                (20, 50),
                (100, 150), // in range
                (150, 180), // in range
                (180, 300), // in range
                (300, 400),
            ],
            4,
            Some(vec![150, 180, 300]),
        ),
        (
            vec![],
            vec![
                (20, 50),
                (100, 150), // in range
                (150, 180), // in range
                (180, 300), // in range
                (300, 400),
            ],
            5,
            Some(vec![150, 180, 300]),
        ),
        (
            vec![],
            vec![
                (20, 50),
                (100, 150), // in range
                (150, 180), // in range
                (180, 300), // in range
                (300, 400),
            ],
            6,
            Some(vec![150, 180, 300]),
        ),
        (
            vec![(100, 400), (200, 500), (300, 600), (400, 700)], // L0 only
            vec![],
            4,
            Some(vec![456, 556]),
        ),
        (
            vec![(100, 400), (150, 550), (300, 700), (200, 800)], // L0 only
            vec![],
            4,
            Some(vec![400, 456, 556]),
        ),
        (
            vec![(100, 800), (200, 900)], // L0 + L1+
            vec![(30, 80), (80, 100), (100, 130)],
            4,
            Some(vec![100, 356, 456]),
        ),
    ];
    let mut id_alloc = 1000;
    for (idx, (l0_ranges, table_ranges, split_count, expect_split_keys)) in
        cases.into_iter().enumerate()
    {
        let mut l0_tables = vec![];
        for (start, end) in l0_ranges {
            let id = id_alloc;
            id_alloc += 1;
            let (begins, ends) = if idx % 2 == 0 {
                ([start, 0, 0], [end, 0, 0])
            } else {
                ([0, start, 0], [0, end, 0])
            };
            let l0_file = new_l0table_file(&engine, id, begins, ends, id, [false, false, false]);
            let l0_tbl = L0Table::new(l0_file, None, false, None).unwrap().unwrap();
            l0_tables.push(l0_tbl);
        }
        let mut cf_builder = ShardCfBuilder::new(idx % 2);
        let mut saved_vals: Vec<Rc<String>> = Vec::new();

        for (i, (start, end)) in table_ranges.into_iter().enumerate() {
            cf_builder.add_table(
                new_table(
                    &engine,
                    i as u64 + 1,
                    start as usize,
                    end as usize,
                    100 + i as u64,
                    false,
                    &mut saved_vals,
                ),
                1, // level
            );
        }

        let data = ShardData::new(
            range.clone(),
            vec![CfTable::new()],
            l0_tables,
            Arc::new(HashMap::default()),
            [cf_builder.build(), ShardCf::new(1), ShardCf::new(2)],
            HashMap::new(),
            Arc::new(vec![]),
            vec![],
            RegionLimiter::dummy(),
        );
        shard.set_data(data);

        let split_keys = shard.get_evenly_split_keys(split_count);
        assert_eq!(
            split_keys.map(|keys| keys.into_iter().map(|k| k.to_vec()).collect::<Vec<_>>()),
            expect_split_keys.map(|keys| keys
                .into_iter()
                .map(|i| i_to_key(i, 0).into_bytes())
                .collect::<Vec<_>>()),
            "case {}",
            idx
        );
    }
}

#[test]
fn test_overlap_ingest_files() {
    ::test_util::init_log_for_test();
    let (engine, _) = new_test_engine();
    let shard = engine.get_shard(1).unwrap();
    let cf = WRITE_CF;

    let mut cf_builder = ShardCfBuilder::new(cf);
    let mut saved_vals: Vec<Rc<String>> = Vec::new();

    let tables = vec![
        (10, 10, 20), // file_id, begin, end (exclusive)
        (20, 20, 30),
        (40, 40, 50),
    ];
    tables.into_iter().for_each(|(id, begin, end)| {
        cf_builder.add_table(
            new_table(&engine, id, begin, end, 100, false, &mut saved_vals),
            3, // ingest to level 3 only.
        )
    });
    let data = ShardData::new(
        shard.range.clone(),
        vec![CfTable::new()],
        vec![],
        Arc::new(HashMap::default()),
        [cf_builder.build(), ShardCf::new(1), ShardCf::new(2)],
        HashMap::new(),
        Arc::new(vec![]),
        vec![],
        RegionLimiter::dummy(),
    );
    shard.set_data(data);

    let cases = vec![
        // overlapped cases.
        (vec![(1, 9, 9)], false), // Vec<(file_id, smallest, biggest)>, is_overlap
        (vec![(1, 9, 10)], true),
        (vec![(1, 9, 20)], true),
        (vec![(1, 9, 30)], true),
        (vec![(1, 9, 40)], true),
        (vec![(1, 9, 50)], true),
        (vec![(1, 9, 99)], true),
        (vec![(1, 10, 10)], true),
        (vec![(1, 10, 20)], true),
        (vec![(1, 10, 30)], true),
        (vec![(1, 10, 40)], true),
        (vec![(1, 10, 50)], true),
        (vec![(1, 20, 20)], true),
        (vec![(1, 20, 30)], true),
        (vec![(1, 20, 40)], true),
        (vec![(1, 20, 50)], true),
        (vec![(1, 30, 30)], false),
        (vec![(1, 30, 40)], true),
        (vec![(1, 30, 50)], true),
        (vec![(1, 40, 40)], true),
        (vec![(1, 40, 50)], true),
        (vec![(1, 50, 50)], false),
        // no overlapped cases.
        (
            vec![
                (1, 1, 9),
                (10, 10, 19),
                (20, 20, 29),
                (30, 30, 39),
                (40, 40, 49),
                (50, 50, 99),
            ],
            false,
        ),
    ];

    let snap = SnapAccess::new(&shard);
    for (idx, (tbls, is_overlap)) in cases.into_iter().enumerate() {
        let mut ingest_files = pb::IngestFiles::default();
        for tbl in &tbls {
            let tbl_create = pb::TableCreate {
                id: tbl.0,
                level: 3,
                cf: cf as i32,
                smallest: i_to_key(tbl.1, 0).into_bytes(),
                biggest: i_to_key(tbl.2, 0).into_bytes(),
                ..Default::default()
            };
            ingest_files.mut_table_creates().push(tbl_create);
        }
        assert_eq!(
            snap.overlap_ingest_files(&ingest_files),
            is_overlap,
            "case {}: {:?}",
            idx,
            tbls
        );
    }
}

#[test]
fn test_refresh_stats() {
    ::test_util::init_log_for_test();
    let (engine, _) = new_test_engine();
    let shard = engine.get_shard(1).unwrap();

    let mut saved_vals: Vec<Rc<String>> = Vec::new();

    let mut write_cf_builder = ShardCfBuilder::new(WRITE_CF);
    write_cf_builder.add_table(
        new_table(&engine, 12, 50, 150, 102, false, &mut saved_vals),
        2,
    );
    write_cf_builder.add_table(
        new_table(&engine, 13, 70, 90, 103, true, &mut saved_vals),
        1,
    );

    let mut lock_cf_builder = ShardCfBuilder::new(LOCK_CF);
    lock_cf_builder.add_table(
        new_table(&engine, 21, 50, 150, 1001, false, &mut saved_vals),
        2,
    );
    lock_cf_builder.add_table(
        new_table(&engine, 22, 70, 90, 1002, true, &mut saved_vals),
        1,
    );

    let mut extra_cf_builder = ShardCfBuilder::new(EXTRA_CF);
    extra_cf_builder.add_table(
        new_table(&engine, 31, 50, 150, 150, false, &mut saved_vals),
        1,
    );

    let data = ShardData::new(
        shard.range.clone(),
        vec![CfTable::new()],
        vec![],
        Arc::new(HashMap::default()),
        [
            write_cf_builder.build(),
            lock_cf_builder.build(),
            extra_cf_builder.build(),
        ],
        HashMap::new(),
        Arc::new(vec![]),
        vec![],
        RegionLimiter::dummy(),
    );
    shard.set_data(data);
    shard.refresh_states();

    // size per entry: key 9, value 18
    assert_eq!(shard.get_estimated_entries(), 340); // 100 + 20 + 100 + 20 + 100
    assert_eq!(load_u64(&shard.sst_max_ts), 150); // max(WRITE_CF, EXTRA_CF). TODO: test with mem tables.
    assert_eq!(shard.get_max_ts(), 150); // max(WRITE_CF, EXTRA_CF)
    assert_eq!(shard.get_estimated_kv_size(), 2880); // 100*27 + 20*9
    assert_eq!(load_u64(&shard.tombs), 20); // WRITE_CF only
    assert_eq!(load_u64(&shard.entries_write_cf), 120); // WRITE_CF only
}

#[test]
fn test_l0table_ignore_lock() {
    ::test_util::init_log_for_test();
    let (engine, _) = new_test_engine();
    let file = new_l0table_file(
        &engine,
        1,
        [0, 0, 0],
        [0, 100, 0],
        100,
        [false, false, false],
    );

    let l0table = L0Table::new(file.clone(), None, false, None).unwrap();
    assert!(l0table.is_some());

    // l0table would be none when `ignore_lock` is true and only LOCK_CF has data.
    // See https://github.com/tidbcloud/cloud-storage-engine/issues/1026.
    let l0table_ignore_lock = L0Table::new(file, None, true, None).unwrap();
    assert!(l0table_ignore_lock.is_none());
}

#[test]
fn test_columnar_flush() {
    ::test_util::init_log_for_test();
    let schema_loader = Arc::new(TestSchemaLoader::new_with_keyspace_present());
    let schema = schema_loader.get_schema(1, 100).unwrap();
    let (engine, apply_tx) = new_test_engine_for_columnar(schema_loader);
    // Split region.
    prepare_table_region(&engine, &apply_tx);
    let shard_id = 5;

    let wb = load_data_for_columnar(1, shard_id, &schema, 0, 600, 100, 0.5);
    write_data(wb, &apply_tx);
    let shard = engine.get_shard(5).unwrap();
    let id_ver = shard.id_ver();
    info!(
        "before flush mem_tbls count: {:?}",
        shard.get_data().mem_tbls.len()
    );
    // Trigger flush with columnar.
    trigger_columnar_compact_for_test(&engine, id_ver, CompactionType::Flush);
    // Wait flush done.
    let ok = try_wait(
        || {
            shard.get_data().mem_tbls.len() == 1
                && shard.get_data().mem_tbls[0].is_empty()
                && !shard.get_data().columnar_files.is_empty()
        },
        5,
    );
    info!("mem_tbls count: {:?}", shard.get_data().mem_tbls.len());
    assert!(ok, "flush failed");
    // Verify data in row with columnar.
    let ok = verify_row_data_with_columnar(1, &shard, &schema);
    assert!(ok);
}

#[test]
fn test_columnar_base_compaction() {
    ::test_util::init_log_for_test();
    let schema_loader = Arc::new(TestSchemaLoader::new_with_keyspace_present());
    let schema = schema_loader.get_schema(1, 100).unwrap();
    let (engine, apply_tx) = new_test_engine_for_columnar(schema_loader);
    // Split region.
    prepare_table_region(&engine, &apply_tx);
    let shard_id = 5;
    let shard = engine.get_shard(shard_id).unwrap();

    let l1_table_1 = new_columnar_table(&engine, 1, 1, 100, 0, 600, 100, &schema);
    let l1_table_2 = new_columnar_table(&engine, 2, 1, 100, 300, 900, 200, &schema);

    let l0_table_1 = new_columnar_table(&engine, 3, 1, 100, 0, 600, 300, &schema);
    let l0_table_2 = new_columnar_table(&engine, 4, 1, 100, 300, 900, 400, &schema);

    let shard_data = ShardData::new(
        shard.range.clone(),
        vec![CfTable::new()],
        vec![],
        Arc::new(HashMap::new()),
        [
            ShardCf::new(WRITE_CF),
            ShardCf::new(LOCK_CF),
            ShardCf::new(EXTRA_CF),
        ],
        HashMap::new(),
        Arc::new(vec![
            (COLUMNAR_BASE_LEVEL as usize, l0_table_1),
            (COLUMNAR_BASE_LEVEL as usize, l0_table_2),
            (COLUMNAR_BASE_LEVEL as usize + 1, l1_table_1),
            (COLUMNAR_BASE_LEVEL as usize + 1, l1_table_2),
        ]),
        vec![],
        WriteRateLimiter::dummy(),
    );
    shard.set_data(shard_data);
    shard.initial_flushed.store(true, Ordering::SeqCst);

    let snap_with_columnar = SnapAccess {
        core: Arc::new(SnapAccessCore::new_with_external_columnar_opt(&shard, true)),
    };
    let mut iter_before_comp: table::columnar::columnar::UnionIterator = snap_with_columnar
        .new_columnar_iterator(&keyspace_prefix(1), &keyspace_prefix(2), &schema)
        .unwrap();

    let id_ver = shard.id_ver();
    trigger_columnar_compact_for_test(&engine, id_ver, CompactionType::ColumnarBaseCompaction);

    let ok = try_wait(
        || {
            shard
                .get_data()
                .columnar_files
                .iter()
                .filter(|(lvl, _)| lvl == &(COLUMNAR_BASE_LEVEL as usize))
                .count()
                == 0
        },
        5,
    );
    info!(
        "columnar files count after compaction: {}, files: {:?}",
        shard.get_data().columnar_files.len(),
        shard
            .get_data()
            .columnar_files
            .iter()
            .map(|(lvl, tbl)| (lvl, tbl.id()))
            .collect::<Vec<_>>()
    );
    assert!(ok, "columnar base compaction failed");

    // Verify data.
    let snap_with_columnar = SnapAccess {
        core: Arc::new(SnapAccessCore::new_with_external_columnar_opt(&shard, true)),
    };
    let mut iter_after_comp = snap_with_columnar
        .new_columnar_iterator(&keyspace_prefix(1), &keyspace_prefix(2), &schema)
        .unwrap();
    iter_before_comp.rewind();
    iter_after_comp.rewind();
    while iter_before_comp.valid() && iter_after_comp.valid() {
        assert_eq!(
            iter_before_comp.current_handle(),
            iter_after_comp.current_handle()
        );
        assert_eq!(
            iter_before_comp.get_bytes(COL_ID_OFFSET),
            iter_after_comp.get_bytes(COL_ID_OFFSET)
        );
        iter_before_comp.next();
        iter_after_comp.next();
    }
    assert!(
        !iter_before_comp.valid() && !iter_after_comp.valid(),
        "data inconsistent after compaction"
    );
}

#[test]
fn test_columnar_compaction() {
    ::test_util::init_log_for_test();
    let schema_loader = Arc::new(TestSchemaLoader::new_with_keyspace_present());
    let schema = schema_loader.get_schema(1, 100).unwrap();
    let (engine, apply_tx) = new_test_engine_for_columnar(schema_loader);
    // Split region.
    prepare_table_region(&engine, &apply_tx);
    let shard_id = 5;
    let shard = engine.get_shard(shard_id).unwrap();

    let l1_table_1 = new_columnar_table(&engine, 1, 1, 100, 100, 900, 300, &schema);
    let l1_table_2 = new_columnar_table(&engine, 2, 1, 100, 0, 800, 400, &schema);
    let l1_table_3 = new_columnar_table(&engine, 3, 1, 100, 1200, 1500, 400, &schema);

    let l2_table_1 = new_columnar_table(&engine, 4, 1, 100, 0, 300, 100, &schema);
    let l2_table_2 = new_columnar_table(&engine, 5, 1, 100, 300, 900, 100, &schema);
    let l2_table_3 = new_columnar_table(&engine, 6, 1, 100, 900, 1200, 100, &schema);

    let shard_data = ShardData::new(
        shard.range.clone(),
        vec![CfTable::new()],
        vec![],
        Arc::new(HashMap::new()),
        [
            ShardCf::new(WRITE_CF),
            ShardCf::new(LOCK_CF),
            ShardCf::new(EXTRA_CF),
        ],
        HashMap::new(),
        Arc::new(vec![
            (COLUMNAR_BASE_LEVEL as usize + 1, l1_table_1),
            (COLUMNAR_BASE_LEVEL as usize + 1, l1_table_2),
            (COLUMNAR_BASE_LEVEL as usize + 1, l1_table_3),
            (COLUMNAR_BASE_LEVEL as usize + 2, l2_table_1),
            (COLUMNAR_BASE_LEVEL as usize + 2, l2_table_2),
            (COLUMNAR_BASE_LEVEL as usize + 2, l2_table_3),
        ]),
        vec![],
        WriteRateLimiter::dummy(),
    );
    shard.set_data(shard_data);
    shard.initial_flushed.store(true, Ordering::SeqCst);

    let snap_with_columnar = SnapAccess {
        core: Arc::new(SnapAccessCore::new_with_external_columnar_opt(&shard, true)),
    };
    let mut iter_before_comp = snap_with_columnar
        .new_columnar_iterator(&keyspace_prefix(1), &keyspace_prefix(2), &schema)
        .unwrap();

    let id_ver = shard.id_ver();
    trigger_columnar_compact_for_test(&engine, id_ver, CompactionType::ColumnarCompaction);

    let ok = try_wait(
        || {
            shard
                .get_data()
                .columnar_files
                .iter()
                .filter(|(lvl, _)| lvl == &(COLUMNAR_BASE_LEVEL as usize + 1))
                .count()
                == 0
        },
        5,
    );
    info!(
        "columnar files count after compaction: {}, files: {:?}",
        shard.get_data().columnar_files.len(),
        shard
            .get_data()
            .columnar_files
            .iter()
            .map(|(lvl, tbl)| (lvl, tbl.id()))
            .collect::<Vec<_>>()
    );
    assert!(ok, "columnar base compaction failed");

    // Verify data.
    let snap_with_columnar = SnapAccess {
        core: Arc::new(SnapAccessCore::new_with_external_columnar_opt(&shard, true)),
    };
    let mut iter_after_comp = snap_with_columnar
        .new_columnar_iterator(&keyspace_prefix(1), &keyspace_prefix(2), &schema)
        .unwrap();
    iter_before_comp.rewind();
    iter_after_comp.rewind();
    while iter_after_comp.valid() && iter_after_comp.valid() {
        assert_eq!(
            iter_before_comp.current_handle(),
            iter_after_comp.current_handle()
        );
        assert_eq!(
            iter_before_comp.get_bytes(COL_ID_OFFSET),
            iter_after_comp.get_bytes(COL_ID_OFFSET)
        );
        iter_before_comp.next();
        iter_after_comp.next();
    }
    assert!(!iter_before_comp.valid() && !iter_after_comp.valid());
}

#[test]
fn test_columnar_major_compaction() {
    ::test_util::init_log_for_test();
    let schema_loader = Arc::new(TestSchemaLoader::new_with_keyspace_present());
    let schema = schema_loader.get_schema(1, 100).unwrap();
    let (engine, apply_tx) = new_test_engine_for_columnar(schema_loader);
    // Split region.
    prepare_table_region(&engine, &apply_tx);
    let shard_id = 5;
    let shard = engine.get_shard(shard_id).unwrap();

    let mut write_cf_builder = ShardCfBuilder::new(WRITE_CF);
    write_cf_builder.add_table(
        new_table_with_schema(&engine, 1, 50, 150, 102, false, &schema),
        2,
    );
    write_cf_builder.add_table(
        new_table_with_schema(&engine, 2, 70, 300, 103, false, &schema),
        2,
    );
    write_cf_builder.add_table(
        new_table_with_schema(&engine, 3, 50, 150, 104, false, &schema),
        1,
    );
    write_cf_builder.add_table(
        new_table_with_schema(&engine, 4, 70, 300, 105, false, &schema),
        1,
    );
    write_cf_builder.add_table(
        new_table_with_schema(&engine, 5, 50, 100, 106, true, &schema),
        1,
    );

    let shard_data = ShardData::new(
        shard.range.clone(),
        vec![CfTable::new()],
        vec![],
        Arc::new(HashMap::new()),
        [
            write_cf_builder.build(),
            ShardCf::new(LOCK_CF),
            ShardCf::new(EXTRA_CF),
        ],
        HashMap::new(),
        Arc::new(vec![]),
        vec![],
        WriteRateLimiter::dummy(),
    );
    shard.set_data(shard_data);
    shard.initial_flushed.store(true, Ordering::SeqCst);
    let id_ver = shard.id_ver();
    trigger_columnar_compact_for_test(&engine, id_ver, CompactionType::ColumnarMajorCompaction);

    let ok = try_wait(|| shard.get_data().columnar_files.len() > 0, 5);
    info!(
        "columnar files count after compaction: {}, files: {:?}",
        shard.get_data().columnar_files.len(),
        shard
            .get_data()
            .columnar_files
            .iter()
            .map(|(lvl, tbl)| (lvl, tbl.id()))
            .collect::<Vec<_>>()
    );
    assert!(ok, "columnar major compaction failed");

    // Verify data.
    assert!(verify_row_data_with_columnar(1, &shard, &schema));
}

#[test]
fn test_columnar_destroy_range() {
    ::test_util::init_log_for_test();
    let schema_loader = Arc::new(TestSchemaLoader::new_with_keyspace_present());
    let schema = schema_loader.get_schema(1, 100).unwrap();
    let (engine, apply_tx) = new_test_engine_for_columnar(schema_loader);
    // Split region.
    prepare_table_region(&engine, &apply_tx);
    let shard_id = 5;
    let shard = engine.get_shard(shard_id).unwrap();
    engine.id_allocator.alloc_id(6).unwrap();

    let l1_table_1 = new_columnar_table(&engine, 4, 1, 100, 100, 900, 300, &schema);
    let l1_table_2 = new_columnar_table(&engine, 5, 1, 100, 0, 800, 400, &schema);
    let l1_table_3 = new_columnar_table(&engine, 6, 1, 100, 1200, 1500, 400, &schema);

    let l2_table_1 = new_columnar_table(&engine, 1, 1, 100, 0, 300, 100, &schema);
    let l2_table_2 = new_columnar_table(&engine, 2, 1, 100, 300, 900, 100, &schema);
    let l2_table_3 = new_columnar_table(&engine, 3, 1, 100, 900, 1200, 100, &schema);

    let shard_data = ShardData::new(
        shard.range.clone(),
        vec![CfTable::new()],
        vec![],
        Arc::new(HashMap::new()),
        [
            ShardCf::new(WRITE_CF),
            ShardCf::new(LOCK_CF),
            ShardCf::new(EXTRA_CF),
        ],
        HashMap::new(),
        Arc::new(vec![
            (COLUMNAR_BASE_LEVEL as usize + 1, l1_table_1),
            (COLUMNAR_BASE_LEVEL as usize + 1, l1_table_2),
            (COLUMNAR_BASE_LEVEL as usize + 1, l1_table_3),
            (COLUMNAR_BASE_LEVEL as usize + 2, l2_table_1),
            (COLUMNAR_BASE_LEVEL as usize + 2, l2_table_2),
            (COLUMNAR_BASE_LEVEL as usize + 2, l2_table_3),
        ]),
        vec![],
        WriteRateLimiter::dummy(),
    );
    shard.set_data(shard_data);
    shard.initial_flushed.store(true, Ordering::SeqCst);

    let id_ver = shard.id_ver();
    // Set del_prefix
    let mut del_prefixes = DeletePrefixes::new_with_inner_key_off(4);
    let mut table_prefix = vec![b't'];
    table_prefix.extend_from_slice(&encode_i64_to_comparable_u64(100).to_be_bytes());
    del_prefixes.merge_prefix_in_place(&[keyspace_prefix(1), table_prefix].concat());
    *shard.pending_ops.write().unwrap() = ShardPendingOperations {
        del_prefixes: Arc::new(del_prefixes),
        truncate_ts: None,
        trim_over_bound: false,
        manual_major_compaction: false,
        manual_major_compaction_columnar: false,
    };
    trigger_columnar_compact_for_test(&engine, id_ver, CompactionType::DestroyRange);

    let ok = try_wait(|| shard.get_data().columnar_files.iter().count() == 0, 5);
    info!(
        "columnar files count after compaction: {}, files: {:?}",
        shard.get_data().columnar_files.len(),
        shard
            .get_data()
            .columnar_files
            .iter()
            .map(|(lvl, tbl)| (lvl, tbl.id()))
            .collect::<Vec<_>>()
    );
    assert!(ok, "columnar destroy compaction failed");
}

#[test]
fn test_columnar_truncate_ts() {
    ::test_util::init_log_for_test();
    let schema_loader = Arc::new(TestSchemaLoader::new_with_keyspace_present());
    let schema = schema_loader.get_schema(1, 100).unwrap();
    let (engine, apply_tx) = new_test_engine_for_columnar(schema_loader);
    // Split region.
    prepare_table_region(&engine, &apply_tx);
    let shard_id = 5;
    let shard = engine.get_shard(shard_id).unwrap();
    engine.id_allocator.alloc_id(6).unwrap();

    let l1_table_1 = new_columnar_table(&engine, 4, 1, 100, 100, 900, 300, &schema);
    let l1_table_2 = new_columnar_table(&engine, 5, 1, 100, 0, 800, 400, &schema);
    let l1_table_3 = new_columnar_table(&engine, 6, 1, 100, 1200, 1500, 400, &schema);

    let l2_table_1 = new_columnar_table(&engine, 1, 1, 100, 0, 300, 100, &schema);
    let l2_table_2 = new_columnar_table(&engine, 2, 1, 100, 300, 900, 100, &schema);
    let l2_table_3 = new_columnar_table(&engine, 3, 1, 100, 900, 1200, 100, &schema);

    let shard_data = ShardData::new(
        shard.range.clone(),
        vec![CfTable::new()],
        vec![],
        Arc::new(HashMap::new()),
        [
            ShardCf::new(WRITE_CF),
            ShardCf::new(LOCK_CF),
            ShardCf::new(EXTRA_CF),
        ],
        HashMap::new(),
        Arc::new(vec![
            (COLUMNAR_BASE_LEVEL as usize + 1, l1_table_1),
            (COLUMNAR_BASE_LEVEL as usize + 1, l1_table_2),
            (COLUMNAR_BASE_LEVEL as usize + 1, l1_table_3),
            (COLUMNAR_BASE_LEVEL as usize + 2, l2_table_1),
            (COLUMNAR_BASE_LEVEL as usize + 2, l2_table_2),
            (COLUMNAR_BASE_LEVEL as usize + 2, l2_table_3),
        ]),
        vec![],
        WriteRateLimiter::dummy(),
    );
    shard.set_data(shard_data);
    shard.initial_flushed.store(true, Ordering::SeqCst);

    let id_ver = shard.id_ver();
    // Set truncate_ts
    *shard.pending_ops.write().unwrap() = ShardPendingOperations {
        del_prefixes: Arc::new(DeletePrefixes::new_with_inner_key_off(4)),
        truncate_ts: Some(TruncateTs::from(200)),
        trim_over_bound: false,
        manual_major_compaction: false,
        manual_major_compaction_columnar: false,
    };
    trigger_columnar_compact_for_test(&engine, id_ver, CompactionType::TruncateTs);

    let ok = try_wait(
        || shard.pending_ops.read().unwrap().truncate_ts.is_none(),
        5,
    );
    info!(
        "columnar files count after compaction: {}, files: {:?}",
        shard.get_data().columnar_files.len(),
        shard
            .get_data()
            .columnar_files
            .iter()
            .map(|(lvl, tbl)| (lvl, tbl.id()))
            .collect::<Vec<_>>()
    );
    assert!(ok, "columnar truncate_ts compaction failed");

    let snap_with_columnar = SnapAccess {
        core: Arc::new(SnapAccessCore::new_with_external_columnar_opt(&shard, true)),
    };
    let mut columnar_iter = snap_with_columnar
        .new_columnar_iterator(&keyspace_prefix(1), &keyspace_prefix(2), &schema)
        .unwrap();
    while columnar_iter.valid() {
        let handle = columnar_iter.get_int(0);
        let version = columnar_iter.get_int(1);
        assert!(handle < 1200 && version == 100);
        columnar_iter.next();
    }
}

#[test]
fn test_columnar_trim_over_bound() {
    ::test_util::init_log_for_test();
    let schema_loader = Arc::new(TestSchemaLoader::new_with_keyspace_present());
    let schema = schema_loader.get_schema(1, 100).unwrap();
    let schema_prev = schema_loader.get_schema(1, 99).unwrap();
    let schema_next = schema_loader.get_schema(1, 101).unwrap();
    let (engine, apply_tx) = new_test_engine_for_columnar(schema_loader);
    // Split region.
    prepare_table_region(&engine, &apply_tx);
    let shard_id = 5;
    let shard = engine.get_shard(shard_id).unwrap();
    engine.id_allocator.alloc_id(8).unwrap();

    let l1_table_1 = new_columnar_table(&engine, 4, 1, 100, 100, 900, 300, &schema);
    let l1_table_2 = new_columnar_table(&engine, 5, 1, 100, 0, 800, 400, &schema);
    let l1_table_3 = new_columnar_table(&engine, 6, 1, 100, 1200, 1500, 400, &schema);

    // Add some over bound data.
    let l1_table_4 = new_columnar_table(&engine, 7, 1, 101, 0, 800, 400, &schema_next);
    let l2_table_0 = new_columnar_table(&engine, 0, 1, 99, 0, 300, 100, &schema_prev);
    // End of over bound data.

    let l2_table_1 = new_columnar_table(&engine, 1, 1, 100, 0, 300, 100, &schema);
    let l2_table_2 = new_columnar_table(&engine, 2, 1, 100, 300, 900, 100, &schema);
    let l2_table_3 = new_columnar_table(&engine, 3, 1, 100, 900, 1200, 100, &schema);

    let shard_data = ShardData::new(
        shard.range.clone(),
        vec![CfTable::new()],
        vec![],
        Arc::new(HashMap::new()),
        [
            ShardCf::new(WRITE_CF),
            ShardCf::new(LOCK_CF),
            ShardCf::new(EXTRA_CF),
        ],
        HashMap::new(),
        Arc::new(vec![
            (COLUMNAR_BASE_LEVEL as usize + 1, l1_table_1),
            (COLUMNAR_BASE_LEVEL as usize + 1, l1_table_2),
            (COLUMNAR_BASE_LEVEL as usize + 1, l1_table_3),
            (COLUMNAR_BASE_LEVEL as usize + 1, l1_table_4),
            (COLUMNAR_BASE_LEVEL as usize + 2, l2_table_0),
            (COLUMNAR_BASE_LEVEL as usize + 2, l2_table_1),
            (COLUMNAR_BASE_LEVEL as usize + 2, l2_table_2),
            (COLUMNAR_BASE_LEVEL as usize + 2, l2_table_3),
        ]),
        vec![],
        WriteRateLimiter::dummy(),
    );
    shard.set_data(shard_data);
    shard.initial_flushed.store(true, Ordering::SeqCst);

    let id_ver = shard.id_ver();
    // Set trim_over_bound
    *shard.pending_ops.write().unwrap() = ShardPendingOperations {
        del_prefixes: Arc::new(DeletePrefixes::new_with_inner_key_off(4)),
        truncate_ts: None,
        trim_over_bound: true,
        manual_major_compaction: false,
        manual_major_compaction_columnar: false,
    };
    trigger_columnar_compact_for_test(&engine, id_ver, CompactionType::TrimOverBound);

    let ok = try_wait(
        || shard.pending_ops.read().unwrap().trim_over_bound == false,
        5,
    );
    info!(
        "columnar files count after compaction: {}, files: {:?}",
        shard.get_data().columnar_files.len(),
        shard
            .get_data()
            .columnar_files
            .iter()
            .map(|(lvl, tbl)| (lvl, tbl.id()))
            .collect::<Vec<_>>()
    );
    assert!(ok, "columnar trim_over_bound compaction failed");

    assert!(shard.get_data().columnar_files.len() == 6);
}

#[test]
fn test_columnar_union_iterate() {
    ::test_util::init_log_for_test();
    let schema_loader = Arc::new(TestSchemaLoader::new_with_keyspace_present());
    let schema = schema_loader.get_schema(1, 100).unwrap();
    let (engine, apply_tx) = new_test_engine_for_columnar(schema_loader);
    // Split region.
    prepare_table_region(&engine, &apply_tx);
    let shard_id = 5;

    {
        let wb = load_data_for_columnar(1, shard_id, &schema, 0, 600, 100, 0.0);
        write_data(wb, &apply_tx);
    }
    let shard = engine.get_shard(5).unwrap();
    let id_ver = shard.id_ver();
    // Trigger flush with columnar.
    trigger_columnar_compact_for_test(&engine, id_ver, CompactionType::Flush);
    // Wait flush done.
    let ok = try_wait(
        || {
            shard.get_data().mem_tbls.len() == 1
                && shard.get_data().mem_tbls[0].is_empty()
                && !shard.get_data().columnar_files.is_empty()
        },
        5,
    );
    info!("mem_tbls count: {:?}", shard.get_data().mem_tbls.len());
    assert!(ok, "flush failed");
    // Write more data to mem_tbls.
    {
        let wb = load_data_for_columnar(1, shard_id, &schema, 300, 900, 200, 0.0);
        write_data(wb, &apply_tx);
    }
    // Delete some data.
    {
        let wb = del_data_for_columnar(1, shard_id, schema.table_id, 100, 200, 300);
        write_data(wb, &apply_tx);
    }
    // Verify data in row with columnar.
    let ok = verify_row_data_with_columnar(1, &shard, &schema);
    assert!(ok);
}

fn trigger_columnar_compact_for_test(engine: &Engine, id_ver: IdVer, compact_tp: CompactionType) {
    let shard = engine.get_shard_with_ver(id_ver.id, id_ver.ver).unwrap();
    match compact_tp {
        CompactionType::Flush => {
            // Memtable flush to COLUMNAR_BASE_LEVEL.
            engine.trigger_flush(&shard).unwrap();
        }
        CompactionType::ColumnarBaseCompaction => {
            // Columnar base compaction.
            // COLUMNAR_BASE_LEVEL -> COLUMNAR_BASE_LEVEL + 1
            *shard.compaction_priority.write().unwrap() =
                Some(CompactionPriority::ColumnarBase { score: 2.0 });
            engine.trigger_compact(id_ver);
            info!("trigger columnar base compaction {}", shard.tag());
        }
        CompactionType::ColumnarCompaction => {
            // Columnar compaction.
            // COLUMNAR_BASE_LEVEL + 1 -> COLUMNAR_BASE_LEVEL + 2
            *shard.compaction_priority.write().unwrap() = Some(CompactionPriority::Columnar {
                score: 2.0,
                level: COLUMNAR_BASE_LEVEL as usize + 1,
            });
            engine.trigger_compact(id_ver);
        }
        CompactionType::ColumnarMajorCompaction => {
            // Columnar major compaction.
            *shard.compaction_priority.write().unwrap() =
                Some(CompactionPriority::ColumnarMajor { score: 2.0 });
            engine.trigger_compact(id_ver);
        }
        CompactionType::DestroyRange => {
            *shard.compaction_priority.write().unwrap() = Some(CompactionPriority::DestroyRange);
            engine.trigger_compact(id_ver);
        }
        CompactionType::TruncateTs => {
            *shard.compaction_priority.write().unwrap() = Some(CompactionPriority::TruncateTs);
            engine.trigger_compact(id_ver);
        }
        CompactionType::TrimOverBound => {
            *shard.compaction_priority.write().unwrap() = Some(CompactionPriority::TrimOverBound);
            engine.trigger_compact(id_ver);
        }
    }
}
fn prepare_table_region(engine: &TestEngine, apply_tx: &mpsc::Sender<ApplyTask>) {
    // Split keyspace 1
    let keyspace_1_prefix = keyspace_prefix(1);
    let mut table_100_prefix = keyspace_1_prefix.clone();
    table_100_prefix.extend_from_slice(&vec![b't']);
    table_100_prefix.extend_from_slice(encode_i64_to_comparable_u64(100).to_be_bytes().as_slice());
    let mut table_101_prefix = keyspace_1_prefix.clone();
    table_101_prefix.extend_from_slice(&vec![b't']);
    table_101_prefix.extend_from_slice(encode_i64_to_comparable_u64(101).to_be_bytes().as_slice());
    let split_keys = vec![keyspace_prefix(1), keyspace_prefix(2)];
    let mut splitter = Splitter::new(1, 1, split_keys, apply_tx.clone());
    let handle = thread::spawn(move || {
        splitter.run();
    });
    assert!(try_wait(|| engine.shards.len() == 3, 2));
    let split_keys = vec![table_100_prefix, table_101_prefix];
    let shard = engine.get_shard(3).unwrap();
    let mut table_splitter = Splitter::new(3, shard.ver, split_keys, apply_tx.clone());
    let table_splitter_handle = thread::spawn(move || {
        table_splitter.run();
    });
    let ok = try_wait(|| engine.shards.len() == 5, 2);
    assert!(ok, "split failed");

    handle.join().unwrap();
    table_splitter_handle.join().unwrap();
}

fn load_data_for_columnar(
    keyspace_id: u32,
    region_id: u64,
    schema: &Schema,
    start_handle: i64,
    end_handle: i64,
    version: u64,
    null_percentage: f64,
) -> WriteBatch {
    let mut wb = WriteBatch::new(region_id, 4);
    let keyspace_prefix = keyspace_prefix(keyspace_id);
    for handle in start_handle..end_handle {
        let is_null = random_bool(null_percentage);
        let mut columns = vec![];
        for col in &schema.columns[3..] {
            columns.push((col.0, is_null, random_vec()));
        }
        let (key, val) = encode_row(schema.table_id, handle, columns);
        let outer_key = [keyspace_prefix.as_slice(), &key].concat();
        wb.put(WRITE_CF, &outer_key, &val, 0, &[], version);
    }
    wb
}

fn del_data_for_columnar(
    keyspace_id: u32,
    region_id: u64,
    table_id: i64,
    start_handle: i64,
    end_handle: i64,
    version: u64,
) -> WriteBatch {
    let mut wb = WriteBatch::new(region_id, 4);
    let keyspace_prefix = keyspace_prefix(keyspace_id);
    let decoder = RowDecoder {};
    for handle in start_handle..end_handle {
        let key = decoder.encode_row_key(table_id, handle);
        let outer_key = [keyspace_prefix.as_slice(), &key].concat();
        wb.put(WRITE_CF, &outer_key, &[], 0, &[], version);
    }
    wb
}

fn new_columnar_table(
    engine: &Engine,
    file_id: u64,
    keyspace_id: u32,
    table_id: i64,
    start_handle: i64,
    end_handle: i64,
    version: u64,
    schema: &Schema,
) -> ColumnarFile {
    let fs = engine.fs.clone();

    let mut builder = ColumnarTableBuilder::new_for_compaction(keyspace_id, file_id, &vec![]);
    builder.change_table(table_id, Some(schema.clone()));
    for handle in start_handle..end_handle {
        builder.update_handle(handle);
        builder.update_max_ts(version as u64);
        builder.current_builder.columns[0].append_int(handle);
        builder.current_builder.columns[1].append_int(version as i64);
        builder.current_builder.columns[2].append_deleted(COLUMN_NORMAL_FLAG);
        builder.current_builder.columns[3].append_bytes(random_vec().as_slice());
    }
    let data = builder.finish();

    let opts = dfs::Options::new(1, 1);
    let runtime = fs.get_runtime();
    runtime
        .block_on(fs.create(file_id, data.clone(), opts))
        .unwrap();
    let file = InMemFile::new(file_id, data);
    ColumnarFile::new(Arc::new(file))
}

fn new_table_with_schema(
    engine: &Engine,
    file_id: u64,
    start_handle: i64,
    end_handle: i64,
    version: u64,
    del: bool,
    schema: &Schema,
) -> SsTable {
    let block_size = engine.opts.table_builder_options.block_size;
    let comp_tp = engine.opts.table_builder_options.compression_tps[0];
    let comp_lvl = engine.opts.table_builder_options.compression_lvl;
    let fs = engine.fs.clone();

    let mut builder =
        table::sstable::builder::Builder::new(file_id, block_size, comp_tp, comp_lvl, None);
    for handle in start_handle..end_handle {
        let mut columns = vec![];
        for col in &schema.columns[COL_ID_OFFSET..] {
            columns.push((col.0, false, random_vec()));
        }
        let (key, val) = encode_row(schema.table_id, handle, columns);
        let value = if del {
            table::Value::new_with_meta_version(BIT_DELETE, version, 0, &[])
        } else {
            table::Value::new_with_meta_version(0, version, 0, &val)
        };
        builder.add(InnerKey::from_inner_buf(&key), &value, None);
    }

    let mut data_buf = Vec::new();
    builder.finish(0, &mut data_buf);
    let data = Bytes::from(data_buf);
    let opts = dfs::Options::new(1, 1);
    let runtime = fs.get_runtime();
    runtime
        .block_on(fs.create(file_id, data.clone(), opts))
        .unwrap();
    let file = InMemFile::new(file_id, data);
    SsTable::new(Arc::new(file), None, true, None).unwrap()
}

fn random_bool(probability: f64) -> bool {
    let mut rng = rand::thread_rng();
    rng.gen_bool(probability)
}

fn random_vec() -> Vec<u8> {
    let mut rng = rand::thread_rng();
    let size = rng.gen_range(5..20);
    let mut vec = Vec::with_capacity(size);
    for _ in 0..size {
        vec.push(rng.gen());
    }
    vec
}

fn keyspace_prefix(keyspace_id: u32) -> Vec<u8> {
    let mut prefix = keyspace_id.to_be_bytes().to_vec();
    prefix[0] = b'x';
    prefix
}

fn verify_row_data_with_columnar(keyspace_id: u32, shard: &Arc<Shard>, schema: &Schema) -> bool {
    let snap = SnapAccess::new(shard);

    let snap_with_columnar = SnapAccess {
        core: Arc::new(SnapAccessCore::new_with_external_columnar_opt(shard, true)),
    };
    let mut row_iter = snap.new_iterator(WRITE_CF, false, true, Some(u64::MAX), false);
    let mut columnar_iter = snap_with_columnar
        .new_columnar_iterator(
            &keyspace_prefix(keyspace_id),
            &keyspace_prefix(keyspace_id + 1),
            schema,
        )
        .unwrap();
    let lower_bound = keyspace_prefix(keyspace_id);
    row_iter.seek(&lower_bound);
    columnar_iter.seek(0);
    let row_decoder = RowDecoder {};
    while row_iter.valid() && columnar_iter.valid() {
        if let Some((_, handle)) = row_decoder.parse_row_key(&row_iter.key()[4..]) {
            assert_eq!(handle, columnar_iter.current_handle());
            if row_iter.val().is_empty() {
                assert!(columnar_iter.is_user_deleted());
                row_iter.next();
                columnar_iter.next();
                continue;
            }
            let row_slice = RowSlice::from_bytes(row_iter.val()).unwrap();
            if let Some((start, end)) = row_slice.search_in_non_null_ids(1 as i64).unwrap() {
                let col_val = &row_slice.values()[start..end];
                assert_eq!(col_val, columnar_iter.get_bytes(COL_ID_OFFSET));
            } else {
                assert!(columnar_iter.get_bytes(COL_ID_OFFSET).is_empty());
            }
        }
        row_iter.next();
        columnar_iter.next();
    }
    !row_iter.valid() && !columnar_iter.valid()
}

#[test]
fn test_txn_file() {
    ::test_util::init_log_for_test();
    let (engine, tx) = new_test_engine();
    let chunk_id = 200;
    build_txn_chunk(&engine, 200, 300, chunk_id);
    let mut wb = WriteBatch::new(1, 0);
    let txn_file_refs = make_txn_file_refs(1000, 200, make_lock_prefix(200), vec![]);
    wb.set_property(TXN_FILE_REF, &txn_file_refs);
    write_data(wb, &tx);
    verify_lock(&engine, 200, 300);

    // rollback the txn file.
    let txn_file_refs = make_txn_file_refs(1000, 200, vec![], make_user_meta(1000, 0));
    let mut wb = WriteBatch::new(1, 0);
    wb.set_property(TXN_FILE_REF, &txn_file_refs);
    write_data(wb, &tx);
    let shard = engine.get_shard(1).unwrap();
    assert!(shard.get_property(TXN_FILE_REF).unwrap().is_empty());
    assert!(shard.get_txn_chunks().is_empty());

    // concurrent txn files.
    let txn1_chunk_id = 201;
    build_txn_chunk(&engine, 200, 300, txn1_chunk_id);
    let txn1_start_ts = 1003;
    let txn1_lock = make_txn_file_refs(
        txn1_start_ts,
        txn1_chunk_id,
        make_lock_prefix(txn1_start_ts),
        vec![],
    );
    let mut wb = WriteBatch::new(1, 0);
    wb.set_property(TXN_FILE_REF, &txn1_lock);
    write_data(wb, &tx);
    let txn2_chunk_id = 202;
    build_txn_chunk(&engine, 300, 400, txn2_chunk_id);
    let txn2_start_ts = 1004;
    let txn2_lock = make_txn_file_refs(
        txn2_start_ts,
        txn2_chunk_id,
        make_lock_prefix(txn2_start_ts),
        vec![],
    );
    let mut wb = WriteBatch::new(1, 0);
    wb.set_property(TXN_FILE_REF, &txn2_lock);
    write_data(wb, &tx);
    verify_lock(&engine, 200, 400);

    let txn1_commit = make_txn_file_refs(
        txn1_start_ts,
        txn1_chunk_id,
        vec![],
        make_user_meta(txn1_start_ts, txn1_start_ts + 2),
    );
    let mut wb = WriteBatch::new(1, 0);
    wb.set_property(TXN_FILE_REF, &txn1_commit);
    write_data(wb, &tx);
    verify_write(&engine, 200, 300);
    verify_lock(&engine, 300, 400);

    let conflict_chunk_id = 203;
    let conflict_start_ts = 999;
    build_txn_chunk(&engine, 250, 350, conflict_chunk_id);
    engine.txn_chunk_mgr.prepare(conflict_chunk_id).unwrap();
    let conflict_chunk = engine.txn_chunk_mgr.get(conflict_chunk_id).unwrap();
    let conflict_ctx = TxnCtx::new(
        vec![].into(),
        make_lock_prefix(conflict_start_ts).into(),
        conflict_start_ts,
    );
    let conflict_txn_file = TxnFile::new(
        TxnFileId::new(1, 1, conflict_start_ts),
        vec![conflict_chunk],
        conflict_ctx,
    )
    .unwrap();
    let snap = engine.get_snap_access(1).unwrap();
    let (key, um) = snap
        .get_txn_file_conflict_write(&conflict_txn_file)
        .unwrap();
    assert_eq!(key, i_to_key(250, 0).into_bytes());
    assert_eq!(um.start_ts, txn1_start_ts);
    let (key, lock) = snap.get_txn_file_conflict_lock(&conflict_txn_file).unwrap();
    assert_eq!(key, i_to_key(300, 0).into_bytes());
    assert_eq!(lock.ts.into_inner(), txn2_start_ts);

    let mut flushed = false;
    for _ in 0..10 {
        let shard = engine.get_shard(1).unwrap();
        let prop_val = shard.get_property(TXN_FILE_REF).unwrap();
        let mut txn_file_refs = TxnFileRefs::default();
        txn_file_refs.merge_from_bytes(&prop_val).unwrap();
        if txn_file_refs.get_txn_file_refs().len() == 1 {
            assert_eq!(txn_file_refs.get_txn_file_refs()[0].start_ts, txn2_start_ts);
            flushed = true;
            break;
        }
        thread::sleep(Duration::from_secs(1));
    }
    assert!(flushed);
    verify_write(&engine, 200, 300);
    verify_lock(&engine, 300, 400);

    let txn2_commit = make_txn_file_refs(
        txn2_start_ts,
        txn2_chunk_id,
        vec![],
        make_user_meta(txn2_start_ts, txn2_start_ts + 2),
    );
    let mut wb = WriteBatch::new(1, 0);
    wb.set_property(TXN_FILE_REF, &txn2_commit);
    write_data(wb, &tx);
    verify_write(&engine, 200, 400);
    flushed = false;
    for _ in 0..10 {
        let shard = engine.get_shard(1).unwrap();
        let prop_val = shard.get_property(TXN_FILE_REF).unwrap();
        if prop_val.is_empty() {
            flushed = true;
            break;
        }
        thread::sleep(Duration::from_secs(1));
    }
    assert!(flushed);
    verify_write(&engine, 200, 400);
}

fn build_txn_chunk(engine: &TestEngine, start: usize, end: usize, id: u64) {
    let mut chunk_builder = TxnChunkBuilder::new(10);
    for i in start..end {
        let key_str = i_to_key(i as i32, 0);
        chunk_builder.add_entry(key_str.as_bytes(), OP_PUT, key_str.as_bytes());
    }
    let mut buf = vec![];
    chunk_builder.finish(&mut buf);
    let runtime = engine.fs.get_runtime();
    let fs = engine.fs.clone();
    runtime
        .block_on(fs.create_txn_chunk(id, buf.into()))
        .unwrap();
}

fn make_txn_file_refs(
    start_ts: u64,
    chunk_id: u64,
    lock_prefix: Vec<u8>,
    user_meta: Vec<u8>,
) -> Vec<u8> {
    let mut txn_file_ref = TxnFileRef::new();
    txn_file_ref.set_chunk_ids(vec![chunk_id]);
    txn_file_ref.set_shard_ver(1);
    txn_file_ref.set_start_ts(start_ts);
    if !lock_prefix.is_empty() {
        txn_file_ref.set_lock_val_prefix(lock_prefix);
    }
    if !user_meta.is_empty() {
        txn_file_ref.set_user_meta(user_meta);
    }
    let mut txn_file_refs = TxnFileRefs::new();
    txn_file_refs.mut_txn_file_refs().push(txn_file_ref);
    txn_file_refs.write_to_bytes().unwrap()
}

fn make_lock_prefix(start_ts: u64) -> Vec<u8> {
    let min_commit_ts = start_ts + 1;
    let mut lock = txn_types::Lock::new(
        txn_types::LockType::Put,
        b"key".to_vec(),
        start_ts.into(),
        3000,
        None,
        0.into(),
        100,
        min_commit_ts.into(),
    );
    lock.is_txn_file = true;
    lock.to_bytes()
}

fn make_user_meta(start_ts: u64, commit_ts: u64) -> Vec<u8> {
    UserMeta::new(start_ts, commit_ts).to_array().to_vec()
}

fn verify_lock(engine: &TestEngine, start: usize, end: usize) {
    let snap = engine.get_snap_access(1).unwrap();
    for i in start..end {
        let key = i_to_key(i as i32, 0);
        let item = snap.get(LOCK_CF, key.as_bytes(), 0);
        assert!(item.is_valid());
        let lock = txn_types::Lock::parse(item.get_value()).unwrap();
        assert_eq!(lock.primary, b"key".to_vec());
        assert!(lock.is_txn_file);
        assert_eq!(lock.short_value.unwrap().as_slice(), key.as_bytes());
    }
    let mut it = snap.new_iterator(LOCK_CF, false, false, None, false);
    it.rewind();
    let mut i = start;
    while it.valid() {
        let lock = txn_types::Lock::parse(it.val()).unwrap();
        let key = i_to_key(i as i32, 0);
        assert_eq!(lock.short_value.unwrap().as_slice(), key.as_bytes());
        it.next();
        i += 1;
    }
    assert_eq!(i, end);
}

fn verify_write(engine: &TestEngine, start: usize, end: usize) {
    let snap = engine.get_snap_access(1).unwrap();
    for i in start..end {
        let key = i_to_key(i as i32, 0);
        let item = snap.get(WRITE_CF, key.as_bytes(), u64::MAX);
        assert_eq!(item.get_value(), key.as_bytes());
    }
    let mut it = snap.new_iterator(WRITE_CF, false, false, None, false);
    it.rewind();
    let mut i = start;
    while it.valid() {
        let key = i_to_key(i as i32, 0);
        assert_eq!(it.val(), key.as_bytes());
        it.next();
        i += 1;
    }
    assert_eq!(i, end);
}

#[derive(Clone)]
struct TestMetaChangeListener {
    sender: mpsc::Sender<pb::ChangeSet>,
}

impl MetaChangeListener for TestMetaChangeListener {
    fn on_change_set(&self, cs: pb::ChangeSet) {
        info!("on meta change listener, cs {:?}", cs);
        self.sender.send(cs).unwrap();
    }
}

#[derive(Clone)]
struct EngineTester {
    core: Arc<EngineTesterCore>,
}

impl Deref for EngineTester {
    type Target = EngineTesterCore;
    fn deref(&self) -> &Self::Target {
        &self.core
    }
}

impl EngineTester {
    fn new(enable_inner_key_off: bool, block_size: usize) -> Self {
        let initial_cs = new_initial_cs();
        let initial_meta = ShardMeta::new(1, &initial_cs);
        let metas = dashmap::DashMap::new();
        metas.insert(1, Arc::new(initial_meta));
        let tmp_dir = TempDir::new().unwrap();
        let opts = new_test_options(tmp_dir.path(), enable_inner_key_off, block_size);
        let config = KvEngineConfig::default();

        Self {
            core: Arc::new(EngineTesterCore {
                _tmp_dir: tmp_dir,
                metas,
                fs: Arc::new(InMemFs::new()),
                opts: Arc::new(opts),
                config,
                id: AtomicU64::new(0),
            }),
        }
    }
}

struct EngineTesterCore {
    _tmp_dir: TempDir,
    metas: dashmap::DashMap<u64, Arc<ShardMeta>>,
    fs: Arc<dfs::InMemFs>,
    opts: Arc<Options>,
    config: KvEngineConfig,
    id: AtomicU64,
}

impl MetaIterator for EngineTester {
    fn iterate<F>(&mut self, mut f: F) -> Result<()>
    where
        F: FnMut(kvenginepb::ChangeSet),
    {
        for meta in &self.metas {
            f(meta.value().to_change_set())
        }
        Ok(())
    }

    fn engine_id(&self) -> u64 {
        1
    }
}

impl RecoverHandler for EngineTester {
    fn recover(&self, _engine: &Engine, _shard: &Arc<Shard>, _info: &ShardMeta) -> Result<()> {
        Ok(())
    }
}

impl IdAllocator for EngineTesterCore {
    fn alloc_id(&self, count: usize) -> Result<Vec<u64>> {
        let start_id = self
            .id
            .fetch_add(count as u64, std::sync::atomic::Ordering::Relaxed)
            + 1;
        let end_id = start_id + count as u64;
        let mut ids = Vec::with_capacity(count);
        for id in start_id..end_id {
            ids.push(id);
        }
        Ok(ids)
    }
}

struct MetaListener {
    applier_tx: mpsc::Sender<ApplyTask>,
    meta_rx: mpsc::Receiver<pb::ChangeSet>,
}

impl MetaListener {
    fn new(meta_rx: mpsc::Receiver<pb::ChangeSet>, applier_tx: mpsc::Sender<ApplyTask>) -> Self {
        Self {
            meta_rx,
            applier_tx,
        }
    }

    fn run(&self) {
        loop {
            let cs = unwrap_or_return!(self.meta_rx.recv(), "meta_listener_a");
            let (tx, rx) = mpsc::bounded(1);
            let task = ApplyTask::new_cs(cs, tx);
            self.applier_tx.send(task).unwrap();
            let res = unwrap_or_return!(rx.recv(), "meta_listener_b");
            unwrap_or_return!(res, "meta_listener_c");
        }
    }
}

struct Applier {
    engine: Engine,
    task_rx: mpsc::Receiver<ApplyTask>,
}

impl Applier {
    fn new(engine: Engine, task_rx: mpsc::Receiver<ApplyTask>) -> Self {
        Self { engine, task_rx }
    }

    fn run(&self) {
        let mut seq = 2;
        loop {
            let mut task = unwrap_or_return!(self.task_rx.recv(), "apply recv task");
            seq += 1;
            if let Some(wb) = task.wb.as_mut() {
                wb.set_sequence(seq);
                self.engine.write(wb);
            }
            if let Some(mut cs) = task.cs.take() {
                cs.set_sequence(seq);
                if cs.has_split() {
                    let mut ids = vec![];
                    for new_shard in cs.get_split().get_new_shards() {
                        ids.push(new_shard.shard_id);
                    }
                    unwrap_or_return!(self.engine.split(cs, 1), "apply split");
                    for id in ids {
                        let shard = self.engine.get_shard(id).unwrap();
                        shard.set_active(true);
                    }
                    info!("applier executed split");
                } else {
                    self.engine.meta_committed(&cs, false);
                    unwrap_or_return!(
                        self.engine.apply_change_set(
                            self.engine.prepare_change_set(cs, false, None).unwrap()
                        ),
                        "applier apply changeset"
                    );
                }
            }
            task.result_tx.send(Ok(())).unwrap();
        }
    }
}

struct ApplyTask {
    wb: Option<WriteBatch>,
    cs: Option<pb::ChangeSet>,
    result_tx: mpsc::Sender<Result<()>>,
}

impl ApplyTask {
    fn new_cs(cs: pb::ChangeSet, result_tx: mpsc::Sender<Result<()>>) -> Self {
        Self {
            wb: None,
            cs: Some(cs),
            result_tx,
        }
    }

    fn new_wb(wb: WriteBatch, result_tx: mpsc::Sender<Result<()>>) -> Self {
        Self {
            wb: Some(wb),
            cs: None,
            result_tx,
        }
    }
}

struct Splitter {
    apply_sender: mpsc::Sender<ApplyTask>,
    keys: Vec<Vec<u8>>,
    shard_ver: u64,
    shard_id: u64,
    next_id: u64,
}

#[allow(dead_code)]
impl Splitter {
    fn new(
        shard_id: u64,
        shard_ver: u64,
        keys: Vec<Vec<u8>>,
        apply_sender: mpsc::Sender<ApplyTask>,
    ) -> Self {
        Self {
            keys,
            apply_sender,
            shard_ver,
            shard_id,
            next_id: shard_id,
        }
    }

    fn run(&mut self) {
        let keys = self.keys.clone();
        for key in keys {
            // thread::sleep(Duration::from_millis(200));
            self.next_id += 1;
            self.split(key.clone(), vec![self.next_id, self.shard_id]);
        }
    }

    fn send_task(&mut self, cs: pb::ChangeSet) {
        let (tx, rx) = mpsc::bounded(1);
        let task = ApplyTask {
            cs: Some(cs),
            wb: None,
            result_tx: tx,
        };
        self.apply_sender.send(task).unwrap();
        let res = unwrap_or_return!(rx.recv(), "splitter recv");
        res.unwrap();
    }

    fn split(&mut self, key: Vec<u8>, new_ids: Vec<u64>) {
        let mut cs = pb::ChangeSet::new();
        cs.set_shard_id(self.shard_id);
        cs.set_shard_ver(self.shard_ver);
        let mut finish_split = pb::Split::new();
        finish_split.set_keys(protobuf::RepeatedField::from_vec(vec![key.clone()]));
        let mut new_shards = Vec::new();
        for new_id in &new_ids {
            let mut new_shard = pb::Properties::new();
            new_shard.set_shard_id(*new_id);
            new_shards.push(new_shard);
        }
        finish_split.set_new_shards(protobuf::RepeatedField::from_vec(new_shards));
        cs.set_split(finish_split);
        self.send_task(cs);
        info!(
            "splitter sent split task to applier, ids {:?} key {:?}",
            new_ids, key
        );
        self.shard_ver += 1;
    }
}

fn new_initial_cs() -> pb::ChangeSet {
    let mut cs = pb::ChangeSet::new();
    cs.set_shard_id(1);
    cs.set_shard_ver(1);
    cs.set_sequence(1);
    let mut snap = pb::Snapshot::new();
    snap.set_base_version(1);
    snap.set_outer_end(GLOBAL_SHARD_END_KEY.to_vec());
    let props = snap.mut_properties();
    props.shard_id = 1;
    cs.set_snapshot(snap);
    cs
}

fn new_test_options(
    path: impl AsRef<Path>,
    enable_inner_key_off: bool,
    block_size: usize,
) -> Options {
    let min_blob_size: u32 = match env::var("MIN_BLOB_SIZE") {
        Ok(val) => match val.trim().parse() {
            Ok(n) => n,
            Err(e) => {
                warn!("MIN_BLOB_SIZE=<number>, got {}", e);
                DEF_MIN_BLOB_SIZE
            }
        },
        Err(_) => DEF_MIN_BLOB_SIZE,
    };
    info!("MIN_BLOB_SIZE={}", min_blob_size);
    let mut opts = Options::default();
    opts.local_dir = path.as_ref().to_path_buf();
    opts.base_size = 64 << 10;
    opts.table_builder_options.block_size = block_size;
    opts.table_builder_options.max_table_size = 8 << 10;
    opts.table_builder_options.flush_split_l0 = true;
    opts.max_mem_table_size = 32 << 10; // mem-table size should be much larger than max_table_size.
    opts.num_compactors = 2;
    opts.blob_table_build_options.min_blob_size = min_blob_size;
    opts.max_del_range_delay = Duration::from_secs(1);
    opts.enable_inner_key_offset = enable_inner_key_off;
    opts
}

fn i_to_key(i: i32, min_blob_size: u32) -> String {
    if min_blob_size > 0 {
        // 3 -> strlen("key")
        format!("key{:0>1$}", i, min_blob_size as usize - 3)
    } else {
        format!("key{:0>1$}", i, 6)
    }
}

fn new_table(
    engine: &Engine,
    id: u64,
    begin: usize,
    end: usize,
    version: u64,
    del: bool,
    saved_vals: &mut Vec<Rc<String>>,
) -> SsTable {
    let block_size = engine.opts.table_builder_options.block_size;
    let comp_tp = engine.opts.table_builder_options.compression_tps[0];
    let comp_lvl = engine.opts.table_builder_options.compression_lvl;
    let fs = engine.fs.clone();

    let mut builder =
        table::sstable::builder::Builder::new(id, block_size, comp_tp, comp_lvl, None);
    for i in begin..end {
        let key = i_to_key(i as i32, 0);
        let val = if del {
            table::Value::new_with_meta_version(BIT_DELETE, version, 0, &[])
        } else {
            let val = Rc::new(key.repeat(2));
            // Save the val with Rc, make sure the val_rc stay valid during the iterator
            // liftcycle.
            saved_vals.push(val.clone());
            table::Value::new_with_meta_version(0, version, 0, val.as_bytes())
        };
        builder.add(InnerKey::from_inner_buf(key.as_bytes()), &val, None);
    }
    let mut data_buf = Vec::new();
    builder.finish(0, &mut data_buf);
    let data = Bytes::from(data_buf);
    let opts = dfs::Options::new(1, 1);
    let runtime = fs.get_runtime();
    runtime.block_on(fs.create(id, data.clone(), opts)).unwrap();
    let file = InMemFile::new(id, data);
    SsTable::new(Arc::new(file), None, true, None).unwrap()
}

fn new_l0table_file(
    engine: &Engine,
    id: u64,
    begin: [usize; NUM_CFS],
    end: [usize; NUM_CFS],
    version: u64,
    del: [bool; NUM_CFS],
) -> Arc<dyn File> {
    let block_size = engine.opts.table_builder_options.block_size;
    let fs = engine.fs.clone();

    let mut builder = L0Builder::new(id, block_size, version, None);
    for cf in 0..NUM_CFS {
        for i in begin[cf]..end[cf] {
            let key = i_to_key(i as i32, 0);
            let val = if del[cf] {
                table::Value::new_with_meta_version(BIT_DELETE, version, 0, &[])
            } else {
                table::Value::new_with_meta_version(0, version, 0, key.repeat(2).as_bytes())
            };
            builder.add(cf, InnerKey::from_inner_buf(key.as_bytes()), &val, None);
        }
    }
    let (_, data) = builder.finish();
    let opts = dfs::Options::new(1, 1);
    let runtime = fs.get_runtime();
    runtime.block_on(fs.create(id, data.clone(), opts)).unwrap();
    Arc::new(InMemFile::new(id, data))
}

fn load_data(
    begin: usize,
    end: usize,
    version: u64,
    tx: mpsc::Sender<ApplyTask>,
    min_blob_size: u32,
) {
    let mut wb = WriteBatch::new(1, 0);
    for i in begin..end {
        let key = i_to_key(i as i32, min_blob_size);
        for cf in 0..3 {
            let val = key.repeat(cf + 2);
            let version = if cf == 1 { 0 } else { version };
            wb.put(cf, key.as_bytes(), val.as_bytes(), 0, &[], version);
        }
        if i % 100 == 99 {
            info!("load data {}:{}", i - 99, i);
            write_data(wb, &tx);
            wb = WriteBatch::new(1, 0);
            thread::sleep(Duration::from_millis(10));
        }
    }
    if wb.num_entries() > 0 {
        write_data(wb, &tx);
    }
}

fn write_data(wb: WriteBatch, applier_tx: &mpsc::Sender<ApplyTask>) {
    let (result_tx, result_rx) = mpsc::bounded(1);
    let task = ApplyTask::new_wb(wb, result_tx);
    if let Err(err) = applier_tx.send(task) {
        panic!("{:?}", err);
    }
    result_rx.recv().unwrap().unwrap();
}

fn check_get(
    begin: usize,
    end: usize,
    version: u64,
    cfs: &[usize],
    en: &Engine,
    exist: bool,
    check_version: Option<u64>,
    min_blob_size: u32,
) {
    for i in begin..end {
        let key = i_to_key(i as i32, min_blob_size);
        let shard = get_shard_for_key(key.as_bytes(), en);
        let snap = SnapAccess::new(&shard);
        for &cf in cfs {
            let version = if cf == 1 { 0 } else { version };
            let item = snap.get(cf, key.as_bytes(), version);
            if item.is_valid() {
                if !exist {
                    if item.is_deleted() {
                        continue;
                    }
                    let shard_stats = shard.get_stats();
                    panic!(
                        "got key {}, shard {}:{}, cf {}, stats {:?}",
                        key, shard.id, shard.ver, cf, shard_stats,
                    );
                }
                assert_eq!(item.get_value(), key.repeat(cf + 2).as_bytes());
                if cf != 1 && check_version.is_some() {
                    assert_eq!(item.version, check_version.unwrap());
                }
            } else if exist {
                let shard_stats = shard.get_stats();
                panic!(
                    "failed to get key {}, shard {}, stats {:?}",
                    key,
                    shard.tag(),
                    shard_stats,
                );
            }
        }
    }
}

fn check_iterater(begin: usize, end: usize, en: &Engine) {
    thread::sleep(Duration::from_secs(1));
    for cf in 0..3 {
        let mut i = begin;
        // let ids = vec![2, 3, 4, 5, 1];
        let ids = vec![1];
        for id in ids {
            let shard = en.get_shard(id).unwrap();
            let snap = SnapAccess::new(&shard);
            let mut iter = snap.new_iterator(cf, false, false, None, true);
            iter.seek(shard.outer_start.chunk());
            while iter.valid() {
                if iter.key.chunk() >= shard.outer_end.chunk() {
                    break;
                }
                let key = i_to_key(i as i32, en.opts.blob_table_build_options.min_blob_size);
                assert_eq!(iter.key(), key.as_bytes());
                assert_eq!(iter.val(), key.repeat(cf + 2).as_bytes());
                i += 1;
                iter.next();
            }
        }
        assert_eq!(i, end);
    }
}

fn get_shard_for_key(key: &[u8], en: &Engine) -> Arc<Shard> {
    for id in 1_u64..=5 {
        if let Some(shard) = en.get_shard(id) {
            if shard.overlap_key(InnerKey::from_inner_buf(key)) {
                return shard;
            }
        }
    }
    en.get_shard(1).unwrap()
}

#[must_use]
fn try_wait<F>(f: F, seconds: usize) -> bool
where
    F: Fn() -> bool,
{
    let begin = Instant::now_coarse();
    let timeout = Duration::from_secs(seconds as u64);
    while begin.saturating_elapsed() < timeout {
        if f() {
            return true;
        }
        thread::sleep(Duration::from_millis(100))
    }
    false
}
