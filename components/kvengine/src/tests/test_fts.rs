// Copyright 2025 TiKV Project Authors. Licensed under Apache-2.0.

use std::{io::Cursor, sync::Arc};

use bytes::Bytes;
use clara_fts::{IndexWriterInMemory, MergedFileDecoder, TrackedDirectory};
use futures::executor::block_on;
use tantivy::Directory;
use tidb_query_datatype::codec::table::encode_row_key;
use tikv_util::config::{AbsoluteOrPercentSize, ReadableSize};

use crate::{
    compaction::CompactionPriority,
    dfs,
    dfs::FileType,
    ia::{
        ia_file::IaFile,
        manager::IaManager,
        util::{IaCapacity, IaManagerOptionsBuilder},
    },
    shard::ShardDataBuilder,
    table::{
        file::{File, InMemFile},
        fts::{
            lp_key, CacheType, DedicatedFileBuilder, DedicatedFileBuilderOptions, EDedicatedFile,
            FtsLevels, HBlockCache, IntPk, L0File, L2File, OrderedPkIterator, PackedFile,
            PackedFileBuilder, PackedFileBuilderOptions, PkReader, PkType,
        },
        schema_file::{build_schema_file, SchemaFile},
    },
    tests::{
        keyspace_prefix, new_test_engine_opt, prepare_table_region, try_wait, Splitter, TestEngine,
        DEF_BLOCK_SIZE, KEYSPACE_ID,
    },
    util::{dedicated_summary_to_l2_info, packed_summary_to_l0_info},
    DeletePrefixes, FileMeta, IdVer, DEL_PREFIXES_KEY,
};

#[derive(Clone, Copy)]
struct TestEntry {
    handle: i64,
    version: u64,
    deleted: bool,
}

impl TestEntry {
    const fn new(handle: i64, version: u64, deleted: bool) -> Self {
        Self {
            handle,
            version,
            deleted,
        }
    }
}

#[test]
fn test_fts_trim_overbound() {
    ::test_util::init_log_for_test();
    let keyspace_id = KEYSPACE_ID;
    let table_id = 30;
    let (engine, apply_tx) = new_test_engine_opt(true, DEF_BLOCK_SIZE, "");
    let mut allocate_id = || engine.id_allocator.alloc_id(1).unwrap()[0];
    let shard_id = prepare_table_region(&engine, &apply_tx, keyspace_id, table_id);
    let shard = engine.get_shard(shard_id).unwrap();
    let ia_mgr = new_test_ia_manager(&engine);

    // Build a schema file so shard metadata looks consistent.
    let schema = crate::table::columnar::tests::new_schema(table_id, false);
    let schemas = vec![schema.clone()];
    let schema_version = 10;
    let schema_data = build_schema_file(keyspace_id, schema_version, schemas, 0);
    let fs = engine.fs.clone();
    let schema_file = Arc::new(InMemFile::new(allocate_id(), Bytes::from(schema_data)));
    fs.get_runtime()
        .block_on(fs.create(
            schema_file.id(),
            schema_file.read(0, schema_file.size() as usize).unwrap(),
            dfs::Options::default().with_type(FileType::Schema),
        ))
        .unwrap();
    let schema_file = SchemaFile::open(schema_file).unwrap();

    let packed_entries = vec![
        TestEntry::new(8, 220, false),
        TestEntry::new(11, 210, false),
        TestEntry::new(15, 205, true),
        TestEntry::new(20, 150, false),
        TestEntry::new(35, 120, false),
    ];
    let (l0_id, l0_file) = build_packed_file(
        &engine,
        &mut allocate_id,
        &[
            (table_id, 1, packed_entries.clone()),
            (table_id + 1, 1, packed_entries),
        ],
        500,
    );
    let dedicated_entries = vec![TestEntry::new(5, 300, false), TestEntry::new(6, 290, false)];
    let (_l2_id, l2_file) = build_dedicated_file(
        &engine,
        &mut allocate_id,
        &ia_mgr,
        table_id,
        1,
        &dedicated_entries,
    );
    let (_l2_id_1, l2_file_1) = build_dedicated_file(
        &engine,
        &mut allocate_id,
        &ia_mgr,
        table_id + 1,
        1,
        &dedicated_entries,
    );
    let mut levels = FtsLevels::default();
    levels.track_index(table_id, 1);
    levels.mut_l0(|files| files.push(l0_file));
    levels.insert_l2_file(l2_file);
    levels.insert_l2_file(l2_file_1); // File is out of range and should be removed.
    // TODO: add more cases after suupport split & merge.

    let base_data = shard.get_data();
    let mut builder = ShardDataBuilder::new(base_data);
    builder.set_schema(schema_file.get_version(), 0, Some(schema_file));
    builder.set_columnar_table_ids(vec![table_id]);
    builder.set_fts_levels(levels);
    shard.set_data(builder.build());
    shard
        .initial_flushed
        .store(true, std::sync::atomic::Ordering::SeqCst);

    let shard = engine.get_shard(shard_id).unwrap();
    shard.pending_ops.write().unwrap().trim_over_bound = true;
    *shard.compaction_priority.write().unwrap() = Some(CompactionPriority::TrimOverBound);
    let id_ver = shard.id_ver();
    engine.trigger_compact(id_ver);

    let ok = try_wait(
        || {
            let data = shard.get_data();
            !data.fts_levels.l0().is_empty() && data.fts_levels.l0()[0].id() != l0_id
        },
        10,
    );
    assert!(ok, "fts trim over bound compaction failed");

    let levels = shard.get_data().fts_levels.clone();
    assert_eq!(levels.l2().len(), 1, "l2 files should be removed");
    let rewritten = &levels.l0()[0];
    assert!(
        rewritten.id() != l0_id,
        "packed file should be rewritten with new id"
    );
}

#[test]
fn test_fts_truncate_ts() {
    ::test_util::init_log_for_test();
    let keyspace_id = KEYSPACE_ID;
    let table_id = 40;
    let (engine, apply_tx) = new_test_engine_opt(true, DEF_BLOCK_SIZE, "");
    let mut allocate_id = || engine.id_allocator.alloc_id(1).unwrap()[0];
    let shard_id = prepare_table_region(&engine, &apply_tx, keyspace_id, table_id);
    let shard = engine.get_shard(shard_id).unwrap();

    // Build a schema file so shard metadata looks consistent.
    let schema = crate::table::columnar::tests::new_schema(table_id, false);
    let schemas = vec![schema.clone()];
    let schema_version = 10;
    let schema_data = build_schema_file(keyspace_id, schema_version, schemas, 0);
    let fs = engine.fs.clone();
    let schema_file = Arc::new(InMemFile::new(allocate_id(), Bytes::from(schema_data)));
    fs.get_runtime()
        .block_on(fs.create(
            schema_file.id(),
            schema_file.read(0, schema_file.size() as usize).unwrap(),
            dfs::Options::default().with_type(FileType::Schema),
        ))
        .unwrap();
    let schema_file = SchemaFile::open(schema_file).unwrap();

    shard
        .initial_flushed
        .store(true, std::sync::atomic::Ordering::SeqCst);

    let packed_entries = vec![
        TestEntry::new(10, 300, false),
        TestEntry::new(10, 100, false),
        TestEntry::new(11, 220, true),
        TestEntry::new(11, 150, false),
        TestEntry::new(12, 90, false),
    ];
    let (l0_id, l0_file) = build_packed_file(
        &engine,
        &mut allocate_id,
        &[(table_id, 1, packed_entries)],
        1000,
    );

    let mut levels = FtsLevels::default();
    levels.track_index(table_id, 1);
    levels.mut_l0(|files| files.push(l0_file));

    let mut builder = ShardDataBuilder::new(shard.get_data());
    builder.set_schema(schema_file.get_version(), 0, Some(schema_file));
    builder.set_columnar_table_ids(vec![table_id]);
    builder.set_fts_levels(levels);
    shard.set_data(builder.build());

    shard.pending_ops.write().unwrap().truncate_ts = Some(175);
    *shard.compaction_priority.write().unwrap() = Some(CompactionPriority::TruncateTs);
    let id_ver = shard.id_ver();
    engine.trigger_compact(id_ver);

    let ok = try_wait(
        || {
            let data = shard.get_data();
            !data.fts_levels.l0().is_empty() && data.fts_levels.l0()[0].id() != l0_id
        },
        10,
    );
    assert!(ok, "fts truncate ts compaction failed");

    let rewritten = shard.get_data().fts_levels.l0()[0].clone();
    let handles = collect_packed_handles(&rewritten, table_id);
    assert_eq!(handles, vec![10, 11, 12]);
}

#[test]
fn test_fts_destroy_range() {
    ::test_util::init_log_for_test();
    let keyspace_id = KEYSPACE_ID;
    let table_id = 50;
    let (engine, apply_tx) = new_test_engine_opt(true, DEF_BLOCK_SIZE, "");
    let mut allocate_id = || engine.id_allocator.alloc_id(1).unwrap()[0];
    let shard_id = prepare_table_region(&engine, &apply_tx, keyspace_id, table_id);
    let shard = engine.get_shard(shard_id).unwrap();

    // Build a schema file so shard metadata looks consistent.
    let schema = crate::table::columnar::tests::new_schema(table_id, false);
    let schemas = vec![schema.clone()];
    let schema_version = 10;
    let schema_data = build_schema_file(keyspace_id, schema_version, schemas, 0);
    let fs = engine.fs.clone();
    let schema_file = Arc::new(InMemFile::new(allocate_id(), Bytes::from(schema_data)));
    fs.get_runtime()
        .block_on(fs.create(
            schema_file.id(),
            schema_file.read(0, schema_file.size() as usize).unwrap(),
            dfs::Options::default().with_type(FileType::Schema),
        ))
        .unwrap();
    let schema_file = SchemaFile::open(schema_file).unwrap();

    shard
        .initial_flushed
        .store(true, std::sync::atomic::Ordering::SeqCst);

    let entries = vec![
        TestEntry::new(10, 200, false),
        TestEntry::new(11, 180, true),
        TestEntry::new(12, 170, false),
        TestEntry::new(13, 160, false),
    ];
    let (l0_id, l0_file) = build_packed_file(
        &engine,
        &mut allocate_id,
        &[(table_id, 1, entries.clone())],
        600,
    );
    let ia_mgr = new_test_ia_manager(&engine);
    let l2_entries = vec![
        TestEntry::new(20, 200, false),
        TestEntry::new(21, 180, true),
        TestEntry::new(22, 170, false),
        TestEntry::new(23, 160, false),
    ];
    let (l2_id, l2_file) =
        build_dedicated_file(&engine, &mut allocate_id, &ia_mgr, table_id, 1, &l2_entries);
    let mut levels = FtsLevels::default();
    levels.track_index(table_id, 1);
    levels.mut_l0(|files| files.push(l0_file));
    levels.insert_l2_file(l2_file);
    let mut builder = ShardDataBuilder::new(shard.get_data());
    builder.set_schema(schema_file.get_version(), 0, Some(schema_file));
    builder.set_columnar_table_ids(vec![table_id]);
    builder.set_fts_levels(levels);
    shard.set_data(builder.build());

    let mut del_prefixes = DeletePrefixes::new_with_keyspace_id(keyspace_id);
    del_prefixes.merge_prefix_in_place(&outer_row_key(keyspace_id, table_id, 12));
    del_prefixes.merge_prefix_in_place(&outer_row_key(keyspace_id, table_id, 22));
    shard.pending_ops.write().unwrap().del_prefixes = Arc::new(del_prefixes.clone());
    shard.set_property(DEL_PREFIXES_KEY, &del_prefixes.marshal());
    *shard.compaction_priority.write().unwrap() = Some(CompactionPriority::DestroyRange);
    let id_ver = shard.id_ver();
    engine.trigger_compact(id_ver);

    let ok = try_wait(
        || {
            let data = shard.get_data();
            !data.fts_levels.l0().is_empty()
                && data.fts_levels.l0()[0].id() != l0_id
                && data
                    .fts_levels
                    .l2()
                    .iter()
                    .any(|(_, files)| files.iter().any(|f| f.id() != l2_id))
        },
        10,
    );
    assert!(ok, "fts destroy range compaction failed");

    let rewritten_l0 = shard.get_data().fts_levels.l0()[0].clone();
    let handles = collect_packed_handles(&rewritten_l0, table_id);
    assert_eq!(handles, vec![10, 11, 13]);

    let rewritten_l2 = shard
        .get_data()
        .fts_levels
        .l2()
        .iter()
        .next()
        .unwrap()
        .1
        .first()
        .unwrap()
        .clone();
    let handles = collect_dedicated_handles(&rewritten_l2);
    assert_eq!(handles, vec![20, 21, 23]);
}

#[test]
fn test_fts_intra_l2_compaction_merges_files() {
    ::test_util::init_log_for_test();
    let keyspace_id = KEYSPACE_ID;
    let table_id = 60;
    let index_id = 5;
    let (engine, apply_tx) = new_test_engine_opt(true, DEF_BLOCK_SIZE, "");
    let mut allocate_id = || engine.id_allocator.alloc_id(1).unwrap()[0];
    let shard_id = prepare_table_region(&engine, &apply_tx, keyspace_id, table_id);
    let shard = engine.get_shard(shard_id).unwrap();
    let ia_mgr = new_test_ia_manager(&engine);

    // Build a schema file so shard metadata looks consistent.
    let schema = crate::table::columnar::tests::new_schema(table_id, false);
    let schemas = vec![schema.clone()];
    let schema_version = 10;
    let schema_data = build_schema_file(keyspace_id, schema_version, schemas, 0);
    let fs = engine.fs.clone();
    let schema_file = Arc::new(InMemFile::new(allocate_id(), Bytes::from(schema_data)));
    fs.get_runtime()
        .block_on(fs.create(
            schema_file.id(),
            schema_file.read(0, schema_file.size() as usize).unwrap(),
            dfs::Options::default().with_type(FileType::Schema),
        ))
        .unwrap();
    let schema_file = SchemaFile::open(schema_file).unwrap();
    shard
        .initial_flushed
        .store(true, std::sync::atomic::Ordering::SeqCst);

    let lp_key_bytes = lp_key(table_id, index_id).to_vec();

    // Prepare multiple dedicated files for the same logical partition.
    let l2_entries_a = vec![TestEntry::new(3, 120, false), TestEntry::new(5, 80, false)];
    let (file_id_a, file_a) = build_dedicated_file(
        &engine,
        &mut allocate_id,
        &ia_mgr,
        table_id,
        index_id,
        &l2_entries_a,
    );

    let l2_entries_b = vec![TestEntry::new(3, 110, true), TestEntry::new(6, 90, false)];
    let (file_id_b, file_b) = build_dedicated_file(
        &engine,
        &mut allocate_id,
        &ia_mgr,
        table_id,
        index_id,
        &l2_entries_b,
    );

    let l2_entries_c = vec![TestEntry::new(7, 70, false)];
    let (file_id_c, file_c) = build_dedicated_file(
        &engine,
        &mut allocate_id,
        &ia_mgr,
        table_id,
        index_id,
        &l2_entries_c,
    );

    let mut levels = FtsLevels::default();
    levels.track_index(table_id, index_id);
    levels.insert_l2_file(file_a);
    levels.insert_l2_file(file_b);
    levels.insert_l2_file(file_c);

    let mut builder = ShardDataBuilder::new(shard.get_data());
    builder.set_schema(schema_file.get_version(), 0, Some(schema_file));
    builder.set_columnar_table_ids(vec![table_id]);
    builder.set_fts_levels(levels);
    shard.set_data(builder.build());

    let mut expected_ids = vec![file_id_a, file_id_b, file_id_c];
    expected_ids.sort_unstable();
    let priority = shard
        .test_get_fts_l2_compact_priority()
        .expect("l2 compaction priority must exist");
    let source_ids = match &priority {
        CompactionPriority::FtsCompactL2 { lp_key, file_ids } => {
            assert_eq!(lp_key.as_slice(), lp_key_bytes.as_slice());
            let mut picked = file_ids.clone();
            picked.sort_unstable();
            assert_eq!(picked, expected_ids);
            file_ids.clone()
        }
        other => panic!("unexpected priority {:?}", other),
    };
    *shard.compaction_priority.write().unwrap() = Some(priority);

    let id_ver = shard.id_ver();
    engine.trigger_compact(id_ver);

    let expected_docs = (l2_entries_a.len() + l2_entries_b.len() + l2_entries_c.len()) as u64;

    let merged_ready = try_wait(
        || {
            let data = shard.get_data();
            let Some(files) = data.fts_levels.l2().get(&lp_key_bytes) else {
                return false;
            };
            if files.len() != 1 {
                return false;
            }
            let new_id = files[0].id();
            !source_ids.contains(&new_id) && files[0].props().get_pk_total() == expected_docs
        },
        20,
    );
    assert!(
        merged_ready,
        "fts intra-l2 compaction should output a single merged file"
    );

    let data = shard.get_data();
    let merged_file = data
        .fts_levels
        .l2()
        .get(&lp_key_bytes)
        .and_then(|files| files.first())
        .cloned()
        .expect("merged file should exist");

    let rows = collect_dedicated_rows(&merged_file);
    assert_eq!(
        rows,
        vec![
            (3, 120, false),
            (3, 110, true),
            (5, 80, false),
            (6, 90, false),
            (7, 70, false),
        ]
    );
}

#[test]
fn test_fts_split() {
    ::test_util::init_log_for_test();

    let keyspace_id = KEYSPACE_ID;
    let table_id = 60;
    let (engine, apply_tx) = new_test_engine_opt(true, DEF_BLOCK_SIZE, "");
    let mut allocate_id = || engine.id_allocator.alloc_id(1).unwrap()[0];
    let shard_id = prepare_table_region(&engine, &apply_tx, keyspace_id, table_id);
    let shard = engine.get_shard(shard_id).unwrap();
    let ia_mgr = new_test_ia_manager(&engine);

    // Build a schema file so shard metadata looks consistent.
    let schema = crate::table::columnar::tests::new_schema(table_id, false);
    let schemas = vec![schema.clone()];
    let schema_version = 10;
    let schema_data = build_schema_file(keyspace_id, schema_version, schemas, 0);
    let fs = engine.fs.clone();
    let schema_file = Arc::new(InMemFile::new(allocate_id(), Bytes::from(schema_data)));
    fs.get_runtime()
        .block_on(fs.create(
            schema_file.id(),
            schema_file.read(0, schema_file.size() as usize).unwrap(),
            dfs::Options::default().with_type(FileType::Schema),
        ))
        .unwrap();
    let schema_file = SchemaFile::open(schema_file).unwrap();

    // Create packed file with entries spanning a range (handles 10-90)
    // L0 file covering low range (handles 10-40)
    let packed_entries_low = vec![
        TestEntry::new(10, 200, false),
        TestEntry::new(20, 190, false),
        TestEntry::new(30, 180, false),
        TestEntry::new(40, 170, false),
    ];
    let (l0_id_low, l0_file_low) = build_packed_file(
        &engine,
        &mut allocate_id,
        &[(table_id, 1, packed_entries_low)],
        500,
    );
    // L0 file covering high range (handles 60-90)
    let packed_entries_high = vec![
        TestEntry::new(60, 160, false),
        TestEntry::new(70, 150, false),
        TestEntry::new(80, 140, false),
        TestEntry::new(90, 130, false),
    ];
    let (l0_id_high, l0_file_high) = build_packed_file(
        &engine,
        &mut allocate_id,
        &[(table_id, 1, packed_entries_high)],
        500,
    );

    // Create L2 dedicated files with different key ranges
    let l2_entries_low = vec![
        TestEntry::new(15, 300, false),
        TestEntry::new(25, 290, false),
    ];
    let l2_entries_high = vec![
        TestEntry::new(65, 280, false),
        TestEntry::new(75, 270, false),
    ];
    let (l2_id_low, l2_file_low) = build_dedicated_file(
        &engine,
        &mut allocate_id,
        &ia_mgr,
        table_id,
        1,
        &l2_entries_low,
    );
    let (l2_id_high, l2_file_high) = build_dedicated_file(
        &engine,
        &mut allocate_id,
        &ia_mgr,
        table_id,
        1,
        &l2_entries_high,
    );

    let mut levels = FtsLevels::default();
    levels.track_index(table_id, 1);
    levels.l0_snap_version = 123;
    levels.mut_l0(|files| {
        files.push(l0_file_low);
        files.push(l0_file_high);
    });
    levels.insert_l2_file(l2_file_low);
    levels.insert_l2_file(l2_file_high);

    let mut builder = ShardDataBuilder::new(shard.get_data());
    builder.set_schema(schema_file.get_version(), 0, Some(schema_file));
    builder.set_columnar_table_ids(vec![table_id]);
    builder.set_fts_levels(levels.clone());
    shard.set_data(builder.build());
    shard
        .initial_flushed
        .store(true, std::sync::atomic::Ordering::SeqCst);

    // Verify initial state
    let data_before = shard.get_data();
    assert_eq!(
        data_before.fts_levels.l0().len(),
        2,
        "should have 2 L0 files before split"
    );
    assert_eq!(
        data_before
            .fts_levels
            .l2()
            .values()
            .map(|v| v.len())
            .sum::<usize>(),
        2,
        "should have 2 L2 files before split"
    );
    let l0_snap_version_before = data_before.fts_levels.l0_snap_version;

    // Split shard at handle 50 (middle of range), similar to
    // test_columnar_trim_over_bound
    let split_key = [keyspace_prefix(keyspace_id), encode_row_key(table_id, 50)].concat();
    let shard_ver = shard.ver;
    let mut splitter = Splitter::new(
        vec![split_key],
        IdVer::new(shard_id, shard_ver),
        100,
        apply_tx,
    );
    let handle = std::thread::spawn(move || {
        splitter.run();
    });

    // Wait for split to complete (expect 6 shards now: initial 5 + 1 new)
    let ok = try_wait(|| engine.shards.len() == 6, 5);
    assert!(
        ok,
        "fts split failed: expected 6 shards, got {}",
        engine.shards.len()
    );
    handle.join().unwrap();

    // The original shard (shard_id) should now cover higher range (>=50)
    // New shard (101) should cover lower range (<50)
    let new_shard_id = 101;
    let shard_high = engine.get_shard(shard_id).unwrap();
    let shard_low = engine.get_shard(new_shard_id).unwrap();

    // Check FTS levels in the high range shard
    let levels_high = &shard_high.get_data().fts_levels;
    assert!(
        !levels_high.l0().is_empty(),
        "high range shard should have L0 files"
    );
    // High range shard should only have the L0 file that overlaps with high range
    assert!(
        levels_high.l0().iter().any(|f| f.id() == l0_id_high),
        "high range shard should have high L0 file"
    );

    // Check FTS levels in the low range shard
    let levels_low = &shard_low.get_data().fts_levels;
    assert!(
        !levels_low.l0().is_empty(),
        "low range shard should have L0 files"
    );
    // Low range shard should only have the L0 file that overlaps with low range
    assert!(
        levels_low.l0().iter().any(|f| f.id() == l0_id_low),
        "low range shard should have low L0 file"
    );

    // Verify L2 files are correctly distributed
    assert!(
        levels_high
            .l2()
            .values()
            .any(|files| files.iter().any(|f| f.id() == l2_id_high)),
        "high range shard should have high L2 file"
    );
    assert!(
        levels_low
            .l2()
            .values()
            .any(|files| files.iter().any(|f| f.id() == l2_id_low)),
        "low range shard should have low L2 file"
    );

    // Verify l0_snap_version is preserved in both shards
    assert_eq!(
        levels_high.l0_snap_version, l0_snap_version_before,
        "high shard should preserve l0_snap_version"
    );
    assert_eq!(
        levels_low.l0_snap_version, l0_snap_version_before,
        "low shard should preserve l0_snap_version"
    );

    // Verify tracked indexes are preserved in both shards
    assert!(
        levels_high
            .iter_tracked_indexes()
            .any(|(tid, _)| *tid == table_id),
        "high range shard should track table_id"
    );
    assert!(
        levels_low
            .iter_tracked_indexes()
            .any(|(tid, _)| *tid == table_id),
        "low range shard should track table_id"
    );
}

fn collect_packed_handles(file: &L0File, table_id: i64) -> Vec<i64> {
    block_on(async {
        let mut iter = file.lp_iter().unwrap();
        let mut handles = Vec::new();
        while let Some(lp) = iter.next_lp().await.unwrap() {
            let props = lp.props();
            if props.get_table_id() != table_id || !props.get_is_int_handle() {
                continue;
            }
            let lp_int = lp.as_int_lp().unwrap();
            let mut pk_iter = lp_int.pk_iter().unwrap();
            while let Some((pk, ..)) = pk_iter.next().await.unwrap() {
                handles.push(IntPk::decode(pk.as_ref()).unwrap());
            }
        }
        handles.sort_unstable();
        handles
    })
}

fn collect_dedicated_handles(file: &L2File) -> Vec<i64> {
    block_on(async {
        let file = file.as_int().unwrap();
        let mut iter = file.pk_iter().unwrap();
        let mut handles = Vec::new();
        while let Some((pk, ..)) = iter.next().await.unwrap() {
            handles.push(IntPk::decode(pk.as_ref()).unwrap());
        }
        handles.sort_unstable();
        handles
    })
}

fn collect_dedicated_rows(file: &L2File) -> Vec<(i64, u64, bool)> {
    block_on(async {
        let file = file.as_int().unwrap();
        let mut iter = file.pk_iter().unwrap();
        let mut rows = Vec::new();
        while let Some((pk, version, deleted)) = iter.next().await.unwrap() {
            rows.push((IntPk::decode(pk.as_ref()).unwrap(), version, deleted != 0));
        }
        rows
    })
}

fn build_packed_file(
    engine: &TestEngine,
    allocate_id: &mut dyn FnMut() -> u64,
    lps: &[(i64, i64, Vec<TestEntry>)],
    snap_version: u64,
) -> (u64, L0File) {
    let file_id = allocate_id();
    let mut buffer = Vec::new();
    let summary = {
        let mut builder = PackedFileBuilder::new(
            Cursor::new(&mut buffer),
            PackedFileBuilderOptions::default(),
        );
        for (table_id, index_id, entries) in lps.iter() {
            builder
                .start_lp(*table_id, *index_id, true, &lp_key(*table_id, *index_id))
                .unwrap();
            for entry in entries.iter() {
                builder
                    .add_pk_int(entry.handle, entry.version, entry.deleted)
                    .unwrap();
            }
            let index_bytes = build_tantivy_index(entries.len());
            builder.set_tantivy_index(&index_bytes).unwrap();
            builder.finish_lp().unwrap();
        }
        builder.finish().unwrap()
    };
    let raw_file: Arc<dyn File> = Arc::new(InMemFile::new(file_id, Bytes::from(buffer)));
    let data = raw_file.read(0, raw_file.size() as usize).unwrap();
    engine
        .fs
        .get_runtime()
        .block_on(engine.fs.clone().create(
            file_id,
            data,
            dfs::Options::default().with_type(FileType::FtsPackedFile),
        ))
        .unwrap();

    let info = packed_summary_to_l0_info(file_id, summary, snap_version);
    let packed = PackedFile::new_with_info(raw_file, info).unwrap();

    (file_id, L0File::new(packed))
}

fn build_dedicated_file(
    engine: &TestEngine,
    allocate_id: &mut dyn FnMut() -> u64,
    ia_mgr: &IaManager,
    table_id: i64,
    index_id: i64,
    entries: &[TestEntry],
) -> (u64, L2File) {
    let file_id = allocate_id();
    let mut buffer = Vec::new();
    let lp_key_bytes = lp_key(table_id, index_id);
    let mut builder: DedicatedFileBuilder<_, IntPk> = DedicatedFileBuilder::new(
        Cursor::new(&mut buffer),
        DedicatedFileBuilderOptions::default(),
        table_id,
        index_id,
        &lp_key_bytes,
    )
    .unwrap();
    for entry in entries {
        builder
            .add_pk(entry.handle, entry.version, entry.deleted)
            .unwrap();
    }
    let index_bytes = build_tantivy_index(entries.len());
    let dir = tracked_dir_from_bytes(&index_bytes);
    let summary = builder.finish(&dir).unwrap();
    let file_bytes = Bytes::from(buffer);
    engine
        .fs
        .get_runtime()
        .block_on(engine.fs.clone().create(
            file_id,
            file_bytes.clone(),
            dfs::Options::default().with_type(FileType::FtsDedicatedFile),
        ))
        .unwrap();
    let info = dedicated_summary_to_l2_info(file_id, summary.clone());
    let file_meta = FileMeta {
        cf: 0,
        level: 0,
        file_type: FileType::FtsDedicatedFile,
        smallest: Bytes::copy_from_slice(info.get_smallest()),
        biggest: Bytes::copy_from_slice(info.get_largest()),
        l0_size: 0,
        table_meta_off: info.get_meta_offset() as u32,
    };
    let meta_offset = summary.meta_offset as usize;
    let meta_bytes = file_bytes.slice(meta_offset..);
    let meta_file: Arc<dyn File> = Arc::new(InMemFile::new(file_id, meta_bytes));
    let ia_file = IaFile::open(file_id, &file_meta, meta_file, ia_mgr.clone()).unwrap();
    let dedicated = EDedicatedFile::new_with_info(
        Arc::new(ia_file),
        HBlockCache::new(CacheType::None, 0),
        info,
    )
    .unwrap();
    (file_id, L2File::new(dedicated))
}

fn build_tantivy_index(n_docs: usize) -> Vec<u8> {
    let mut writer = IndexWriterInMemory::new("STANDARD_V1").unwrap();
    if n_docs == 0 {
        writer.add_null().unwrap();
    } else {
        for i in 0..n_docs {
            writer.add_document(&format!("doc_{i}")).unwrap();
        }
    }
    writer.finalize().unwrap()
}

fn tracked_dir_from_bytes(bytes: &[u8]) -> TrackedDirectory<tantivy::directory::RamDirectory> {
    let decoder = MergedFileDecoder::from_bytes(Bytes::copy_from_slice(bytes)).unwrap();
    let dir = TrackedDirectory::wrap(tantivy::directory::RamDirectory::default());
    for entry in decoder.list_files() {
        let data = decoder.get(&entry).expect("file must exist");
        dir.atomic_write(entry.as_path(), data.as_slice()).unwrap();
    }
    dir
}

fn new_test_ia_manager(engine: &TestEngine) -> IaManager {
    let options = IaManagerOptionsBuilder::default()
        .capacity(IaCapacity::MemoryCap(AbsoluteOrPercentSize::Abs(
            ReadableSize::mb(4),
        )))
        .segment_size(4 * 1024)
        .build()
        .unwrap();
    engine.new_ia_manager(options)
}

fn outer_row_key(keyspace_id: u32, table_id: i64, handle: i64) -> Vec<u8> {
    let mut key = keyspace_prefix(keyspace_id);
    key.extend_from_slice(&encode_row_key(table_id, handle));
    key
}
