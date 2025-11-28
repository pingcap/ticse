// Copyright 2025 TiKV Project Authors. Licensed under Apache-2.0.

use std::{io::Cursor, sync::Arc};

use bytes::Bytes;
use clara_fts::{
    test_util::{make_unscored_query, PlainFtsQueryInfo},
    IndexReader, IndexWriterInMemory, MergedFileDecoder, TrackedDirectory,
};
use futures::executor::block_on;
use kvenginepb::fts::FullTextIndexDef;
use tantivy::Directory;
use tidb_query_datatype::{codec::table::encode_row_key, FieldTypeTp};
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
        columnar::{
            Block, ColumnarFile, ColumnarFileBuilder, ColumnarLevels, ColumnarMetaCache,
            ColumnarTableBuildOptions, ColumnarTableBuilder,
        },
        file::{File, InMemFile},
        fts::{
            lp_key, test_util::SchemaBuilder, CacheType, DedicatedFileBuilder,
            DedicatedFileBuilderOptions, EDedicatedFile, FtsLevels, HBlockCache, IntPk, L0File,
            L1File, L2File, OrderedPkIterator, PackedFile, PackedFileBuilder,
            PackedFileBuilderOptions, PkReader, PkType,
        },
        schema_file::{build_schema_file, SchemaFile},
    },
    tests::{
        keyspace_prefix, new_test_engine_opt, new_test_engine_opt_with_custom_options,
        prepare_table_region, try_wait, Splitter, TestEngine, DEF_BLOCK_SIZE, KEYSPACE_ID,
    },
    util::{dedicated_summary_to_l2_info, packed_summary_to_l0_info, packed_summary_to_l1_info},
    DeletePrefixes, FileMeta, FilePrepareType, IdVer, DEL_PREFIXES_KEY,
};

#[derive(Clone)]
struct Doc {
    handle: i64,
    version: u64,
    deleted: bool,
    text: String,
}

impl Doc {
    fn new(handle: i64, version: u64, deleted: bool, text: impl Into<String>) -> Self {
        Self {
            handle,
            version,
            deleted,
            text: text.into(),
        }
    }
}

fn doc(handle: i64, version: u64, deleted: bool) -> Doc {
    Doc::new(
        handle,
        version,
        deleted,
        format!(
            "doc_{handle}_{version}_{}",
            if deleted { "del" } else { "put" }
        ),
    )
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

    let packed_docs = vec![
        doc(8, 220, false),
        doc(11, 210, false),
        doc(15, 205, true),
        doc(20, 150, false),
        doc(35, 120, false),
    ];
    let (l0_id, l0_file) = build_packed(
        &engine,
        &mut allocate_id,
        &[
            (table_id, 1, packed_docs.clone()),
            (table_id + 1, 1, packed_docs),
        ],
        500,
    );
    let dedicated_docs = vec![doc(5, 300, false), doc(6, 290, false)];
    let (_l2_id, l2_file) = build_dedicated(
        &engine,
        &mut allocate_id,
        &ia_mgr,
        table_id,
        1,
        &dedicated_docs,
    );
    let (_l2_id_1, l2_file_1) = build_dedicated(
        &engine,
        &mut allocate_id,
        &ia_mgr,
        table_id + 1,
        1,
        &dedicated_docs,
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

    let packed_docs = vec![
        doc(10, 300, false),
        doc(10, 100, false),
        doc(11, 220, true),
        doc(11, 150, false),
        doc(12, 90, false),
    ];
    let (l0_id, l0_file) = build_packed(
        &engine,
        &mut allocate_id,
        &[(table_id, 1, packed_docs)],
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

    let docs = vec![
        doc(10, 200, false),
        doc(11, 180, true),
        doc(12, 170, false),
        doc(13, 160, false),
    ];
    let (l0_id, l0_file) = build_packed(
        &engine,
        &mut allocate_id,
        &[(table_id, 1, docs.clone())],
        600,
    );
    let ia_mgr = new_test_ia_manager(&engine);
    let l2_docs = vec![
        doc(20, 200, false),
        doc(21, 180, true),
        doc(22, 170, false),
        doc(23, 160, false),
    ];
    let (l2_id, l2_file) =
        build_dedicated(&engine, &mut allocate_id, &ia_mgr, table_id, 1, &l2_docs);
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
fn test_fts_intra_l2() {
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
    let l2_entries_a = vec![doc(3, 120, false), doc(5, 80, false)];
    let (file_id_a, file_a) = build_dedicated(
        &engine,
        &mut allocate_id,
        &ia_mgr,
        table_id,
        index_id,
        &l2_entries_a,
    );

    let l2_entries_b = vec![doc(3, 110, true), doc(6, 90, false)];
    let (file_id_b, file_b) = build_dedicated(
        &engine,
        &mut allocate_id,
        &ia_mgr,
        table_id,
        index_id,
        &l2_entries_b,
    );

    let l2_entries_c = vec![doc(7, 70, false)];
    let (file_id_c, file_c) = build_dedicated(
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

    let doc3_hits = search_l2(&merged_file, "doc_3_put");
    assert!(
        doc3_hits
            .iter()
            .all(|doc_id| *doc_id < expected_docs as u32),
        "merged L2 should contain searchable docs from both source files"
    );

    let missing_hits = search_l2(&merged_file, "nonexistent");
    assert!(missing_hits.is_empty(), "unrelated terms should not match");
}

#[test]
fn test_fts_create_l0() {
    ::test_util::init_log_for_test();
    let keyspace_id = KEYSPACE_ID;
    let table_id = 80;
    let index_id = 6;
    let (engine, apply_tx) = new_test_engine_opt(true, DEF_BLOCK_SIZE, "");
    let mut allocate_id = || engine.id_allocator.alloc_id(1).unwrap()[0];
    let shard_id = prepare_table_region(&engine, &apply_tx, keyspace_id, table_id);
    let shard = engine.get_shard(shard_id).unwrap();

    let schema = SchemaBuilder::<i64>::new(table_id)
        .column(1, FieldTypeTp::LongLong)
        .column(2, FieldTypeTp::String)
        .fts_index(FullTextIndexDef {
            index_id,
            col_id: 2,
            parser_type: "STANDARD_V1".to_string(),
            ..Default::default()
        })
        .schema();
    let schemas = vec![schema.clone()];
    let schema_version = 12;
    let schema_file_data = build_schema_file(keyspace_id, schema_version, schemas, 0);
    let fs = engine.fs.clone();
    let schema_raw = Arc::new(InMemFile::new(allocate_id(), Bytes::from(schema_file_data)));
    fs.get_runtime()
        .block_on(fs.create(
            schema_raw.id(),
            schema_raw.read(0, schema_raw.size() as usize).unwrap(),
            dfs::Options::default().with_type(FileType::Schema),
        ))
        .unwrap();
    let schema_file = SchemaFile::open(schema_raw).unwrap();

    let snap_version = 500;
    let columnar_rows = vec![
        Doc::new(1, 100, false, "Who knew the people would adore me so much?"),
        Doc::new(2, 200, false, "Being too popular can be such a hassle"),
        Doc::new(3, 300, false, "The world is but a stage."),
    ];
    let columnar_file = build_columnar_l0(&mut allocate_id, &schema, &columnar_rows, snap_version);
    let columnar_file_id = columnar_file.id();
    fs.get_runtime()
        .block_on(
            fs.create(
                columnar_file_id,
                columnar_file
                    .read(0, columnar_file.size() as usize)
                    .unwrap(),
                dfs::Options::default().with_type(FileType::Columnar),
            ),
        )
        .unwrap();
    let meta_cache = ColumnarMetaCache::default();
    let mut col_levels = ColumnarLevels::new();
    col_levels.add_file(
        0,
        ColumnarFile::open(columnar_file, None, meta_cache.clone()).unwrap(),
    );

    let mut fts_levels = FtsLevels::default();
    fts_levels.track_index(table_id, index_id);

    let mut builder = ShardDataBuilder::new(shard.get_data());
    builder.set_schema(schema_file.get_version(), 0, Some(schema_file));
    builder.set_columnar_levels(col_levels);
    builder.set_columnar_table_ids(vec![table_id]);
    builder.set_fts_levels(fts_levels);
    shard.set_data(builder.build());
    shard
        .initial_flushed
        .store(true, std::sync::atomic::Ordering::SeqCst);

    let priority = match shard
        .test_get_fts_incremental_update_priority()
        .expect("incremental FTS priority should exist")
    {
        CompactionPriority::FtsCreateL0 {
            col_file_ids,
            active_tracked_indexes,
            snap_version: ver,
        } => {
            assert_eq!(col_file_ids, vec![columnar_file_id]);
            assert_eq!(active_tracked_indexes, vec![(table_id, index_id)]);
            assert_eq!(ver, snap_version);
            CompactionPriority::FtsCreateL0 {
                col_file_ids,
                active_tracked_indexes,
                snap_version: ver,
            }
        }
        other => panic!("unexpected priority {:?}", other),
    };
    *shard.compaction_priority.write().unwrap() = Some(priority);
    let id_ver = shard.id_ver();
    engine.trigger_compact(id_ver);

    let ok = try_wait(|| !shard.get_data().fts_levels.l0().is_empty(), 20);
    assert!(ok, "fts create L0 compaction failed");

    let data = shard.get_data();
    assert_eq!(data.fts_levels.l1().len(), 0);
    assert_eq!(data.fts_levels.l0().len(), 1);
    assert_eq!(data.fts_levels.l0_snap_version, snap_version);

    let l0_file = data.fts_levels.l0()[0].clone();
    let mut hits = search_packed(&l0_file, table_id, index_id, "the");
    hits.sort_unstable();
    assert_eq!(hits, vec![0, 2], "unexpected doc hits for 'the'");

    let none_hits = search_packed(&l0_file, table_id, index_id, "nonexistent");
    assert!(none_hits.is_empty(), "unexpected hits for missing term");
}

#[test]
fn test_fts_l0_compaction() {
    ::test_util::init_log_for_test();
    let keyspace_id = KEYSPACE_ID;
    let table_id = 90;
    let index_id = 7;
    let (engine, apply_tx) = new_test_engine_opt(true, DEF_BLOCK_SIZE, "");
    let mut allocate_id = || engine.id_allocator.alloc_id(1).unwrap()[0];
    let shard_id = prepare_table_region(&engine, &apply_tx, keyspace_id, table_id);
    let shard = engine.get_shard(shard_id).unwrap();

    let schema = SchemaBuilder::<i64>::new(table_id)
        .column(1, FieldTypeTp::LongLong)
        .column(2, FieldTypeTp::String)
        .fts_index(FullTextIndexDef {
            index_id,
            col_id: 2,
            parser_type: "STANDARD_V1".to_string(),
            ..Default::default()
        })
        .schema();
    let schema_file_data = build_schema_file(keyspace_id, 13, vec![schema.clone()], 0);
    let fs = engine.fs.clone();
    let schema_raw = Arc::new(InMemFile::new(allocate_id(), Bytes::from(schema_file_data)));
    fs.get_runtime()
        .block_on(fs.create(
            schema_raw.id(),
            schema_raw.read(0, schema_raw.size() as usize).unwrap(),
            dfs::Options::default().with_type(FileType::Schema),
        ))
        .unwrap();
    let schema_file = SchemaFile::open(schema_raw).unwrap();

    let batches: [Vec<&str>; 4] = [
        vec!["alpha apple", "alpha banana"],
        vec!["beta cherry", "beta date"],
        vec!["gamma elderberry", "gamma fig"],
        vec!["delta grape", "delta honey"],
    ];
    let mut l0_files = Vec::new();
    let mut expected_ids = Vec::new();
    for (idx, docs) in batches.iter().enumerate() {
        let file_docs: Vec<Doc> = docs
            .iter()
            .enumerate()
            .map(|(doc_idx, body)| Doc::new((idx * 100 + doc_idx) as i64, 1000, false, *body))
            .collect();
        let (file_id, file) = build_packed(
            &engine,
            &mut allocate_id,
            &[(table_id, index_id, file_docs)],
            1000 + idx as u64,
        );
        expected_ids.push(file_id);
        l0_files.push(file);
    }

    let mut fts_levels = FtsLevels::default();
    fts_levels.track_index(table_id, index_id);
    fts_levels.mut_l0(|files| files.extend(l0_files));

    let mut builder = ShardDataBuilder::new(shard.get_data());
    builder.set_schema(schema_file.get_version(), 0, Some(schema_file));
    builder.set_columnar_table_ids(vec![table_id]);
    builder.set_fts_levels(fts_levels);
    shard.set_data(builder.build());
    shard
        .initial_flushed
        .store(true, std::sync::atomic::Ordering::SeqCst);

    *shard.compaction_priority.write().unwrap() = Some(CompactionPriority::FtsCompactL0);
    engine.trigger_compact(shard.id_ver());

    let ok = try_wait(
        || {
            let data = shard.get_data();
            data.fts_levels.l0().is_empty() && data.fts_levels.l1().len() == 1
        },
        30,
    );
    assert!(ok, "fts l0->l1 compaction failed");

    let data = shard.get_data();
    assert!(
        data.fts_levels.l0().is_empty(),
        "fts l0 compaction should clear all L0 files"
    );
    assert_eq!(
        data.fts_levels.l1().len(),
        1,
        "fts l0 compaction should output exactly one L1 file"
    );
    let l1_file = data.fts_levels.l1()[0].clone();
    assert!(
        !expected_ids.contains(&l1_file.id()),
        "compaction should output new file id"
    );

    let search = |term: &str| {
        let mut hits = search_packed(&l1_file, table_id, index_id, term);
        hits.sort_unstable();
        hits
    };

    assert_eq!(search("alpha").len(), 2, "alpha should hit two docs");
    assert_eq!(search("beta").len(), 2, "beta should hit two docs");
    assert_eq!(search("banana").len(), 1, "banana should hit once");
    assert_eq!(search("cherry").len(), 1, "cherry should hit once");
    assert!(
        search("nonexistent").is_empty(),
        "unexpected hits for missing term"
    );
}

#[test]
fn test_fts_l0_compaction_skips_untracked_indexes() {
    ::test_util::init_log_for_test();
    let keyspace_id = KEYSPACE_ID;
    let table_id = 92;
    let tracked_index = 11;
    let untracked_index = 12;
    let (engine, apply_tx) = new_test_engine_opt(true, DEF_BLOCK_SIZE, "");
    let mut allocate_id = || engine.id_allocator.alloc_id(1).unwrap()[0];
    let shard_id = prepare_table_region(&engine, &apply_tx, keyspace_id, table_id);
    let shard = engine.get_shard(shard_id).unwrap();

    let schema = SchemaBuilder::<i64>::new(table_id)
        .column(1, FieldTypeTp::LongLong)
        .column(2, FieldTypeTp::String)
        .fts_index(FullTextIndexDef {
            index_id: tracked_index,
            col_id: 2,
            parser_type: "STANDARD_V1".to_string(),
            ..Default::default()
        })
        .fts_index(FullTextIndexDef {
            index_id: untracked_index,
            col_id: 2,
            parser_type: "STANDARD_V1".to_string(),
            ..Default::default()
        })
        .schema();
    let schema_file_data = build_schema_file(keyspace_id, 40, vec![schema.clone()], 0);
    let fs = engine.fs.clone();
    let schema_raw = Arc::new(InMemFile::new(allocate_id(), Bytes::from(schema_file_data)));
    fs.get_runtime()
        .block_on(fs.create(
            schema_raw.id(),
            schema_raw.read(0, schema_raw.size() as usize).unwrap(),
            dfs::Options::default().with_type(FileType::Schema),
        ))
        .unwrap();
    let schema_file = SchemaFile::open(schema_raw).unwrap();

    let tracked_docs = vec![
        Doc::new(1, 500, false, "tracked alpha"),
        Doc::new(2, 500, false, "tracked beta"),
    ];
    let untracked_docs = vec![
        Doc::new(100, 500, false, "untracked apple"),
        Doc::new(200, 500, false, "untracked grape"),
    ];

    let (_file_id, file) = build_packed(
        &engine,
        &mut allocate_id,
        &[
            (table_id, tracked_index, tracked_docs),
            (table_id, untracked_index, untracked_docs),
        ],
        600,
    );
    let mut fts_levels = FtsLevels::default();
    fts_levels.track_index(table_id, tracked_index);
    fts_levels.mut_l0(|files| files.push(file));

    let mut builder = ShardDataBuilder::new(shard.get_data());
    builder.set_schema(schema_file.get_version(), 0, Some(schema_file));
    builder.set_columnar_table_ids(vec![table_id]);
    builder.set_fts_levels(fts_levels);
    shard.set_data(builder.build());
    shard
        .initial_flushed
        .store(true, std::sync::atomic::Ordering::SeqCst);

    *shard.compaction_priority.write().unwrap() = Some(CompactionPriority::FtsCompactL0);
    engine.trigger_compact(shard.id_ver());

    let ok = try_wait(
        || {
            let data = shard.get_data();
            data.fts_levels.l0().is_empty() && data.fts_levels.l1().len() == 1
        },
        30,
    );
    assert!(ok, "fts l0 compaction failed");

    let data = shard.get_data();
    let l1_file = data.fts_levels.l1()[0].clone();
    let mut tracked_hits = search_packed(&l1_file, table_id, tracked_index, "tracked");
    tracked_hits.sort_unstable();
    assert_eq!(tracked_hits.len(), 2, "tracked docs should remain");

    let untracked_hits = search_packed(&l1_file, table_id, untracked_index, "untracked");
    assert!(
        untracked_hits.is_empty(),
        "untracked index should be dropped from L1 output"
    );

    // Ensure no remaining L0 files
    assert!(data.fts_levels.l0().is_empty());
}

#[test]
fn test_fts_cleanup_compaction_removes_orphans() {
    ::test_util::init_log_for_test();
    let keyspace_id = KEYSPACE_ID;
    let table_id = 95;
    let tracked_index = 13;
    let orphan_index = 14;
    let (engine, apply_tx) = new_test_engine_opt(true, DEF_BLOCK_SIZE, "");
    let mut allocate_id = || engine.id_allocator.alloc_id(1).unwrap()[0];
    let shard_id = prepare_table_region(&engine, &apply_tx, keyspace_id, table_id);
    let shard = engine.get_shard(shard_id).unwrap();
    let ia_mgr = new_test_ia_manager(&engine);

    let schema = SchemaBuilder::<i64>::new(table_id)
        .column(1, FieldTypeTp::LongLong)
        .column(2, FieldTypeTp::String)
        .fts_index(FullTextIndexDef {
            index_id: tracked_index,
            col_id: 2,
            parser_type: "STANDARD_V1".to_string(),
            ..Default::default()
        })
        .schema();
    let schema_file_data = build_schema_file(keyspace_id, 50, vec![schema.clone()], 0);
    let fs = engine.fs.clone();
    let schema_raw = Arc::new(InMemFile::new(allocate_id(), Bytes::from(schema_file_data)));
    fs.get_runtime()
        .block_on(fs.create(
            schema_raw.id(),
            schema_raw.read(0, schema_raw.size() as usize).unwrap(),
            dfs::Options::default().with_type(FileType::Schema),
        ))
        .unwrap();
    let schema_file = SchemaFile::open(schema_raw).unwrap();

    let tracked_docs = vec![
        Doc::new(1, 800, false, "tracked apple"),
        Doc::new(2, 800, false, "tracked berry"),
    ];
    let orphan_docs = vec![
        Doc::new(100, 800, false, "orphan citrus"),
        Doc::new(200, 800, false, "orphan date"),
    ];

    let (tracked_l1_id, tracked_l1) = build_l1_file(
        &engine,
        &mut allocate_id,
        &[(table_id, tracked_index, tracked_docs.clone())],
    );
    let (orphan_l1_id, orphan_l1) = build_l1_file(
        &engine,
        &mut allocate_id,
        &[(table_id, orphan_index, orphan_docs.clone())],
    );
    let (tracked_l2_id, tracked_l2) = build_dedicated(
        &engine,
        &mut allocate_id,
        &ia_mgr,
        table_id,
        tracked_index,
        &tracked_docs,
    );
    let (orphan_l2_id, orphan_l2) = build_dedicated(
        &engine,
        &mut allocate_id,
        &ia_mgr,
        table_id,
        orphan_index,
        &orphan_docs,
    );

    let mut fts_levels = FtsLevels::default();
    fts_levels.track_index(table_id, tracked_index);
    fts_levels.mut_l1(|files| {
        files.push(tracked_l1);
        files.push(orphan_l1);
    });
    fts_levels.insert_l2_file(tracked_l2);
    fts_levels.insert_l2_file(orphan_l2);

    let mut builder = ShardDataBuilder::new(shard.get_data());
    builder.set_schema(schema_file.get_version(), 0, Some(schema_file));
    builder.set_columnar_table_ids(vec![table_id]);
    builder.set_fts_levels(fts_levels);
    shard.set_data(builder.build());
    shard
        .initial_flushed
        .store(true, std::sync::atomic::Ordering::SeqCst);

    let priority = shard
        .test_get_fts_cleanup_priority()
        .expect("cleanup priority expected");
    let (cleanup_l1, cleanup_l2) = match &priority {
        CompactionPriority::FtsCleanup {
            l1_file_ids,
            l2_file_ids,
        } => (l1_file_ids.clone(), l2_file_ids.clone()),
        _ => panic!("unexpected priority {:?}", priority),
    };
    assert!(
        cleanup_l1.contains(&orphan_l1_id),
        "orphan L1 file should be scheduled for cleanup"
    );
    assert!(
        cleanup_l2.contains(&orphan_l2_id),
        "orphan L2 file should be scheduled for cleanup"
    );
    assert!(
        !cleanup_l1.contains(&tracked_l1_id),
        "tracked L1 file should not be removed"
    );

    *shard.compaction_priority.write().unwrap() = Some(priority);
    engine.trigger_compact(shard.id_ver());

    let ok = try_wait(
        || {
            let data = shard.get_data();
            let l1_ids: Vec<u64> = data.fts_levels.l1().iter().map(|f| f.id()).collect();
            let l2_ids: Vec<u64> = data
                .fts_levels
                .l2()
                .values()
                .flat_map(|files| files.iter().map(|f| f.id()))
                .collect();
            l1_ids == vec![tracked_l1_id] && l2_ids == vec![tracked_l2_id]
        },
        20,
    );
    assert!(ok, "fts cleanup compaction did not finish in time");

    let data = shard.get_data();
    assert_eq!(
        data.fts_levels.l1().len(),
        1,
        "cleanup should keep exactly one L1 file"
    );
    let remaining_l1 = data.fts_levels.l1()[0].clone();
    let mut hits = search_packed(&remaining_l1, table_id, tracked_index, "tracked");
    hits.sort_unstable();
    assert_eq!(
        hits.len(),
        tracked_docs.len(),
        "tracked index data should remain searchable"
    );
    let l2_ids: Vec<u64> = data
        .fts_levels
        .l2()
        .values()
        .flat_map(|files| files.iter().map(|f| f.id()))
        .collect();
    assert_eq!(
        l2_ids,
        vec![tracked_l2_id],
        "cleanup should retain only tracked L2 file"
    );
}

#[test]
fn test_fts_add_index() {
    ::test_util::init_log_for_test();
    let keyspace_id = KEYSPACE_ID;
    let table_id = 91;
    let index_id = 8;
    let (engine, apply_tx) = new_test_engine_opt(true, DEF_BLOCK_SIZE, "");
    let shard_id = prepare_table_region(&engine, &apply_tx, keyspace_id, table_id);
    let shard = engine.get_shard(shard_id).unwrap();

    let schema = SchemaBuilder::<i64>::new(table_id)
        .column(1, FieldTypeTp::LongLong)
        .column(2, FieldTypeTp::String)
        .fts_index(FullTextIndexDef {
            index_id,
            col_id: 2,
            parser_type: "STANDARD_V1".to_string(),
            ..Default::default()
        })
        .schema();
    let schema_file_data = build_schema_file(keyspace_id, 15, vec![schema.clone()], 0);
    let fs = engine.fs.clone();
    let schema_file_id = engine.id_allocator.alloc_id(1).unwrap()[0];
    let schema_raw = Arc::new(InMemFile::new(
        schema_file_id,
        Bytes::from(schema_file_data),
    ));
    fs.get_runtime()
        .block_on(fs.create(
            schema_raw.id(),
            schema_raw.read(0, schema_raw.size() as usize).unwrap(),
            dfs::Options::default().with_type(FileType::Schema),
        ))
        .unwrap();
    let schema_file = SchemaFile::open(schema_raw).unwrap();

    let mut builder = ShardDataBuilder::new(shard.get_data());
    builder.set_schema(schema_file.get_version(), 0, Some(schema_file));
    builder.set_columnar_table_ids(vec![table_id]);
    builder.set_fts_levels(FtsLevels::default());
    shard.set_data(builder.build());
    shard
        .initial_flushed
        .store(true, std::sync::atomic::Ordering::SeqCst);

    let priority = shard
        .test_get_fts_add_index_priority()
        .expect("fts add index priority should exist");
    match &priority {
        CompactionPriority::FtsAddIndex { new_indexes } => {
            assert_eq!(new_indexes, &vec![(table_id, index_id)]);
        }
        other => panic!("unexpected priority {:?}", other),
    }

    // Simulate compaction: track the index and ensure the state reflects it.
    *shard.compaction_priority.write().unwrap() = Some(priority);
    engine.trigger_compact(shard.id_ver());

    let ok = try_wait(
        || {
            shard
                .get_data()
                .fts_levels
                .has_tracked_index(table_id, index_id)
        },
        20,
    );
    assert!(ok, "fts add index should track the new index");
    assert!(
        shard.test_get_fts_add_index_priority().is_none(),
        "priority should disappear after index is tracked"
    );
}

#[test]
fn test_fts_l0_compaction_promote_l2() {
    ::test_util::init_log_for_test();
    let keyspace_id = KEYSPACE_ID;
    let table_id = 95;
    let index_id = 9;
    let (engine, apply_tx) =
        new_test_engine_opt_with_custom_options(true, DEF_BLOCK_SIZE, "", |opts| {
            opts.fts_build_options.max_l0_files = 1;
            opts.fts_build_options.min_l2_lp_size = ReadableSize::kb(0);
        });
    let mut allocate_id = || engine.id_allocator.alloc_id(1).unwrap()[0];
    let shard_id = prepare_table_region(&engine, &apply_tx, keyspace_id, table_id);
    let shard = engine.get_shard(shard_id).unwrap();

    let schema = SchemaBuilder::<i64>::new(table_id)
        .column(1, FieldTypeTp::LongLong)
        .column(2, FieldTypeTp::String)
        .fts_index(FullTextIndexDef {
            index_id,
            col_id: 2,
            parser_type: "STANDARD_V1".to_string(),
            ..Default::default()
        })
        .schema();
    let schema_file_data = build_schema_file(keyspace_id, 14, vec![schema.clone()], 0);
    let fs = engine.fs.clone();
    let schema_raw = Arc::new(InMemFile::new(allocate_id(), Bytes::from(schema_file_data)));
    fs.get_runtime()
        .block_on(fs.create(
            schema_raw.id(),
            schema_raw.read(0, schema_raw.size() as usize).unwrap(),
            dfs::Options::default().with_type(FileType::Schema),
        ))
        .unwrap();
    let schema_file = SchemaFile::open(schema_raw).unwrap();

    let promote_docs: Vec<Doc> = (0..16)
        .map(|i| Doc::new(i, 2000, false, format!("promote payload {i}")))
        .collect();
    let (_l0_id, l0_file) = build_packed(
        &engine,
        &mut allocate_id,
        &[(table_id, index_id, promote_docs)],
        2000,
    );

    let mut fts_levels = FtsLevels::default();
    fts_levels.track_index(table_id, index_id);
    fts_levels.mut_l0(|files| files.push(l0_file));

    let mut builder = ShardDataBuilder::new(shard.get_data());
    builder.set_schema(schema_file.get_version(), 0, Some(schema_file.clone()));
    builder.set_columnar_table_ids(vec![table_id]);
    builder.set_fts_levels(fts_levels);
    shard.set_data(builder.build());
    shard
        .initial_flushed
        .store(true, std::sync::atomic::Ordering::SeqCst);

    *shard.compaction_priority.write().unwrap() = Some(CompactionPriority::FtsCompactL0);
    engine.trigger_compact(shard.id_ver());

    let ok = try_wait(
        || {
            let data = shard.get_data();
            data.fts_levels.l0().is_empty()
                && data.fts_levels.l2().values().any(|files| !files.is_empty())
        },
        30,
    );
    assert!(ok, "fts promotion to L2 failed");

    let mut current_data = shard.get_data();
    assert!(current_data.fts_levels.l1().is_empty());
    let initial_l2_files: Vec<L2File> = current_data
        .fts_levels
        .l2()
        .values()
        .flat_map(|files| files.iter().cloned())
        .collect();
    assert_eq!(initial_l2_files.len(), 1);
    let promote_hits: usize = initial_l2_files
        .iter()
        .map(|file| search_l2(file, "promote").len())
        .sum();
    assert_eq!(promote_hits, 16, "promote docs should move to L2");

    let follow_docs: Vec<Doc> = (0..8)
        .map(|i| {
            Doc::new(
                1_000 + i as i64,
                3000,
                false,
                format!("followup payload {i}"),
            )
        })
        .collect();
    let (_follow_id, follow_file) = build_packed(
        &engine,
        &mut allocate_id,
        &[(table_id, index_id, follow_docs)],
        3000,
    );

    let mut levels = current_data.fts_levels.clone();
    levels.mut_l0(|files| files.push(follow_file));
    let mut builder = ShardDataBuilder::new(current_data);
    builder.set_fts_levels(levels);
    shard.set_data(builder.build());

    *shard.compaction_priority.write().unwrap() = Some(CompactionPriority::FtsCompactL0);
    engine.trigger_compact(shard.id_ver());

    let ok = try_wait(
        || {
            let data = shard.get_data();
            data.fts_levels.l0().is_empty()
                && data.fts_levels.l2().values().any(|files| files.len() >= 2)
        },
        30,
    );
    assert!(ok, "fts follow-up compaction failed");

    current_data = shard.get_data();
    assert!(current_data.fts_levels.l1().is_empty());

    let all_l2_files: Vec<L2File> = current_data
        .fts_levels
        .l2()
        .values()
        .flat_map(|files| files.iter().cloned())
        .collect();
    assert!(
        all_l2_files.len() >= 2,
        "expected multiple L2 files after follow-up"
    );
    for prev in &initial_l2_files {
        assert!(
            all_l2_files.iter().any(|file| file.id() == prev.id()),
            "original promoted file should remain"
        );
    }

    let search_all = |term: &str| -> usize {
        all_l2_files
            .iter()
            .map(|file| search_l2(file, term).len())
            .sum()
    };

    assert_eq!(search_all("promote"), 16, "promote docs should persist");
    assert_eq!(
        search_all("followup"),
        8,
        "followup docs should be searchable"
    );
}

#[test]
fn test_fts_split_merge() {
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
        doc(10, 200, false),
        doc(20, 190, false),
        doc(30, 180, false),
        doc(40, 170, false),
    ];
    let (l0_id_low, l0_file_low) = build_packed(
        &engine,
        &mut allocate_id,
        &[(table_id, 1, packed_entries_low)],
        500,
    );
    let packed_entries_overlap = vec![doc(35, 280, false), doc(60, 270, false)];
    let (l0_id_overlap, l0_file_overlap) = build_packed(
        &engine,
        &mut allocate_id,
        &[(table_id, 1, packed_entries_overlap)],
        500,
    );
    // L0 file covering high range (handles 60-90)
    let packed_entries_high = vec![
        doc(60, 160, false),
        doc(70, 150, false),
        doc(80, 140, false),
        doc(90, 130, false),
    ];
    let (l0_id_high, l0_file_high) = build_packed(
        &engine,
        &mut allocate_id,
        &[(table_id, 1, packed_entries_high)],
        500,
    );

    // Create L2 dedicated files with different key ranges
    let l2_entries_low = vec![doc(15, 300, false), doc(25, 290, false)];
    let l2_entries_overlap = vec![doc(35, 280, false), doc(60, 270, false)];
    let l2_entries_high = vec![doc(65, 280, false), doc(75, 270, false)];
    let (l2_id_low, l2_file_low) = build_dedicated(
        &engine,
        &mut allocate_id,
        &ia_mgr,
        table_id,
        1,
        &l2_entries_low,
    );
    let (l2_id_overlap, l2_file_overlap) = build_dedicated(
        &engine,
        &mut allocate_id,
        &ia_mgr,
        table_id,
        1,
        &l2_entries_overlap,
    );
    let (l2_id_high, l2_file_high) = build_dedicated(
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
        files.push(l0_file_overlap);
        files.push(l0_file_high);
    });
    levels.insert_l2_file(l2_file_low);
    levels.insert_l2_file(l2_file_overlap);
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
        3,
        "should have 3 L0 files before split"
    );
    assert_eq!(
        data_before
            .fts_levels
            .l2()
            .values()
            .map(|v| v.len())
            .sum::<usize>(),
        3,
        "should have 3 L2 files before split"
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
    assert_eq!(
        levels_high.l0().len(),
        2,
        "high range shard should have 2 L0 files"
    );
    // High range shard should only have the L0 file that overlaps with high range
    assert!(
        levels_high.l0().iter().any(|f| f.id() == l0_id_high),
        "high range shard should have high L0 file"
    );
    assert!(
        levels_high.l0().iter().any(|f| f.id() == l0_id_overlap),
        "high range shard should have overlap L0 file"
    );

    // Check FTS levels in the low range shard
    let levels_low = &shard_low.get_data().fts_levels;
    assert_eq!(
        levels_low.l0().len(),
        2,
        "low range shard should have 2 L0 files"
    );
    // Low range shard should only have the L0 file that overlaps with low range
    assert!(
        levels_low.l0().iter().any(|f| f.id() == l0_id_low),
        "low range shard should have low L0 file"
    );
    assert!(
        levels_low.l0().iter().any(|f| f.id() == l0_id_overlap),
        "low range shard should have overlap L0 file"
    );
    // Verify L2 files are correctly distributed
    assert_eq!(
        levels_high.l2().values().map(|v| v.len()).sum::<usize>(),
        2,
        "high range shard should have 2 L2 files"
    );
    assert_eq!(
        levels_low.l2().values().map(|v| v.len()).sum::<usize>(),
        2,
        "low range shard should have 2 L2 files"
    );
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
    assert!(
        levels_high
            .l2()
            .values()
            .any(|files| files.iter().any(|f| f.id() == l2_id_overlap)),
        "high range shard should have overlap L2 file"
    );
    assert!(
        levels_low
            .l2()
            .values()
            .any(|files| files.iter().any(|f| f.id() == l2_id_overlap)),
        "low range shard should have overlap L2 file"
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

    // Merge shard_low into shard_high.

    let shard_low_ver = shard_low.ver;
    engine
        .prepare_merge(
            shard_low.id,
            shard_low_ver,
            shard_low.get_write_sequence() + 1,
        )
        .unwrap();
    // Generate changeset for source shard.
    let mut source_cs = kvenginepb::ChangeSet::new();
    source_cs.set_shard_id(shard_low.id);
    source_cs.set_shard_ver(shard_low_ver + 1);
    let snap = source_cs.mut_snapshot();
    snap.set_outer_start(shard_low.get_data().range.outer_start.to_vec());
    snap.set_outer_end(shard_low.get_data().range.outer_end.to_vec());
    snap.set_base_version(shard_low.get_base_version());
    snap.set_data_sequence(shard_low.get_write_sequence());
    snap.set_columnar_table_ids(shard_low.get_data().columnar_table_ids.clone());
    snap.set_fts_l0_snap_version(levels_low.l0_snap_version);
    snap.set_fts_indexes(
        levels_low
            .iter_tracked_indexes()
            .map(|(tid, _)| {
                let mut idx = kvenginepb::fts::TableIndexId::default();
                idx.set_table_id(*tid);
                idx.set_index_id(1);
                idx
            })
            .collect::<Vec<_>>()
            .into(),
    );
    snap.set_fts_l0_files(
        levels_low
            .l0()
            .iter()
            .map(|file| file.info().clone())
            .collect(),
    );
    snap.set_fts_l1_files(
        levels_low
            .l1()
            .iter()
            .map(|file| file.info().clone())
            .collect(),
    );
    let fts_l2_files = levels_low
        .l2()
        .values()
        .map(|files| {
            files
                .iter()
                .map(|file| file.info().clone())
                .collect::<Vec<_>>()
        })
        .collect::<Vec<_>>();
    snap.set_fts_l2_files(
        fts_l2_files
            .into_iter()
            .flatten()
            .collect::<Vec<_>>()
            .into(),
    );

    let prepared_cs = engine
        .prepare_change_set(source_cs, false, FilePrepareType::Local, None, None, None)
        .unwrap();
    engine
        .commit_merge(
            shard_high.id,
            shard_high.ver,
            &prepared_cs,
            shard_high.get_write_sequence() + 1,
        )
        .unwrap();
    let merged_data = engine.get_shard(shard_high.id).unwrap().get_data();
    assert_eq!(
        merged_data.fts_levels.l0().len(),
        3,
        "should have 3 L0 files after merge"
    );
    assert_eq!(
        merged_data
            .fts_levels
            .l2()
            .values()
            .map(|v| v.len())
            .sum::<usize>(),
        3,
        "should have 3 L2 files after merge"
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

fn build_packed(
    engine: &TestEngine,
    allocate_id: &mut dyn FnMut() -> u64,
    lps: &[(i64, i64, Vec<Doc>)],
    snap_version: u64,
) -> (u64, L0File) {
    let file_id = allocate_id();
    let mut buffer = Vec::new();
    let summary = {
        let mut builder = PackedFileBuilder::new(
            Cursor::new(&mut buffer),
            PackedFileBuilderOptions::default(),
        );
        for (table_id, index_id, docs) in lps.iter() {
            builder
                .start_lp(*table_id, *index_id, true, &lp_key(*table_id, *index_id))
                .unwrap();
            for doc in docs {
                builder
                    .add_pk_int(doc.handle, doc.version, doc.deleted)
                    .unwrap();
            }
            let index_bytes = build_tantivy_index(docs);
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

fn build_l1_file(
    engine: &TestEngine,
    allocate_id: &mut dyn FnMut() -> u64,
    lps: &[(i64, i64, Vec<Doc>)],
) -> (u64, L1File) {
    let file_id = allocate_id();
    let mut buffer = Vec::new();
    let summary = {
        let mut builder = PackedFileBuilder::new(
            Cursor::new(&mut buffer),
            PackedFileBuilderOptions::default(),
        );
        for (table_id, index_id, docs) in lps.iter() {
            builder
                .start_lp(*table_id, *index_id, true, &lp_key(*table_id, *index_id))
                .unwrap();
            for doc in docs {
                builder
                    .add_pk_int(doc.handle, doc.version, doc.deleted)
                    .unwrap();
            }
            let index_bytes = build_tantivy_index(docs);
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
    let info = packed_summary_to_l1_info(file_id, summary);
    let packed = PackedFile::new_with_info(raw_file, info).unwrap();
    (file_id, L1File::new(packed))
}

fn build_dedicated(
    engine: &TestEngine,
    allocate_id: &mut dyn FnMut() -> u64,
    ia_mgr: &IaManager,
    table_id: i64,
    index_id: i64,
    docs: &[Doc],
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
    for doc in docs {
        builder
            .add_pk(doc.handle, doc.version, doc.deleted)
            .unwrap();
    }
    let index_bytes = build_tantivy_index(docs);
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

fn search_packed<T, Info>(file: &T, table_id: i64, index_id: i64, term: &str) -> Vec<u32>
where
    T: std::ops::Deref<Target = PackedFile<Info>>,
    Info: Clone,
{
    block_on(async {
        let mut iter = file.lp_iter().unwrap();
        while let Some(lp) = iter.next_lp().await.unwrap() {
            if lp.props().get_table_id() != table_id || lp.props().get_index_id() != index_id {
                continue;
            }
            if lp.props().get_n_pk() == 0 {
                return Vec::new();
            }
            let index_data = lp.tantivy_index_data();
            if index_data.is_empty() {
                return Vec::new();
            }
            let reader = IndexReader::new_bytes(index_data.clone()).unwrap();
            let mut results = Vec::new();
            let query = make_unscored_query(&PlainFtsQueryInfo {
                query: term.to_string(),
                ..Default::default()
            });
            reader.search(&query, &mut results).unwrap();
            return results.into_iter().map(|r| r.doc_id).collect();
        }
        Vec::new()
    })
}

fn search_l2(file: &L2File, term: &str) -> Vec<u32> {
    block_on(async {
        let dedicated = file.as_int().unwrap();
        let reader = dedicated.read_tantivy_index().await.unwrap();
        let mut results = Vec::new();
        let query = make_unscored_query(&PlainFtsQueryInfo {
            query: term.to_string(),
            ..Default::default()
        });
        reader.search(&query, &mut results).unwrap();
        results.into_iter().map(|r| r.doc_id).collect()
    })
}

fn build_columnar_l0(
    allocate_id: &mut dyn FnMut() -> u64,
    schema: &crate::table::schema_file::Schema,
    docs: &[Doc],
    snap_version: u64,
) -> Arc<dyn File> {
    let file_id = allocate_id();
    let mut block = Block::new(schema);
    let col_c0_idx = block
        .columns
        .iter()
        .position(|col| col.col_id() == 1)
        .expect("column 1 exists");
    let col_c1_idx = block
        .columns
        .iter()
        .position(|col| col.col_id() == 2)
        .expect("column 2 exists");
    for doc in docs {
        block.handles.push_value(&doc.handle.to_le_bytes());
        block.versions.push_version(doc.version, doc.deleted);
        block.columns[col_c0_idx].push_value(&doc.handle.to_le_bytes());
        if doc.deleted {
            block.columns[col_c1_idx].push_null();
        } else {
            block.columns[col_c1_idx].push_value(doc.text.as_bytes());
        }
    }
    let mut table_builder = ColumnarTableBuilder::new(
        schema.clone(),
        ColumnarTableBuildOptions::default(),
        None,
        file_id,
        0,
    );
    let mut offset = 0;
    while offset < block.length() {
        offset = table_builder.append_block(&block, offset);
    }
    let mut file_builder = ColumnarFileBuilder::new(file_id, Some(snap_version.into()), None);
    file_builder.add_table(table_builder);
    let (file_data, _) = file_builder.build();
    Arc::new(InMemFile::new(file_id, Bytes::from(file_data)))
}

fn build_tantivy_index(docs: &[Doc]) -> Vec<u8> {
    let mut writer = IndexWriterInMemory::new("STANDARD_V1").unwrap();
    if docs.is_empty() {
        writer.add_null().unwrap();
    } else {
        for doc in docs {
            writer.add_document(&doc.text).unwrap();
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
