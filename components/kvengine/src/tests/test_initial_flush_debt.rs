// Copyright 2026 PingCAP, Inc.

use std::{
    collections::{HashMap, HashSet},
    sync::Arc,
};

use bytes::Bytes;
use kvenginepb::{Properties, fts::FullTextIndexDef};
use protobuf::Message;
use schema::schema::StorageClassSpec;
use tidb_query_datatype::{
    FieldTypeAccessor, FieldTypeTp,
    codec::{data_type::VectorFloat32, mysql::VectorFloat32Encoder},
};

use super::{DEF_BLOCK_SIZE, TestEngine, new_table, new_test_engine_opt};
use crate::{
    EncryptionState, GLOBAL_SHARD_END_KEY, IdVer, LevelHandler, MANUAL_MAJOR_COMPACTION, ShardData,
    ShardRange, TERM_KEY, TXN_FILE_REF, WRITE_CF,
    flush::{FlushTask, InitialFlush, build_initial_flush_metadata},
    flush_debt::InitialFlushDebt,
    meta::FileMeta,
    set_shard_property,
    shard::{ShardCf, ShardDataBuilder},
    table::{
        ChecksumType, InnerKey, NO_COMPRESSION, SnapVersion, TxnCtx, TxnFile, TxnFileId, Value,
        blobtable::{blobtable::BlobTable, builder::BlobTableBuilder},
        columnar::{Block, ColumnarLevels, new_int_handle_column_info, new_version_column_info},
        file::InMemFile,
        fts::{
            FtsLevels, IntPk,
            test_util::{SchemaBuilder, new_columnar, new_ded, new_packed},
        },
        memtable::{CfTable, WriteBatch as MemWriteBatch},
        schema_file::{Schema, SchemaBuf, SchemaFile, build_schema_file},
        sstable::{BlockCache, L0Builder, L0Table},
        vector_index::{VectorIndexBuilder, VectorIndexFile, VectorIndexes},
    },
};

fn initial_task(
    shard_data: ShardData,
    range: ShardRange,
    mem_tbls: Vec<CfTable>,
    properties: Option<Properties>,
    columnar_table_ids: Vec<i64>,
) -> FlushTask {
    FlushTask {
        id_ver: IdVer::new(1, 1),
        shard_incarnation: 1,
        range,
        normal: None,
        initial: Some(InitialFlush {
            mem_tbls,
            base_version: 100,
            data_sequence: 10,
            shard_data,
            columnar_table_ids,
            max_ts: 20,
            properties,
        }),
        encryption_state: EncryptionState::Disabled,
        normal_flush_obligation: None,
    }
}

fn run_initial_flush(engine: &TestEngine, task: FlushTask) -> kvenginepb::ChangeSet {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(engine.flush_initial(task))
        .unwrap()
}

fn immutable_memtable(version: u64, prefix: &str) -> CfTable {
    let table = CfTable::new();
    let mut batch = MemWriteBatch::new();
    for n in 0..48 {
        let key = format!("{prefix}-{n:04}-{}", "k".repeat(130));
        batch.put(
            InnerKey::from_inner_buf(key.as_bytes()),
            0,
            &[],
            version,
            &[b'v'; 512],
        );
    }
    table.get_cf(WRITE_CF).put_batch(&mut batch, None, WRITE_CF);
    table.set_snap_version(SnapVersion::from(version));
    table.seal();
    table
}

fn inherited_l0(engine: &TestEngine, id: u64) -> L0Table {
    let mut builder = L0Builder::new(id, DEF_BLOCK_SIZE, 5u64.into(), ChecksumType::Crc32, None);
    for n in 0..2 {
        let key = engine.key_builder.i_to_inner_key(n);
        let value = Value::new_with_meta_version(0, 5, 0, b"value");
        builder.add(WRITE_CF, key.as_ref(), &value, None).unwrap();
    }
    let (_, data) = builder.finish().unwrap();
    L0Table::new(
        Arc::new(InMemFile::new(id, data)),
        BlockCache::None,
        false,
        EncryptionState::Disabled,
    )
    .unwrap()
    .unwrap()
}

#[test]
fn test_initial_flush_quote_covers_real_l0_l1_and_multiple_memtables() {
    let (engine, _) = new_test_engine_opt(false, DEF_BLOCK_SIZE, "");
    let l0_id = engine.id_allocator.alloc_id(1).unwrap()[0];
    let l0 = inherited_l0(&engine, l0_id);
    let l1_id = engine.id_allocator.alloc_id(1).unwrap()[0];
    let mut saved_values = vec![];
    let l1 = new_table(&engine, l1_id, 0, 2, 5, false, &mut saved_values);
    let mut cfs = std::array::from_fn(ShardCf::new);
    cfs[WRITE_CF].set_level(LevelHandler::new(1, vec![l1]));

    let first = immutable_memtable(106, "first");
    let second = immutable_memtable(107, "second");
    let mut data_builder = ShardDataBuilder::new(engine.get_shard(1).unwrap().get_data());
    data_builder.set_l0_tbls(vec![l0]);
    data_builder.set_cfs(cfs);
    data_builder.set_mem_tbls(vec![CfTable::new(), first.clone(), second.clone()]);
    data_builder.clear_schema(9);

    let mut properties = Properties::default();
    properties.mut_keys().push(TERM_KEY.to_owned());
    properties.mut_values().push(vec![0xff; 1024]);
    properties
        .mut_keys()
        .push(MANUAL_MAJOR_COMPACTION.to_owned());
    properties.mut_values().push(vec![0xaa; 2048]);
    properties.mut_keys().push(TXN_FILE_REF.to_owned());
    properties.mut_values().push(vec![]);
    let task = initial_task(
        data_builder.build(),
        ShardRange::new(&[], GLOBAL_SHARD_END_KEY),
        vec![first, second],
        Some(properties),
        vec![],
    );
    let metadata = build_initial_flush_metadata(
        &task,
        task.initial.as_ref().unwrap(),
        &HashSet::new(),
        &HashSet::new(),
        false,
    )
    .unwrap();
    let inherited_l0_count = metadata.get_initial_flush().l0_creates.len();
    assert_eq!(inherited_l0_count, 1);
    assert_eq!(metadata.get_initial_flush().table_creates.len(), 1);
    assert_eq!(
        metadata
            .get_initial_flush()
            .get_schema_meta()
            .restore_version,
        9
    );
    assert_eq!(
        metadata.get_initial_flush().get_properties().get_keys(),
        &[MANUAL_MAJOR_COMPACTION.to_owned(), TXN_FILE_REF.to_owned()]
    );
    let debt = InitialFlushDebt::capture(&task, false).unwrap();

    let mut actual = run_initial_flush(&engine, task);
    assert!(actual.get_initial_flush().l0_creates.len() > inherited_l0_count);
    assert!(actual.get_initial_flush().l0_creates.len() as u64 <= debt.l0_files);
    actual.set_shard_id(u64::MAX);
    actual.set_shard_ver(u64::MAX);
    actual.set_sequence(u64::MAX);
    assert!(actual.write_to_bytes().unwrap().len() as u64 <= debt.change_set_bytes);
    actual.set_shard_id(metadata.shard_id);
    actual.set_shard_ver(metadata.shard_ver);
    actual.set_sequence(metadata.sequence);
    actual
        .mut_initial_flush()
        .mut_l0_creates()
        .truncate(inherited_l0_count);
    assert_eq!(actual, metadata);
}

#[test]
fn test_initial_flush_quote_overincludes_double_overbound_row_files() {
    let (engine, _) = new_test_engine_opt(false, DEF_BLOCK_SIZE, "");
    let l0_id = engine.id_allocator.alloc_id(1).unwrap()[0];
    let l0 = inherited_l0(&engine, l0_id);
    let l1_id = engine.id_allocator.alloc_id(1).unwrap()[0];
    let mut saved_values = vec![];
    let l1 = new_table(&engine, l1_id, 0, 2, 5, false, &mut saved_values);
    let mut cfs = std::array::from_fn(ShardCf::new);
    cfs[WRITE_CF].set_level(LevelHandler::new(1, vec![l1]));
    let mut data_builder = ShardDataBuilder::new(engine.get_shard(1).unwrap().get_data());
    data_builder.set_l0_tbls(vec![l0]);
    data_builder.set_cfs(cfs);

    // There is no key strictly between key 0 and key 1. Both files straddle
    // this range, so actual flush excludes them after checking their content.
    let mut start = engine.key_builder.i_to_outer_key(0);
    start.push(0);
    let end = engine.key_builder.i_to_outer_key(1);
    let task = initial_task(
        data_builder.build(),
        ShardRange::new(&start, &end),
        vec![],
        None,
        vec![],
    );
    let metadata = build_initial_flush_metadata(
        &task,
        task.initial.as_ref().unwrap(),
        &HashSet::new(),
        &HashSet::new(),
        false,
    )
    .unwrap();
    assert_eq!(metadata.get_initial_flush().l0_creates.len(), 1);
    assert_eq!(metadata.get_initial_flush().table_creates.len(), 1);
    let debt = InitialFlushDebt::capture(&task, false).unwrap();
    let actual = run_initial_flush(&engine, task);
    assert!(actual.get_initial_flush().l0_creates.is_empty());
    assert!(actual.get_initial_flush().table_creates.is_empty());
    assert!(actual.write_to_bytes().unwrap().len() as u64 <= debt.change_set_bytes);
}

#[test]
fn test_initial_flush_quote_covers_large_range_and_property_bytes() {
    let (engine, _) = new_test_engine_opt(false, DEF_BLOCK_SIZE, "");
    let start = vec![b'a'; 512];
    let end = vec![b'z'; 4096];
    let mut properties = Properties::default();
    properties
        .mut_keys()
        .push(MANUAL_MAJOR_COMPACTION.to_owned());
    properties.mut_values().push(vec![0xab; 32 * 1024]);
    let task = initial_task(
        engine.get_shard(1).unwrap().get_data(),
        ShardRange::new(&start, &end),
        vec![],
        Some(properties),
        vec![],
    );
    let debt = InitialFlushDebt::capture(&task, false).unwrap();
    let actual = run_initial_flush(&engine, task);
    assert_eq!(
        actual.get_initial_flush().get_outer_start(),
        start.as_slice()
    );
    assert_eq!(actual.get_initial_flush().get_outer_end(), end.as_slice());
    assert!(actual.write_to_bytes().unwrap().len() as u64 <= debt.change_set_bytes);
}

#[test]
fn test_initial_flush_quote_covers_rfstore_size_property_without_memtables() {
    let (engine, _) = new_test_engine_opt(false, DEF_BLOCK_SIZE, "");
    // RFStore attaches eight little-endian u64s under this fixed key after
    // KVEngine builds the initial ChangeSet. Test both a normal positive ID
    // and absent proto3 scalars, which nearly consume the known 128-byte growth.
    const RECOVERY_SIZE_PROPERTY: &str = "_region_recovery_size_v1";
    assert_eq!(RECOVERY_SIZE_PROPERTY.len(), 24);
    for initial_id in [0, 1] {
        let mut task = initial_task(
            engine.get_shard(1).unwrap().get_data(),
            ShardRange::new(&[], GLOBAL_SHARD_END_KEY),
            vec![],
            None,
            vec![],
        );
        task.id_ver = IdVer::new(initial_id, initial_id);
        let debt = InitialFlushDebt::capture(&task, false).unwrap();
        let mut change = run_initial_flush(&engine, task);
        let base_bytes = change.write_to_bytes().unwrap().len() as u64;
        assert_eq!(debt.change_set_bytes, base_bytes + 256);
        set_shard_property(
            RECOVERY_SIZE_PROPERTY,
            change.mut_initial_flush().mut_properties(),
            vec![0xff; 64],
        );
        change.set_shard_id(u64::MAX);
        change.set_shard_ver(u64::MAX);
        change.set_sequence(u64::MAX);
        let worst_case_bytes = change.write_to_bytes().unwrap().len() as u64;
        assert!(worst_case_bytes <= debt.change_set_bytes);
        if initial_id == 0 {
            assert!(worst_case_bytes - base_bytes >= 124);
            assert!(worst_case_bytes - base_bytes <= 128);
        }
    }
}

#[test]
fn test_initial_flush_quote_returns_unknown_for_missing_metadata() {
    let (engine, _) = new_test_engine_opt(false, DEF_BLOCK_SIZE, "");
    let mut builder = ShardDataBuilder::new(engine.get_shard(1).unwrap().get_data());
    builder.set_unloaded_tbls(HashMap::from([(44, FileMeta::default())]));
    let task = initial_task(
        builder.build(),
        ShardRange::new(&[], GLOBAL_SHARD_END_KEY),
        vec![],
        None,
        vec![],
    );
    assert!(
        InitialFlushDebt::capture(&task, false)
            .unwrap_err()
            .to_string()
            .contains("unloaded")
    );

    let mut properties = Properties::default();
    properties
        .mut_keys()
        .push(MANUAL_MAJOR_COMPACTION.to_owned());
    let task = initial_task(
        engine.get_shard(1).unwrap().get_data(),
        ShardRange::new(&[], GLOBAL_SHARD_END_KEY),
        vec![],
        Some(properties),
        vec![],
    );
    assert!(
        InitialFlushDebt::capture(&task, false)
            .unwrap_err()
            .to_string()
            .contains("mismatched")
    );

    let mut properties = Properties::default();
    properties.mut_keys().push(TXN_FILE_REF.to_owned());
    properties.mut_values().push(vec![0xff]);
    let task = initial_task(
        engine.get_shard(1).unwrap().get_data(),
        ShardRange::new(&[], GLOBAL_SHARD_END_KEY),
        vec![],
        Some(properties),
        vec![],
    );
    assert!(
        InitialFlushDebt::capture(&task, false)
            .unwrap_err()
            .to_string()
            .contains("unmarshal")
    );

    let txn = TxnFile::new(
        TxnFileId::new(1, 1, 10),
        vec![],
        TxnCtx::new(
            Bytes::new(),
            Bytes::new(),
            10,
            InnerKey::from_inner_buf(b"a"),
            InnerKey::from_inner_buf(b"z"),
        ),
    )
    .unwrap();
    let memtable = CfTable::new().add_write_cf_txn_files(&[txn]);
    memtable.set_snap_version(SnapVersion::from(106));
    memtable.seal();
    let task = initial_task(
        engine.get_shard(1).unwrap().get_data(),
        ShardRange::new(&[], GLOBAL_SHARD_END_KEY),
        vec![memtable],
        None,
        vec![],
    );
    assert!(
        InitialFlushDebt::capture(&task, false)
            .unwrap_err()
            .to_string()
            .contains("txn-file row/key summaries")
    );
}

fn vector_index_file(id: u64, table_id: i64) -> VectorIndexFile {
    let mut builder =
        VectorIndexBuilder::new(3, "cosine", SnapVersion::from(5), table_id, 1, 1, false).unwrap();
    let mut column = tipb::ColumnInfo::new();
    column.set_column_id(1);
    column.set_tp(FieldTypeTp::TiDbVectorFloat32 as i32);
    column.set_flen(3);
    let schema = Schema::new(SchemaBuf::new(
        table_id,
        new_int_handle_column_info(),
        new_version_column_info(),
        vec![column],
        vec![],
        0,
        vec![],
        vec![],
        StorageClassSpec::default(),
        None,
    ));
    let mut block = Block::new(&schema);
    for n in 0i64..4 {
        block.handles.push_value(&n.to_le_bytes());
        block.versions.push_version(5, false);
        let vector = VectorFloat32::copy_from_f32(&[n as f32, (n + 1) as f32, (n + 2) as f32]);
        let mut value = vec![];
        value.write_vector_float32(vector.as_ref()).unwrap();
        block.columns[0].push_value(&value);
    }
    builder.add_block(&block, 0).unwrap();
    VectorIndexFile::new(
        Arc::new(InMemFile::new(id, Bytes::from(builder.build().unwrap()))),
        0,
        None,
    )
    .unwrap()
}

#[test]
fn test_initial_flush_metadata_matches_analytic_file_inventory() {
    let (engine, _) = new_test_engine_opt(false, DEF_BLOCK_SIZE, "");
    let id = || engine.id_allocator.alloc_id(1).unwrap()[0];
    let table_id = 42;
    let index_id = 7;
    let schema = SchemaBuilder::<IntPk>::new(table_id)
        .column(1, FieldTypeTp::LongLong)
        .column(2, FieldTypeTp::String)
        .fts_index(FullTextIndexDef {
            index_id,
            col_id: 2,
            parser_type: "STANDARD_V1".to_owned(),
            ..Default::default()
        })
        .schema();
    let schema_file = SchemaFile::open(Arc::new(InMemFile::new(
        id(),
        Bytes::from(build_schema_file(0, 10, vec![schema.clone()], 0)),
    )))
    .unwrap();
    let columnar_id = id();
    let columnar_file = new_columnar(columnar_id, 5)
        .table::<IntPk>(&schema, |row| {
            row(1, 5, false, |datum| {
                datum(1);
                datum("searchable text");
            });
        })
        .finish_as_file();
    let mut columnar_levels = ColumnarLevels::new();
    columnar_levels.add_file(0, columnar_file);
    let inherited_l0_id = id();
    let inherited_l0_file = inherited_l0(&engine, inherited_l0_id);
    columnar_levels
        .unconverted_l0s
        .push(inherited_l0_file.clone());

    let packed_id = id();
    let packed_file = new_packed(packed_id, 5)
        .lp(table_id, index_id, |document| {
            document(1, 5, false, "searchable text");
        })
        .finish_as_file();
    let mut fts_levels = FtsLevels::default();
    fts_levels.track_index(table_id, index_id);
    fts_levels.mut_l0(|files| files.push(packed_file));
    let l1_file = new_packed(id(), 4)
        .lp(table_id, index_id, |document| {
            document(1, 4, false, "older searchable text");
        })
        .finish_as_file();
    fts_levels.mut_l1(|files| files.push(l1_file));
    let l2_file = new_ded(id())
        .lp(table_id, index_id, |document| {
            document(1, 3, false, "oldest searchable text");
        })
        .finish_as_file();
    fts_levels.insert_l2_file(l2_file);
    fts_levels.l0_snap_version = SnapVersion::from(5);
    fts_levels.mut_pending_columnar_l0_ids(|ids| ids.push(columnar_id));

    let vector_id = id();
    let mut vector_indexes = VectorIndexes::default();
    vector_indexes.add_index_file(vector_index_file(vector_id, table_id));
    let blob_id = id();
    let mut blob_builder = BlobTableBuilder::new_with_checksum_type(
        blob_id,
        NO_COMPRESSION,
        0,
        0,
        1024,
        None,
        ChecksumType::Crc32,
    );
    blob_builder
        .add_blob(InnerKey::from_inner_buf(b"blob"), 5, b"value", None)
        .unwrap();
    let blob = BlobTable::new(Arc::new(InMemFile::new(blob_id, blob_builder.finish()))).unwrap();

    let mut data_builder = ShardDataBuilder::new(engine.get_shard(1).unwrap().get_data());
    data_builder.set_schema(10, 9, Some(schema_file));
    data_builder.set_l0_tbls(vec![inherited_l0_file]);
    data_builder.set_columnar_levels(columnar_levels);
    data_builder.set_columnar_table_ids(vec![table_id]);
    data_builder.set_vector_indexes(vector_indexes);
    data_builder.set_fts_levels(fts_levels);
    data_builder.set_blob_tbls(HashMap::from([(blob_id, blob)]));
    let task = initial_task(
        data_builder.build(),
        ShardRange::new(&[], GLOBAL_SHARD_END_KEY),
        vec![],
        None,
        vec![table_id],
    );
    let metadata = build_initial_flush_metadata(
        &task,
        task.initial.as_ref().unwrap(),
        &HashSet::new(),
        &HashSet::new(),
        false,
    )
    .unwrap();
    let initial = metadata.get_initial_flush();
    assert_eq!(initial.blob_creates.len(), 1);
    assert_eq!(initial.l0_creates.len(), 1);
    assert_eq!(initial.get_unconverted_l0s(), &[inherited_l0_id]);
    assert!(initial.has_schema_meta());
    assert_eq!(initial.columnar_creates.len(), 1);
    assert_eq!(initial.vector_indexes.len(), 1);
    assert_eq!(initial.fts_l0_files.len(), 1);
    assert_eq!(initial.fts_l1_files.len(), 1);
    assert_eq!(initial.fts_l2_files.len(), 1);
    assert_eq!(initial.fts_indexes.len(), 1);
    assert_eq!(initial.fts_pending_l0_ids.len(), 1);
    assert_eq!(initial.get_schema_meta().restore_version, 9);
    let ignored = build_initial_flush_metadata(
        &task,
        task.initial.as_ref().unwrap(),
        &HashSet::new(),
        &HashSet::new(),
        true,
    )
    .unwrap();
    assert!(ignored.get_initial_flush().columnar_creates.is_empty());
    assert!(ignored.get_initial_flush().vector_indexes.is_empty());
    assert!(ignored.get_initial_flush().fts_l0_files.is_empty());
    assert!(ignored.get_initial_flush().has_schema_meta());
    assert_eq!(ignored.get_initial_flush().blob_creates.len(), 1);
    let debt = InitialFlushDebt::capture(&task, false).unwrap();
    let actual = run_initial_flush(&engine, task);
    assert_eq!(actual, metadata);
    assert!(actual.write_to_bytes().unwrap().len() as u64 <= debt.change_set_bytes);
}

#[test]
fn test_initial_flush_quote_covers_new_unconverted_l0_ids() {
    let (engine, _) = new_test_engine_opt(false, DEF_BLOCK_SIZE, "");
    let table_id = 42;
    let schema = SchemaBuilder::<IntPk>::new(table_id)
        .column(1, FieldTypeTp::LongLong)
        .schema();
    let schema_id = engine.id_allocator.alloc_id(1).unwrap()[0];
    let schema_file = SchemaFile::open(Arc::new(InMemFile::new(
        schema_id,
        Bytes::from(build_schema_file(0, 10, vec![schema], 0)),
    )))
    .unwrap();
    let mut data_builder = ShardDataBuilder::new(engine.get_shard(1).unwrap().get_data());
    data_builder.set_schema(10, 0, Some(schema_file));
    data_builder.set_columnar_table_ids(vec![table_id]);
    let task = initial_task(
        data_builder.build(),
        ShardRange::new(&[], GLOBAL_SHARD_END_KEY),
        vec![immutable_memtable(106, "columnar")],
        None,
        vec![table_id],
    );
    let debt = InitialFlushDebt::capture(&task, false).unwrap();
    let actual = run_initial_flush(&engine, task);
    let snapshot = actual.get_initial_flush();
    assert!(!snapshot.l0_creates.is_empty());
    assert_eq!(snapshot.unconverted_l0s.len(), snapshot.l0_creates.len());
    assert!(actual.write_to_bytes().unwrap().len() as u64 <= debt.change_set_bytes);
}
