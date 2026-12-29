// Copyright 2024 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use std::{
    collections::HashMap,
    iter::FromIterator,
    rc::Rc,
    sync::{Arc, Mutex, atomic::Ordering},
    thread,
    time::Duration,
};

use bytes::{Buf, Bytes};
use collections::HashSet;
use futures::executor::block_on;
use kvenginepb::ChangeSet;
use rand::prelude::*;
use schema::schema::StorageClassSpec;
use tidb_query_datatype::{
    FieldTypeAccessor, FieldTypeTp,
    codec::{
        data_type::VectorFloat32,
        mysql::VectorFloat32Encoder,
        table::{encode_row_key, encode_row_key_prefix},
    },
    expr::EvalContext,
};

use crate::{
    DEL_PREFIXES_KEY, DeletePrefixes, EXTRA_CF, IdVer, LOCK_CF, LevelHandler, SnapAccess, WRITE_CF,
    WriteBatch,
    compaction::CompactionPriority,
    context::{IaCtx, PrepareType, SnapCtx},
    dfs,
    dfs::FileType,
    read::{CloudColumnarReader, CloudColumnarReaders, TableCtx},
    shard::{ShardCf, ShardDataBuilder},
    table,
    table::{
        ChecksumType, LZ4_COMPRESSION, SnapVersion,
        blobtable::{blobtable::BlobTable, builder::BlobTableBuilder},
        columnar::{
            Block, ColumnarFile, ColumnarFilterReader, ColumnarLevels, ColumnarMetaCache,
            ColumnarReader, ColumnarRowTableReader, HANDLE_COL_ID, MinMaxIndex, VERSION_COL_ID,
            filter::TableScanCtx,
            new_int_handle_column_info, new_version_column_info,
            tests::{
                build_table, i_to_common_handle, merge_refs, new_schema, new_schema_with_nullable,
                verify_with_ref_rows,
            },
        },
        file::{File, InMemFile},
        schema_file::{Schema, SchemaBuf, SchemaFile, build_schema_file},
        sstable::{BlockCache, SsTable},
        vector_index::{VectorIndexBuilder, VectorIndexFile, VectorIndexes},
    },
    tests::{
        DEF_BLOCK_SIZE, KEYSPACE_ID, Splitter, TestEngine, keyspace_prefix, new_test_engine_opt,
        new_test_engine_opt_with_custom_options, prepare_table_region, try_wait, write_data,
    },
};

const COLUMNAR_COMPACTION_WAIT_TIME: usize = 10;
const COLUMNAR_COMPACTION_IDLE_WAIT_TIME: usize = 30;

#[rstest::rstest]
#[case(false, None)]
#[case(true, None)]
#[case(false, Some(0))]
#[case(true, Some(0))]
#[case(false, Some(1))]
#[case(true, Some(1))]
#[case(false, Some(2))]
#[case(true, Some(2))]
fn test_version_column_aliases_read_same_values(
    #[case] common_handle: bool,
    #[case] level: Option<usize>,
) {
    use tidb_query_datatype::{
        FieldTypeFlag,
        codec::{Datum, datum, table::EXTRA_COMMIT_TS_COL_ID},
    };

    use crate::table::columnar::{
        ColumnarFileBuilder, ColumnarTableBuildOptions, ColumnarTableBuilder,
    };

    ::test_util::init_log_for_test();
    let keyspace_id = 1;
    let table_id = 42;
    let (engine, apply_tx) = new_test_engine_opt(true, DEF_BLOCK_SIZE, "");
    let allocate_id = || engine.id_allocator.alloc_id(1).unwrap()[0];
    let shard_id = prepare_table_region(&engine, &apply_tx, keyspace_id, table_id);
    let shard = engine.get_shard(shard_id).unwrap();
    let schema = new_schema(table_id, common_handle);
    let versions = [100, 200, i64::MAX as u64 + 1, u64::MAX];

    // Build canonical -1024 data with clean packs, including unsigned timestamps.
    let schema_file = SchemaFile::open(Arc::new(InMemFile::new(
        allocate_id(),
        build_schema_file(keyspace_id, 10, vec![schema.clone()], 0).into(),
    )))
    .unwrap();
    let mut builder = ShardDataBuilder::new(shard.get_data());
    builder.set_schema(10, 0, Some(schema_file));
    builder.set_columnar_table_ids(vec![table_id]);
    if let Some(level) = level {
        let mut block = Block::new(&schema);
        for (handle, &version) in versions.iter().enumerate() {
            if common_handle {
                block.handles.push_value(&i_to_common_handle(handle as i32));
            } else {
                block.handles.push_value(&(handle as i64).to_le_bytes());
            }
            block.versions.push_version(version, false);
            block.columns[0].push_value(&(handle as i64).to_le_bytes());
            block.columns[1].push_value(b"value");
        }
        let file_id = allocate_id();
        let opts = ColumnarTableBuildOptions {
            pack_max_row_count: 2,
            ..Default::default()
        };
        let mut table_builder =
            ColumnarTableBuilder::new(schema.clone(), opts, None, file_id, level as u32);
        let mut offset = 0;
        while offset < block.length() {
            offset = table_builder.append_block(&block, offset);
        }
        let mut file_builder = ColumnarFileBuilder::new(file_id, Some(100.into()), None);
        file_builder.add_table(table_builder);
        let (data, _) = file_builder.build();
        let file = ColumnarFile::open(
            Arc::new(InMemFile::new(file_id, data.into())),
            None,
            ColumnarMetaCache::default(),
        )
        .unwrap();
        assert_eq!(
            file.get_table(table_id)
                .version_column
                .col_info
                .get_column_id(),
            -1024
        );
        let mut levels = ColumnarLevels::new();
        levels.add_file(level, file);
        builder.set_columnar_levels(levels);
    } else {
        // Exercise the row-store fallback through the same columnar entry point.
        let mut wb = WriteBatch::new(shard_id);
        for (handle, &version) in versions.iter().enumerate() {
            let row_key = if common_handle {
                tidb_query_datatype::codec::table::encode_common_handle_row_key(
                    table_id,
                    &i_to_common_handle(handle as i32),
                )
            } else {
                encode_row_key(table_id, handle as i64)
            };
            let key = [keyspace_prefix(keyspace_id), row_key].concat();
            let value = datum::encode_value(
                &mut EvalContext::default(),
                &[
                    Datum::I64(1),
                    Datum::I64(handle as i64),
                    Datum::I64(2),
                    Datum::Bytes(b"value".to_vec()),
                ],
            )
            .unwrap();
            wb.put(WRITE_CF, &key, &value, 0, &[], version);
        }
        write_data(wb, &apply_tx);
    }
    shard.set_data(builder.build());
    let snap = shard.new_snap_access();
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .worker_threads(2)
        .build()
        .unwrap();
    let mut range = tipb::KeyRange::default();
    let row_key = |handle| {
        if common_handle {
            tidb_query_datatype::codec::table::encode_common_handle_row_key(
                table_id,
                &i_to_common_handle(handle),
            )
        } else {
            encode_row_key(table_id, handle as i64)
        }
    };
    range.set_low([keyspace_prefix(keyspace_id), row_key(0)].concat());
    range.set_high([keyspace_prefix(keyspace_id), row_key(4)].concat());
    let scan_ctx = TableScanCtx::new(tipb::Executor::default(), vec![]);

    for read_ts in [150, u64::MAX] {
        let expected: Vec<_> = versions.iter().copied().filter(|&v| v <= read_ts).collect();
        let version_bytes = |versions: &[u64]| {
            let mut bytes = vec![0; versions.len()];
            for version in versions {
                bytes.extend_from_slice(&version.to_le_bytes());
            }
            bytes
        };
        for version_id in [VERSION_COL_ID as i64, EXTRA_COMMIT_TS_COL_ID] {
            let mut columns = schema.columns.clone();
            let mut version_column = new_version_column_info();
            version_column.set_column_id(version_id);
            columns.push(version_column);
            let projected = snap.new_schema_from_columns(table_id, &columns).unwrap();
            assert_eq!(projected.columns, schema.columns);
            let version_info = projected.find_column_by_id(version_id).unwrap();
            assert_eq!(version_info.get_tp(), FieldTypeTp::LongLong as i32);
            assert!(version_info.flag().contains(FieldTypeFlag::UNSIGNED));
            assert!(projected.find_column_by_id(-6).is_none());

            // The regular entry point must disable clean read for either alias.
            let mut reader = snap
                .new_columnar_mvcc_reader(table_id, &columns, None, read_ts, None)
                .unwrap()
                .unwrap();
            if common_handle {
                block_on(reader.set_handle_range(&[], &[255])).unwrap();
            } else {
                block_on(reader.set_int_handle_range(i64::MIN, None)).unwrap();
            }
            let block = block_on(reader.read_all());
            assert_eq!(block.length(), expected.len());
            for (row, &version) in expected.iter().enumerate() {
                assert_eq!(block.get_column(version_id).get_version(row), version);
                assert_eq!(
                    block.get_column(1).get_not_null_value(row).get_i64_le(),
                    row as i64
                );
                assert_eq!(block.get_column(2).get_not_null_value(row), b"value");
            }

            let mut ffi_reader = CloudColumnarReader::new(
                runtime.handle().clone(),
                snap.clone(),
                IaCtx::disabled(&crate::ia::util::IaConfig::default()),
                table_id,
                vec![range.clone()],
                &columns,
                &scan_ctx,
                None,
                None,
                read_ts,
            )
            .unwrap();
            let mut offset = 0;
            loop {
                let rows = ffi_reader.ffi_read_block(10).unwrap();
                if rows == 0 {
                    break;
                }
                assert_eq!(
                    ffi_reader.ffi_read_column(version_id),
                    version_bytes(&expected[offset..offset + rows])
                );
                assert_eq!(
                    ffi_reader.ffi_read_column(version_id),
                    ffi_reader.ffi_read_version()
                );
                offset += rows;
            }
            assert_eq!(offset, expected.len());

            // Check both ownership modes, including simultaneous aliases in each batch.
            let split_row_key = if common_handle {
                tidb_query_datatype::codec::table::encode_common_handle_row_key(
                    table_id,
                    &i_to_common_handle(2),
                )
            } else {
                encode_row_key(table_id, 2)
            };
            let split_key = [keyspace_prefix(keyspace_id), split_row_key].concat();
            let mut left_range = range.clone();
            left_range.set_high(split_key.clone());
            let mut right_range = range.clone();
            right_range.set_low(split_key);
            let tables = [left_range, right_range]
                .iter()
                .cloned()
                .map(|range| TableCtx {
                    table_id,
                    ranges: vec![range],
                })
                .collect::<Vec<_>>();
            let other_id = if version_id == VERSION_COL_ID as i64 {
                EXTRA_COMMIT_TS_COL_ID
            } else {
                VERSION_COL_ID as i64
            };
            // Single aliases need one read order; dual aliases exercise both.
            for (dual_alias, concurrency, reverse_alias_reads) in [
                (false, 0, false),
                (false, 2, false),
                (true, 0, false),
                (true, 0, true),
                (true, 2, false),
                (true, 2, true),
            ] {
                let mut projected_columns = columns.clone();
                if dual_alias {
                    let mut other_version = new_version_column_info();
                    other_version.set_column_id(other_id);
                    projected_columns.push(other_version);
                }
                let mut reader = CloudColumnarReaders::new(
                    runtime.handle().clone(),
                    snap.clone(),
                    tables.clone(),
                    projected_columns.clone(),
                    scan_ctx.clone(),
                    None,
                    None,
                    IaCtx::disabled(&crate::ia::util::IaConfig::default()),
                    read_ts,
                    concurrency,
                )
                .unwrap();
                let mut seen = HashSet::default();
                loop {
                    let rows = reader.ffi_read_block(1).unwrap();
                    if rows == 0 {
                        break;
                    }
                    let handles = reader.ffi_read_column(1);
                    assert_eq!(handles.len(), rows * 9);
                    let batch_versions = handles[rows..]
                        .chunks_exact(8)
                        .map(|mut bytes| {
                            let handle = bytes.get_i64_le() as usize;
                            assert!(seen.insert(handle));
                            assert!(versions[handle] <= read_ts);
                            versions[handle]
                        })
                        .collect::<Vec<_>>();
                    let expected_bytes = version_bytes(&batch_versions);
                    assert_eq!(expected_bytes.len(), rows * 9);
                    if dual_alias {
                        let ids = if reverse_alias_reads {
                            [other_id, version_id]
                        } else {
                            [version_id, other_id]
                        };
                        for id in ids {
                            assert_eq!(reader.ffi_read_column(id), expected_bytes);
                        }
                    } else {
                        assert_eq!(reader.ffi_read_column(version_id), expected_bytes);
                    }
                }
                assert_eq!(seen.len(), expected.len());
            }

            // Both aliases address the same pending early column, including fallback.
            let early_ids = [HANDLE_COL_ID as i64, version_id, 1];
            let mut lm_reader = CloudColumnarReader::new(
                runtime.handle().clone(),
                snap.clone(),
                IaCtx::disabled(&crate::ia::util::IaConfig::default()),
                table_id,
                vec![range.clone()],
                &columns,
                &scan_ctx,
                None,
                None,
                read_ts,
            )
            .unwrap();
            assert_eq!(
                lm_reader
                    .ffi_is_late_materialization_supported(&early_ids)
                    .unwrap(),
                level == Some(2)
            );
            let mut offset = 0;
            while let Some((batch_id, rows, _)) =
                lm_reader.ffi_read_early_block(10, &early_ids).unwrap()
            {
                for id in [VERSION_COL_ID as i64, EXTRA_COMMIT_TS_COL_ID] {
                    assert_eq!(
                        lm_reader.ffi_read_early_column(batch_id, id).unwrap(),
                        version_bytes(&expected[offset..offset + rows])
                    );
                }
                offset += rows;
                lm_reader
                    .ffi_discard_late_materialization_batch(batch_id)
                    .unwrap();
                if level != Some(2) {
                    // This baseline fallback delivers the first batch only; re-entry
                    // returns the initialized legacy-reader guard for either alias.
                    let error = lm_reader.ffi_read_early_block(10, &early_ids).unwrap_err();
                    assert!(error.to_string().contains(
                        "cannot switch an initialized legacy reader to late materialization"
                    ));
                    break;
                }
            }
            if level == Some(2) {
                assert_eq!(offset, expected.len());
            } else {
                assert!(offset > 0);
            }
        }
    }
}

fn wait_columnar_compaction_idle(engine: &crate::Engine, shard: &crate::Shard) -> bool {
    try_wait(
        || {
            let compacting = engine.is_shard_compacting(shard.id);
            let priority = shard.compaction_priority.read().unwrap().clone();
            info!(
                "wait columnar compaction idle {} compacting: {:?}, priority: {:?}",
                shard.tag(),
                compacting,
                priority
            );
            compacting == Some(false) && priority.is_none()
        },
        COLUMNAR_COMPACTION_IDLE_WAIT_TIME,
    )
}

#[test]
fn test_columnar_l0_compaction() {
    ::test_util::init_log_for_test();
    let keyspace_id = 1;
    let table_id = 30;
    let table_id2 = 31;
    let (engine, apply_tx) = new_test_engine_opt(true, DEF_BLOCK_SIZE, "");
    let allocate_id = || engine.id_allocator.alloc_id(1).unwrap()[0];
    let shard_id = prepare_table_region(&engine, &apply_tx, keyspace_id, table_id);
    let shard = engine.get_shard(shard_id).unwrap();
    let schema = new_schema(table_id, true);
    let schema2 = new_schema(table_id2, true);
    let schemas = vec![schema.clone(), schema2.clone()];
    let schema_version = 10;
    let schema_file_data = build_schema_file(keyspace_id, schema_version, schemas, 0);
    let fs = engine.fs.clone();
    let schema_raw_file = Arc::new(InMemFile::new(allocate_id(), Bytes::from(schema_file_data)));
    fs.get_runtime()
        .block_on(
            fs.create(
                schema_raw_file.id(),
                schema_raw_file
                    .read(0, schema_raw_file.size() as usize)
                    .unwrap(),
                dfs::Options::default().with_type(FileType::Schema),
            ),
        )
        .unwrap();
    let schema_file = SchemaFile::open(schema_raw_file).unwrap();
    let opts = dfs::Options::default().with_type(FileType::Columnar);
    let (l0_tbl_0, l0_tbl_0_ref) = build_table(allocate_id(), &schema, 0, 600, 300);
    let (l0_tbl_1, l0_tbl_1_ref) = build_table(allocate_id(), &schema, 300, 900, 400);
    let (l0_tbl_2, l0_tbl_2_ref) = build_table(allocate_id(), &schema, 1000, 2000, 400);
    let (l0_tbl_3, l0_tbl_3_ref) = build_table(allocate_id(), &schema2, 0, 600, 300);
    let (l1_tbl_0, l1_tbl_0_ref) = build_table(allocate_id(), &schema, 0, 100, 100);
    let (l1_tbl_1, l1_tbl_1_ref) = build_table(allocate_id(), &schema2, 0, 100, 100);
    for file in [
        &l0_tbl_0, &l0_tbl_1, &l0_tbl_2, &l0_tbl_3, &l1_tbl_0, &l1_tbl_1,
    ] {
        info!("build file_id: {}, file size: {}", file.id(), file.size());
        fs.get_runtime()
            .block_on(fs.create(file.id(), file.read(0, file.size() as usize).unwrap(), opts))
            .unwrap()
    }

    let columnar_meta_cache = ColumnarMetaCache::default();
    let mut col_levels = ColumnarLevels::new();
    col_levels.add_file(
        0,
        ColumnarFile::open(l0_tbl_0, None, columnar_meta_cache.clone()).unwrap(),
    );
    col_levels.add_file(
        0,
        ColumnarFile::open(l0_tbl_1, None, columnar_meta_cache.clone()).unwrap(),
    );
    col_levels.add_file(
        0,
        ColumnarFile::open(l0_tbl_2, None, columnar_meta_cache.clone()).unwrap(),
    );
    col_levels.add_file(
        0,
        ColumnarFile::open(l0_tbl_3, None, columnar_meta_cache.clone()).unwrap(),
    );
    col_levels.add_file(
        1,
        ColumnarFile::open(l1_tbl_0, None, columnar_meta_cache.clone()).unwrap(),
    );
    col_levels.add_file(
        1,
        ColumnarFile::open(l1_tbl_1, None, columnar_meta_cache.clone()).unwrap(),
    );

    let mut builder = ShardDataBuilder::new(shard.get_data());
    builder.set_schema(schema_file.get_version(), 0, Some(schema_file));
    builder.set_columnar_levels(col_levels);
    builder.set_columnar_table_ids(vec![table_id, table_id2]);
    shard.set_data(builder.build());
    shard.initial_flushed.store(true, Ordering::SeqCst);
    let id_ver = shard.id_ver();
    *shard.compaction_priority.write().unwrap() =
        Some(CompactionPriority::ColumnarL0 { score: 2.0 });
    engine.trigger_compact(id_ver);
    info!("trigger columnar l0 compaction {}", shard.tag());
    let ok = try_wait(
        || {
            info!(
                "wait columnar l0 compaction {} l0 files: {}, l1 files: {}",
                shard.tag(),
                shard.get_data().col_levels.levels[0].files.len(),
                shard.get_data().col_levels.levels[1].files.len()
            );
            shard.get_data().col_levels.levels[0].files.is_empty()
        },
        COLUMNAR_COMPACTION_WAIT_TIME,
    );
    assert!(ok, "columnar l0 compaction failed");
    let snap = shard.new_snap_access();
    let mut mvcc_reader = snap
        .new_columnar_mvcc_reader_without_pack_clean_read(
            table_id,
            &schema.columns,
            None,
            500,
            None,
        )
        .unwrap()
        .unwrap();
    block_on(mvcc_reader.set_handle_range(&i_to_common_handle(0), &i_to_common_handle(2100)))
        .unwrap();
    let mut block = Block::new(&schema);
    block_on(mvcc_reader.read_block(&mut block, usize::MAX)).unwrap();
    let tbl_refs = merge_refs(
        vec![l0_tbl_0_ref, l0_tbl_1_ref, l0_tbl_2_ref, l1_tbl_0_ref],
        1,
        Some(500),
        None,
        Some((i_to_common_handle(0), i_to_common_handle(2100))),
    );
    assert_eq!(block.length(), tbl_refs.len());
    verify_with_ref_rows(&block, &tbl_refs);

    let mut mvcc_reader2 = snap
        .new_columnar_mvcc_reader_without_pack_clean_read(
            table_id2,
            &schema2.columns,
            None,
            500,
            None,
        )
        .unwrap()
        .unwrap();
    block_on(mvcc_reader2.set_handle_range(&i_to_common_handle(0), &i_to_common_handle(2100)))
        .unwrap();
    let mut block2 = Block::new(&schema2);
    block_on(mvcc_reader2.read_block(&mut block2, usize::MAX)).unwrap();
    let tbl_refs2 = merge_refs(
        vec![l0_tbl_3_ref, l1_tbl_1_ref],
        1,
        Some(500),
        None,
        Some((i_to_common_handle(0), i_to_common_handle(2100))),
    );
    assert_eq!(block2.length(), tbl_refs2.len());
    verify_with_ref_rows(&block2, &tbl_refs2);
}

#[test]
fn test_columnar_l1_compaction() {
    ::test_util::init_log_for_test();
    let keyspace_id = 1;
    let table_id = 30;
    let table_id2 = 31;
    let (engine, apply_tx) = new_test_engine_opt(true, DEF_BLOCK_SIZE, "");
    let allocate_id = || engine.id_allocator.alloc_id(1).unwrap()[0];
    let shard_id = prepare_table_region(&engine, &apply_tx, keyspace_id, table_id);
    let shard = engine.get_shard(shard_id).unwrap();
    let schema = new_schema(table_id, true);
    let schema2 = new_schema(table_id2, true);
    let schemas = vec![schema.clone(), schema2.clone()];
    let schema_version = 10;
    let schema_file_data = build_schema_file(keyspace_id, schema_version, schemas, 0);
    let fs = engine.fs.clone();
    let schema_raw_file = Arc::new(InMemFile::new(allocate_id(), Bytes::from(schema_file_data)));
    fs.get_runtime()
        .block_on(
            fs.create(
                schema_raw_file.id(),
                schema_raw_file
                    .read(0, schema_raw_file.size() as usize)
                    .unwrap(),
                dfs::Options::default().with_type(FileType::Schema),
            ),
        )
        .unwrap();
    let schema_file = SchemaFile::open(schema_raw_file).unwrap();
    let opts = dfs::Options::default().with_type(FileType::Columnar);
    let (l1_tbl_0, l1_tbl_0_ref) = build_table(allocate_id(), &schema, 0, 600, 300);
    let (l1_tbl_1, l1_tbl_1_ref) = build_table(allocate_id(), &schema, 300, 900, 400);
    let (l1_tbl_2, l1_tbl_2_ref) = build_table(allocate_id(), &schema, 1000, 1500, 400);
    let (l1_tbl_3, l1_tbl_3_ref) = build_table(allocate_id(), &schema2, 300, 1200, 500);
    let (l2_tbl_0, l2_tbl_0_ref) = build_table(allocate_id(), &schema, 0, 1000, 100);
    let (l2_tbl_1, l2_tbl_1_ref) = build_table(allocate_id(), &schema, 1000, 2000, 100);
    let (l2_tbl_2, l2_tbl_2_ref) = build_table(allocate_id(), &schema2, 0, 1000, 200);
    for file in [
        &l1_tbl_0, &l1_tbl_1, &l1_tbl_2, &l1_tbl_3, &l2_tbl_0, &l2_tbl_1, &l2_tbl_2,
    ] {
        info!("build file_id: {}, file size: {}", file.id(), file.size());
        fs.get_runtime()
            .block_on(fs.create(file.id(), file.read(0, file.size() as usize).unwrap(), opts))
            .unwrap()
    }
    let columnar_meta_cache = ColumnarMetaCache::default();
    let mut col_levels = ColumnarLevels::new();
    col_levels.add_file(
        1,
        ColumnarFile::open(l1_tbl_0, None, columnar_meta_cache.clone()).unwrap(),
    );
    col_levels.add_file(
        1,
        ColumnarFile::open(l1_tbl_1, None, columnar_meta_cache.clone()).unwrap(),
    );
    col_levels.add_file(
        1,
        ColumnarFile::open(l1_tbl_2, None, columnar_meta_cache.clone()).unwrap(),
    );
    col_levels.add_file(
        1,
        ColumnarFile::open(l1_tbl_3, None, columnar_meta_cache.clone()).unwrap(),
    );
    col_levels.add_file(
        2,
        ColumnarFile::open(l2_tbl_0, None, columnar_meta_cache.clone()).unwrap(),
    );
    col_levels.add_file(
        2,
        ColumnarFile::open(l2_tbl_1, None, columnar_meta_cache.clone()).unwrap(),
    );
    col_levels.add_file(
        2,
        ColumnarFile::open(l2_tbl_2, None, columnar_meta_cache.clone()).unwrap(),
    );

    let mut builder = ShardDataBuilder::new(shard.get_data());
    builder.set_schema(schema_file.get_version(), 0, Some(schema_file));
    builder.set_columnar_levels(col_levels);
    builder.set_columnar_table_ids(vec![table_id, table_id2]);
    shard.set_data(builder.build());
    shard.initial_flushed.store(true, Ordering::SeqCst);
    let id_ver = shard.id_ver();
    *shard.compaction_priority.write().unwrap() =
        Some(CompactionPriority::ColumnarL1 { score: 2.0 });
    engine.trigger_compact(id_ver);
    info!("trigger columnar l1 compaction {}", shard.tag());
    let ok = try_wait(
        || {
            info!(
                "wait columnar l1 compaction {} l1 files: {}, l2 files: {}",
                shard.tag(),
                shard.get_data().col_levels.levels[1].files.len(),
                shard.get_data().col_levels.levels[2].files.len()
            );
            shard.get_data().col_levels.levels[1].files.is_empty()
        },
        COLUMNAR_COMPACTION_WAIT_TIME,
    );
    assert!(ok, "columnar l1 compaction failed");
    let snap = shard.new_snap_access();
    let mut mvcc_reader = snap
        .new_columnar_mvcc_reader_without_pack_clean_read(
            table_id,
            &schema.columns,
            None,
            500,
            None,
        )
        .unwrap()
        .unwrap();
    block_on(mvcc_reader.set_handle_range(&i_to_common_handle(0), &i_to_common_handle(2100)))
        .unwrap();
    let mut block = Block::new(&schema);
    block_on(mvcc_reader.read_block(&mut block, usize::MAX)).unwrap();
    let tbl_refs = merge_refs(
        vec![
            l1_tbl_0_ref,
            l1_tbl_1_ref,
            l1_tbl_2_ref,
            l2_tbl_0_ref,
            l2_tbl_1_ref,
        ],
        2,
        Some(500),
        None,
        Some((i_to_common_handle(0), i_to_common_handle(2100))),
    );
    assert_eq!(block.length(), tbl_refs.len());
    verify_with_ref_rows(&block, &tbl_refs);

    let mut mvcc_reader2 = snap
        .new_columnar_mvcc_reader_without_pack_clean_read(
            table_id2,
            &schema2.columns,
            None,
            600,
            None,
        )
        .unwrap()
        .unwrap();
    block_on(mvcc_reader2.set_handle_range(&i_to_common_handle(0), &i_to_common_handle(2100)))
        .unwrap();
    let mut block2 = Block::new(&schema2);
    block_on(mvcc_reader2.read_block(&mut block2, usize::MAX)).unwrap();
    let tbl_refs2 = merge_refs(
        vec![l1_tbl_3_ref, l2_tbl_2_ref],
        2,
        Some(600),
        None,
        Some((i_to_common_handle(0), i_to_common_handle(2100))),
    );
    assert_eq!(block2.length(), tbl_refs2.len());
    verify_with_ref_rows(&block2, &tbl_refs2);
}

fn put_l2_gc_col(
    engine: &TestEngine,
    schema: &Schema,
    meta: &mut crate::ShardMeta,
    spec: (u32, u64, std::ops::Range<i32>, bool, bool),
) -> ColumnarFile {
    use crate::table::columnar::{ColumnarFileBuilder, ColumnarTableBuilder};
    let (lvl, snap, range, del, ch) = spec;
    let id = engine.id_allocator.alloc_id(1).unwrap()[0];
    let mut b = Block::new(schema);
    for i in range {
        if ch {
            b.handles.push_value(&i_to_common_handle(i));
        } else {
            b.handles.push_value(&i64::from(i).to_le_bytes());
        }
        b.versions.push_version(if del { 100 } else { 200 }, del);
        b.columns[0].push_value(&i64::from(i).to_le_bytes());
        b.columns[1].push_value(b"v");
    }
    let mut t = ColumnarTableBuilder::new(schema.clone(), Default::default(), None, id, lvl);
    t.append_block(&b, 0);
    let mut fb = ColumnarFileBuilder::new(id, Some(snap.into()), None);
    fb.add_table(t);
    let bytes: Bytes = fb.build().0.into();
    let opts = dfs::Options::default().with_type(FileType::Columnar);
    block_on(engine.fs.create(id, bytes.clone(), opts)).unwrap();
    let f = ColumnarFile::open(
        Arc::new(InMemFile::new(id, bytes)),
        None,
        Default::default(),
    )
    .unwrap();
    let cc = f.to_columnar_create(lvl as usize);
    meta.add_file(id, crate::FileMeta::from_columnar_table(&cc));
    f
}

fn install_table_schema(
    engine: &TestEngine,
    tx: &tikv_util::mpsc::Sender<crate::test_engine::ApplyTask>,
    schema: &Schema,
    built: bool,
) -> (Arc<crate::Shard>, u64) {
    let shard_id = prepare_table_region(engine, tx, KEYSPACE_ID, schema.table_id);
    let shard = engine.get_shard(shard_id).unwrap();
    let sid = engine.id_allocator.alloc_id(1).unwrap()[0];
    let bytes = Bytes::from(build_schema_file(KEYSPACE_ID, 10, vec![schema.clone()], 0));
    let opts = dfs::Options::default().with_type(FileType::Schema);
    block_on(engine.fs.create(sid, bytes.clone(), opts)).unwrap();
    let sf = SchemaFile::open(Arc::new(InMemFile::new(sid, bytes))).unwrap();
    let mut builder = ShardDataBuilder::new(shard.get_data());
    builder.set_schema(10, 0, Some(sf));
    if built {
        builder.set_columnar_table_ids(vec![schema.table_id]);
    }
    shard.set_data(builder.build());
    shard.initial_flushed.store(true, Ordering::SeqCst);
    (shard, sid)
}

fn setup_l2_gc(
    tid: i64,
    ch: bool,
    vec_idx: bool,
) -> (TestEngine, Arc<crate::Shard>, Schema, crate::ShardMeta) {
    let (engine, tx) = new_test_engine_opt_with_custom_options(true, DEF_BLOCK_SIZE, "", |o| {
        o.set_build_columnar(true);
        o.set_enable_columnar_gc(true);
        o.enable_watch_gc_states = true;
        o.set_build_fts_index(false);
    });
    let mut s = new_schema(tid, ch);
    if vec_idx {
        let vi = crate::table::columnar::VectorIndexDef {
            index_id: 1,
            col_id: 1,
            dimension: 3,
            index_kind: "HNSW".into(),
            specs: Default::default(),
        };
        s = Schema::new(SchemaBuf::new(
            tid,
            s.handle_column.clone(),
            s.version_column.clone(),
            s.columns.clone(),
            vec![],
            0,
            vec![vi],
            vec![],
            StorageClassSpec::default(),
            None,
        ));
    }
    let (shard, sid) = install_table_schema(&engine, &tx, &s, true);
    let mut meta = crate::ShardMeta::default();
    (meta.seq, meta.ver, meta.columnar_table_ids) = (1, shard.ver, vec![tid]);
    meta.columnar_l2_snap_version = 20.into();
    meta.schema.update_by_restore(sid, 10, 0);
    (engine, shard, s, meta)
}

#[rstest::rstest]
#[case(false, 8, false)] // 3/11, ineligible.
#[case(false, 7, true)] // 30%, L0+L1 coexisting.
#[case(true, 0, true)] // Full delete -> zero physical L2, logical watermark kept.
fn test_columnar_l2_tombstone_gc(#[case] ch: bool, #[case] live: i32, #[case] eligible: bool) {
    let (engine, shard, schema, mut meta) = setup_l2_gc(30, ch, false);
    let mut lvls = ColumnarLevels::new();
    lvls.l2_snap_version = 20.into();
    lvls.add_file(
        2,
        put_l2_gc_col(&engine, &schema, &mut meta, (2, 20, 0..3, true, ch)),
    );
    if live > 0 {
        for (l, sv, r) in [(2, 20, 3..3 + live), (1, 25, 20..21), (0, 30, 30..31)] {
            lvls.add_file(
                l as usize,
                put_l2_gc_col(&engine, &schema, &mut meta, (l, sv, r, false, ch)),
            );
        }
    }
    lvls.sort();
    let mut b = ShardDataBuilder::new(shard.get_data());
    b.set_columnar_levels(lvls);
    shard.set_data(b.build());
    let sp = if live == 0 { 100 } else { 200 };
    assert!(!shard.check_need_columnar_gc(&meta, sp - 1));
    let gs = super::gc_state(KEYSPACE_ID, true, sp);
    engine.apply_gc_states_changes(vec![txn_types::GcStateChange::Upsert(gs)]);
    assert_eq!(shard.check_need_columnar_gc(&meta, sp), eligible);
    if !eligible {
        return;
    }
    let mut cs = block_on(engine.compact(shard.clone())).unwrap().unwrap();
    // This fixture runs the worker directly, before the runner accepts Finish.
    assert!(shard.pending_ops.read().unwrap().columnar_gc.is_none());
    let task_id = 1;
    let id_ver = shard.id_ver();
    let pending = Some((task_id, 10, meta.schema.file_id()));
    shard.set_pending_columnar_gc(pending);
    let comp = cs.get_columnar_compaction().clone();
    assert!(crate::is_columnar_l2_gc(&comp) && !comp.is_manual_major_compaction);

    // Unrelated memtable switch + row flush keep GC valid while deferring
    // scheduling; safe-point drop or disjoint L2 promotion in meta rejects.
    let mut sw = ShardDataBuilder::new(shard.get_data());
    let mut mems = shard.get_data().mem_tbls.clone();
    mems.insert(0, mems[0].new_empty_like());
    sw.set_mem_tbls(mems);
    let mut cl = shard.get_data().col_levels.clone();
    let l0f = super::new_l0table_file(&engine, 9999, [0; 3], [1, 0, 0], 100, [false; 3]);
    let l0 = super::L0Table::new(
        l0f,
        BlockCache::None,
        false,
        crate::EncryptionState::Disabled,
    )
    .unwrap()
    .unwrap();
    cl.unconverted_l0s.push(l0);
    sw.set_columnar_levels(cl);
    shard.set_data(sw.build());
    assert!(!shard.needs_columnar_l2_gc(&shard.get_data(), sp));
    let matches_gc =
        |m: &crate::ShardMeta, s: u64| shard.matches_columnar_gc(Some((m, task_id)), &comp, s);
    assert!(matches_gc(&meta, sp));
    if live > 0 {
        assert!(!matches_gc(&meta, sp - 1));
        engine.set_shard_active(shard.id, false);
        assert!(!matches_gc(&meta, sp));
        shard.set_active(true);
        shard.set_pending_columnar_gc(Some((task_id + 1, 10, meta.schema.file_id())));
        assert!(!matches_gc(&meta, sp));
        // Rejecting a non-owning GC result must not clear compacting or pending state.
        shard.set_compacting(true);
        assert!(
            !engine.reject_pending_columnar_gc(id_ver, task_id, false) && shard.is_compacting()
        );
        assert!(shard.pending_ops.read().unwrap().columnar_gc.is_some());

        shard.set_pending_columnar_gc(pending);
        assert!(matches_gc(&meta, sp));
        // Marking proposed blocks unproposed rejection from clobbering it, while
        // proposed rejection releases it.
        assert!(
            shard.try_begin_columnar_gc_proposal(&meta, task_id, &comp, sp)
                && !matches_gc(&meta, sp)
        );
        assert!(
            !engine.reject_pending_columnar_gc(id_ver, task_id, false) && shard.is_compacting()
        );
        shard.set_active(false);
        engine.meta_committed(&cs, true);
        assert!(shard.is_compacting() && engine.reject_pending_columnar_gc(id_ver, task_id, true));
        assert!(!shard.is_compacting() && shard.pending_ops.read().unwrap().columnar_gc.is_none());
        shard.set_active(true);

        shard.set_pending_columnar_gc(pending);
        let mut stale = meta.clone();
        stale.columnar_l2_snap_version = 30.into();
        put_l2_gc_col(&engine, &schema, &mut stale, (2, 30, 40..41, false, ch));
        assert!(!stale.matches_columnar_l2_gc(&comp) && !matches_gc(&stale, sp));
    }

    // Auto GC keeps manual request, L0/L1, and logical watermark (including
    // snapshot).
    shard.set_property(
        crate::MANUAL_MAJOR_COMPACTION,
        crate::MANUAL_MAJOR_COMPACTION_ENABLE_COLUMNAR,
    );
    cs.sequence = shard.get_meta_sequence() + 1;
    meta.seq = cs.sequence - 1;
    meta.apply_change_set(&cs);
    let mut dup = cs.clone();
    dup.sequence = meta.seq + 1;
    assert!(meta.is_duplicated_change_set(&mut dup));
    let prep = engine.prepare_change_set(cs, Default::default()).unwrap();
    engine.apply_change_set(&prep).unwrap();
    engine.apply_change_set(&prep).unwrap();
    assert!(shard.has_pending_manual_major_compaction());
    assert!(!shard.matches_columnar_gc(Some((&meta, task_id)), prep.get_columnar_compaction(), sp));
    let d = shard.get_data();
    assert_eq!(
        (
            d.col_levels.l2_snap_version.into_inner(),
            d.columnar_table_ids.as_slice()
        ),
        (20, &[30][..])
    );
    assert!(d.schema_file.is_some() && !shard.check_need_columnar_gc(&meta, sp));
    if live > 0 {
        let counts = (
            d.get_col_table_counts(0),
            d.get_col_table_counts(1),
            d.get_col_table_counts(2),
        );
        assert_eq!(counts, (1, 1, 1));
        assert_eq!(
            d.col_levels.levels[2].files[0].row_counts(),
            Some((live as u64, 0))
        );
    } else {
        assert_eq!(d.get_col_table_counts(2), 0);
        let restored = crate::ShardMeta::new(meta.engine_id, &meta.to_change_set());
        assert_eq!(restored.columnar_l2_snap_version.into_inner(), 20);
        assert!(restored.files.values().all(|fm| !fm.is_columnar_file()));
    }
}

#[rstest::rstest]
#[case::empty(false, false)]
#[case::vector_protected_l0(true, false)]
#[case::fts_protected_l0(false, true)]
fn test_columnar_empty_manual_major_eligibility_and_switch(
    #[case] vec_p: bool,
    #[case] fts_p: bool,
) {
    let (engine, shard, schema, mut meta) = setup_l2_gc(31, false, vec_p);
    let (k, v) = (
        crate::MANUAL_MAJOR_COMPACTION,
        crate::MANUAL_MAJOR_COMPACTION_ENABLE_COLUMNAR,
    );
    shard.set_active(false);
    meta.set_property(k, v);
    let mut lvls = ColumnarLevels::new();
    lvls.l2_snap_version = 20.into();
    let mut d = ShardDataBuilder::new(shard.get_data());
    if vec_p || fts_p {
        lvls.add_file(
            0,
            put_l2_gc_col(&engine, &schema, &mut meta, (0, 30, 10..12, false, false)),
        );
        if vec_p {
            let vid = engine.id_allocator.alloc_id(1).unwrap()[0];
            let (_, vd) = build_test_vector_index_file(vid, 31);
            let vf = VectorIndexFile::new(Arc::new(InMemFile::new(vid, vd)), 1, None).unwrap();
            let mut idx = VectorIndexes::default();
            idx.add_index_file(vf);
            idx.update_snap_version(31, 1, 1, 20.into());
            d.set_vector_indexes(idx);
            let mut vi = kvenginepb::VectorIndex::new();
            (vi.table_id, vi.index_id, vi.col_id, vi.snap_version) = (31, 1, 1, 20);
            meta.vector_indexes.push(vi);
        } else {
            let mut fts = crate::table::fts::FtsLevels::default();
            fts.l0_snap_version = 20.into();
            d.set_fts_levels(fts);
            meta.fts_l0_snap_version = 20.into();
        }
    }
    d.set_columnar_levels(lvls);
    shard.set_data(d.build());
    shard.set_active(true);
    shard.set_property(k, v);
    shard.refresh_states();
    let check_empty = |m: &crate::ShardMeta| shard.matches_empty_manual_columnar_completion(m);
    assert!(shard.get_compaction_priority().is_none() && check_empty(&meta));

    // Disabled switch, zero watermark, unconverted L0, and unflushed memtable all
    // defer.
    engine.opts.set_build_columnar(false);
    assert!(!check_empty(&meta));
    engine.opts.set_build_columnar(true);
    meta.columnar_l2_snap_version = 0.into();
    assert!(!check_empty(&meta));
    meta.columnar_l2_snap_version = 20.into();
    meta.unconverted_l0s.push(999);
    assert!(!check_empty(&meta));
    meta.unconverted_l0s.clear();
    let write_mem = |cf: usize, key: &[u8], val: &[u8], ts: u64| {
        let mut wb = WriteBatch::new(shard.id);
        wb.set_sequence(shard.get_write_sequence() + 1);
        wb.put(cf, key, val, ts as u8, &[0; 16], ts);
        engine.write(&mut wb, &[]);
    };
    write_mem(LOCK_CF, b"lk1", b"lv1", 0);
    assert!(shard.get_data().mem_tbls.iter().any(|t| t.size() > 0) && check_empty(&meta));
    write_mem(WRITE_CF, b"k1", b"v1", 10);
    assert!(!check_empty(&meta));

    if vec_p || fts_p {
        let mut b = ShardDataBuilder::new(shard.get_data());
        if vec_p {
            let mut idx = shard.get_data().vector_indexes.clone();
            idx.update_snap_version(31, 1, 1, 30.into());
            b.set_vector_indexes(idx);
        } else {
            let mut fts = (*shard.get_data().fts_levels).clone();
            fts.l0_snap_version = 30.into();
            b.set_fts_levels(fts);
        }
        shard.set_data(b.build());
        engine.opts.set_build_columnar(false);
        shard.refresh_states();
        assert!(matches!(
            shard.get_compaction_priority(),
            Some(CompactionPriority::ColumnarMajor {
                is_manual: true,
                ..
            })
        ));
        engine.try_trigger_compact(&shard);
        assert!(!shard.is_compacting() && !check_empty(&meta));
    }
}

fn ingest_sst(engine: &TestEngine, rows: std::ops::Range<usize>, version: u64) -> SsTable {
    let id = engine.id_allocator.alloc_id(1).unwrap()[0];
    new_sst_table_for_columnar(engine, id, 30, rows.start, rows.end, version, &mut vec![])
}

fn add_ingest_sst(
    engine: &TestEngine,
    cs: &mut ChangeSet,
    rows: std::ops::Range<usize>,
    level: usize,
) -> SsTable {
    let sst = ingest_sst(engine, rows, 100);
    cs.mut_ingest_files()
        .mut_table_creates()
        .push(sst.to_table_create(WRITE_CF, level));
    sst
}

fn read_ingest_rows(snap: &SnapAccess, schema: &Schema, read_ts: u64, end: Option<i64>) -> Block {
    let mut reader = snap
        .new_columnar_mvcc_reader(schema.table_id, &schema.columns, None, read_ts, None)
        .unwrap()
        .unwrap();
    block_on(reader.set_int_handle_range(0, end)).unwrap();
    block_on(reader.read_all())
}

fn check_incremental_conversion(cs: &ChangeSet) -> &kvenginepb::ColumnarCompaction {
    let result = cs.get_columnar_compaction();
    assert_eq!(result.target_level, 0);
    let change = result.get_columnar_change();
    assert!(change.get_columnar_deletes().is_empty());
    result
}

fn run_compaction(
    engine: &TestEngine,
    task: impl std::future::Future<Output = Option<crate::Result<ChangeSet>>>,
) -> ChangeSet {
    engine.fs.get_runtime().block_on(task).unwrap().unwrap()
}

fn apply_synchronously(engine: &TestEngine, shard: &crate::Shard, mut cs: ChangeSet) -> ChangeSet {
    cs.sequence = shard.get_meta_sequence() + 1;
    let prepared = engine.prepare_change_set(cs, Default::default()).unwrap();
    engine.apply_change_set(&prepared).unwrap();
    prepared.change_set
}

#[rstest::rstest]
#[case(true, false)]
#[case(false, false)]
#[case(true, true)]
fn test_ingest_during_columnar_conversion(#[case] built: bool, #[case] flush: bool) {
    let table_id = 30;
    let (engine, apply_tx) =
        new_test_engine_opt_with_custom_options(true, DEF_BLOCK_SIZE, "", |opts| {
            opts.for_restore = true; // Drive compaction synchronously.
            opts.set_build_columnar(true);
        });
    let schema = new_schema(table_id, false);
    let (shard, sid) = install_table_schema(&engine, &apply_tx, &schema, built);
    let shard_id = shard.id;
    let apply = |cs| {
        let (tx, rx) = tikv_util::mpsc::bounded(1);
        apply_tx
            .send(crate::test_engine::ApplyTask::new_cs(cs, tx))
            .unwrap();
        rx.recv().unwrap().unwrap()
    };
    let ingest = |start, level| {
        let mut cs = crate::new_change_set(shard.id, shard.ver);
        let sst = add_ingest_sst(&engine, &mut cs, start..start + 10, level);
        apply(cs);
        (sst.id(), sst.kv_size)
    };
    let compact = || run_compaction(&engine, engine.compact(shard.clone()));
    let check_scan = |snap: &SnapAccess, read_ts| {
        assert!(
            snap.filter_columnar_table_ids_not_empty(&[table_id])
                .unwrap()
                .contains(&table_id)
        );
        let block = read_ingest_rows(snap, &schema, read_ts, Some(30));
        let deleted = flush && read_ts >= 120;
        let expected: Vec<i64> = (0..30).filter(|&i| !deleted || i != 10).collect();
        assert_eq!(block.length(), expected.len());
        for (row, handle) in expected.into_iter().enumerate() {
            let value = if deleted && handle == 29 { 99 } else { handle };
            assert_eq!(block.handles.get_not_null_value(row).get_i64_le(), handle);
            assert_eq!(
                block.versions.get_version(row),
                if value == 99 { 120 } else { 100 }
            );
            assert_eq!(block.columns[0].get_not_null_value(row).get_i64_le(), value);
            assert_eq!(
                block.columns[1].get_not_null_value(row),
                "abc_1".repeat(1 + value as usize % 16).as_bytes()
            );
        }
    };
    let force_flush = |wb| {
        let count = shard.get_data().l0_tbls.len();
        write_data(wb, &apply_tx);
        let mut switch = WriteBatch::new(shard_id);
        switch.set_switch_mem_table();
        write_data(switch, &apply_tx);
        assert!(try_wait(|| shard.get_data().l0_tbls.len() > count, 5));
    };
    let row_key = |handle| engine.key_builder.gen_row_outer_key(table_id, handle);
    let row_value = |handle| {
        engine
            .key_builder
            .gen_row_val(&Mutex::new(EvalContext::default()), handle)
    };
    if flush {
        let mut wb = WriteBatch::new(shard_id);
        wb.put(WRITE_CF, &row_key(40), &row_value(40), 0, &[], 110);
        force_flush(wb);
    }

    // Hold the completed result before publication. Both late ranges have
    // received their apply acknowledgements when we release it.
    let (a, a_bytes) = ingest(0, 3);
    let frozen = compact();
    let result = frozen.get_columnar_compaction();
    assert_eq!(result.target_level, if built { 0 } else { 2 });
    assert_eq!(result.row_ssts, [a]);
    if !flush {
        assert_eq!(result.converted_kv_bytes, a_bytes);
    }
    // The worker scans B before C by level. Publication must preserve C, B.
    let (c, c_bytes) = ingest(20, 3);
    let (b, b_bytes) = ingest(10, 1);
    if flush {
        let mut wb = WriteBatch::new(shard_id);
        wb.delete(WRITE_CF, &row_key(10), 120);
        wb.put(WRITE_CF, &row_key(29), &row_value(99), 0, &[], 120);
        force_flush(wb);
    }
    let before = shard.new_snap_access();
    if built {
        check_scan(&before, 150);
    } else {
        before
            .filter_columnar_table_ids_not_empty(&[table_id])
            .unwrap_err();
    }
    let ranges = [(shard.outer_start.clone(), shard.outer_end.clone())];
    let snapshot = |snap: &SnapAccess| -> ChangeSet {
        protobuf::parse_from_bytes(&snap.marshal(&ranges, true, false).1).unwrap()
    };
    let mut meta = crate::ShardMeta::new(1, &snapshot(&before));
    assert!(!meta.is_duplicated_columnar_compaction(result));
    let clear = run_compaction(&engine, engine.trigger_remove_columnar_compaction(&shard));
    assert!(!meta.is_duplicated_columnar_compaction(clear.get_columnar_compaction()));
    let mut stale = meta.clone();
    stale.schema.update_by_restore(sid, 10, 1);
    assert!(stale.is_duplicated_columnar_compaction(result));
    let mut publish = frozen.clone();
    publish.sequence = apply(frozen);
    meta.apply_change_set(&publish);
    assert!(meta.is_duplicated_columnar_compaction(publish.get_columnar_compaction()));
    assert!(meta.is_duplicated_columnar_compaction(clear.get_columnar_compaction()));
    assert_eq!(meta.unconverted_ingest_files, [c, b]);
    assert_eq!(meta.unconverted_l0s.len(), usize::from(flush));
    let after = shard.new_snap_access();
    let saved = snapshot(&after);
    assert_eq!(saved.get_snapshot().unconverted_ingest_files, [c, b]);
    let restored = crate::ShardMeta::new(1, &saved);
    assert_eq!(restored.unconverted_l0s, meta.unconverted_l0s);
    assert_eq!(restored.columnar_table_ids, meta.columnar_table_ids);
    assert_eq!(restored.columnar_revision, meta.columnar_revision);
    assert_eq!(
        restored.columnar_l2_snap_version,
        meta.columnar_l2_snap_version
    );
    assert!(restored.is_duplicated_columnar_compaction(publish.get_columnar_compaction()));
    for ts in [110, 150] {
        let mut iter = after.new_iterator(WRITE_CF, false, false, Some(ts), false);
        iter.set_range(row_key(0).into(), row_key(30).into())
            .unwrap();
        for handle in 0..30 {
            let changed = flush && ts >= 120;
            if changed && handle == 10 {
                continue;
            }
            let item = after.get(WRITE_CF, &row_key(handle), ts).unwrap();
            let updated = changed && handle == 29;
            assert_eq!(item.version, if updated { 120 } else { 100 });
            assert_eq!(
                item.get_value(),
                row_value(if updated { 99 } else { handle })
            );
            assert!(iter.valid());
            assert_eq!(iter.key(), row_key(handle));
            assert_eq!(iter.version(), item.version);
            assert_eq!(iter.val().unwrap(), item.get_value());
            iter.next().unwrap();
        }
        assert!(!iter.valid());
        check_scan(&after, ts);
    }
    if built && !flush {
        let mut ctx = SnapCtx {
            master_key: engine.get_master_key(),
            encryption_key_manager: engine.get_encryption_key_manager(),
            prepare_type: PrepareType::ColumnarOnly,
            ..SnapCtx::for_test(engine.fs.clone(), engine.get_txn_chunk_manager())
        };
        let runtime = engine.fs.get_runtime();
        let restore = |ctx: &SnapCtx, cs| {
            runtime.block_on(SnapAccess::from_change_set("pending", ctx, cs, true))
        };
        let err = restore(&ctx, saved.clone()).unwrap_err();
        assert!(err.to_string().contains("columnar-only snapshot"));
        ctx.prepare_type = PrepareType::All;
        check_scan(&restore(&ctx, saved.clone()).unwrap(), 150);
        // A split inside the pending SST must bound a full-table read.
        let mut child = snapshot(&before);
        child.mut_snapshot().outer_start = row_key(12).to_vec();
        child.mut_snapshot().outer_end = row_key(18).to_vec();
        let child = restore(&ctx, child).unwrap();
        let block = read_ingest_rows(&child, &schema, 150, None);
        assert_eq!(block.length(), 6);
        assert_eq!(block.handles.get_not_null_value(0).get_i64_le(), 12);
        assert_eq!(block.handles.get_not_null_value(5).get_i64_le(), 17);
        let mut broken = saved;
        broken
            .mut_snapshot()
            .unconverted_ingest_files
            .push(u64::MAX);
        restore(&ctx, broken).unwrap_err();
    }
    let next = compact();
    let result = check_incremental_conversion(&next);
    assert_eq!(result.row_ssts, [c, b]);
    assert!(!meta.is_duplicated_columnar_compaction(result));
    if !flush {
        assert_eq!(result.converted_kv_bytes, b_bytes + c_bytes);
    }
    apply(next);
    assert!(!shard.get_data().has_pending_columnar_inputs());
    check_scan(&shard.new_snap_access(), 110);
    check_scan(&shard.new_snap_access(), 150);
    check_scan(&after, 150);
}

#[test]
fn test_stale_schema_clear_retains_unbuilt_table_on_replay() {
    let (engine, shard, ..) = setup_l2_gc(30, false, false);
    shard.set_active(false);
    shard.set_outdated_schema_ver(10);
    let ingest = |handles: std::ops::Range<usize>| {
        let mut ingest = crate::new_change_set(shard.id, shard.ver);
        for i in handles {
            add_ingest_sst(&engine, &mut ingest, i..i + 1, 3);
        }
        apply_synchronously(&engine, &shard, ingest);
    };
    ingest(0..32);
    assert_eq!(
        shard.get_data().col_levels.unconverted_ingest_files.len(),
        32
    );
    assert!(shard.get_compaction_priority().is_none());
    ingest(32..33);
    assert!(matches!(
        shard.get_compaction_priority(),
        Some(CompactionPriority::ColumnarClear)
    ));
    let snapshot = || shard.new_snap_access().display();
    let mut meta = crate::ShardMeta::new(1, &snapshot());
    let clear = run_compaction(&engine, engine.trigger_remove_columnar_compaction(&shard));
    let clear = apply_synchronously(&engine, &shard, clear);
    meta.apply_change_set(&clear);
    assert!(shard.get_compaction_priority().is_none());
    for saved in [meta.to_change_set(), snapshot()] {
        let replay = crate::ShardMeta::new(1, &saved);
        assert_eq!(
            replay.schema.file_id(),
            shard.get_schema_file().unwrap().get_file_id()
        );
        assert_eq!(replay.schema.file_ver(), 10);
        assert!(replay.columnar_table_ids.is_empty());
        assert!(!replay.has_pending_columnar_inputs());
        assert!(replay.is_duplicated_columnar_compaction(clear.get_columnar_compaction()));
    }
}

#[test]
fn test_legacy_ingest_rebuilds_last_table_with_pending_l0() {
    use tidb_query_datatype::codec::table::encode_index_seek_key;

    let (engine, tx) = new_test_engine_opt(true, DEF_BLOCK_SIZE, "");
    engine.opts.set_build_columnar(true);
    let schema = new_schema(30, false);
    let (shard, _) = install_table_schema(&engine, &tx, &schema, true);
    // Keep the index flush pending until the unmarked ingest invalidates table 30.
    shard.set_outdated_schema_ver(10);
    let mut key = keyspace_prefix(KEYSPACE_ID);
    key.extend(encode_index_seek_key(30, 1, b"index"));
    let mut wb = WriteBatch::new(shard.id);
    wb.put(WRITE_CF, &key, b"v", 0, &[], 100);
    wb.set_switch_mem_table();
    write_data(wb, &tx);
    assert!(try_wait(|| shard.has_unconverted_l0s(), 5));

    let mut cs = crate::new_change_set(shard.id, shard.ver);
    add_ingest_sst(&engine, &mut cs, 0..10, 3);
    // Reserve the next apply sequence for the pre-upgrade Raft entry.
    cs.sequence = write_data(WriteBatch::new(shard.id), &tx);
    shard.set_active(false);
    shard.set_outdated_schema_ver(0);
    let prepared = engine.prepare_change_set(cs, Default::default()).unwrap();
    engine.apply_raft_change_set(&prepared).unwrap();
    assert!(matches!(
        shard.get_compaction_priority(),
        Some(CompactionPriority::ColumnarClear)
    ));
    assert!(block_on(engine.trigger_l0_to_columnar(&shard)).is_none());

    engine.set_shard_active(shard.id, true);
    assert!(wait_columnar_compaction_idle(&engine, &shard));
    assert!(!shard.get_data().has_pending_columnar_inputs());
    assert_eq!(shard.get_data().columnar_table_ids, [30]);
    let rows = read_ingest_rows(&shard.new_snap_access(), &schema, 150, None);
    assert_eq!(rows.length(), 10);
}

#[rstest::rstest]
#[case(1)]
#[case(4)]
fn test_ingest_conversion_cost_is_independent_of_batching(#[case] batches: usize) {
    let (engine, shard, ..) = setup_l2_gc(30, false, false);
    // Keep the runner idle while examining the exact requests and responses.
    shard.set_active(false);
    let mut expected = HashMap::new();
    let mut converted = 0;
    let mut requests = 0;
    for batch in 0..batches {
        let mut cs = crate::new_change_set(shard.id, shard.ver);
        for i in (batch..36).step_by(batches) {
            let sst = add_ingest_sst(&engine, &mut cs, i * 10..i * 10 + 10, 3);
            expected.insert(sst.id(), sst.kv_size);
        }
        apply_synchronously(&engine, &shard, cs);
        while !expected.is_empty() {
            assert!(matches!(
                shard.get_compaction_priority(),
                Some(CompactionPriority::L0ToColumnar)
            ));
            let cs = run_compaction(&engine, engine.trigger_l0_to_columnar(&shard));
            let result = check_incremental_conversion(&cs);
            assert_eq!(result.row_ssts.len(), expected.len().min(32));
            let bytes: u64 = result
                .row_ssts
                .iter()
                .map(|id| expected.remove(id).unwrap())
                .sum();
            assert_eq!(result.converted_kv_bytes, bytes);
            converted += bytes;
            requests += 1;
            apply_synchronously(&engine, &shard, cs);
        }
    }
    assert!(!shard.get_data().has_pending_columnar_inputs());
    assert_eq!(requests, if batches == 1 { 2 } else { 4 });
    info!("ingest conversion cost"; "batches" => batches, "requests" => requests, "converted_kv_bytes" => converted);
}

#[test]
fn test_columnar_major_compaction() {
    use crate::table::columnar::{ColumnarMergeReader, ColumnarMvccReader};

    ::test_util::init_log_for_test();
    let keyspace_id = KEYSPACE_ID;
    let table_id = 30;
    let (engine, apply_tx) = new_test_engine_opt(true, DEF_BLOCK_SIZE, "");
    let allocate_id = || engine.id_allocator.alloc_id(1).unwrap()[0];
    engine.opts.set_build_columnar(true);
    let shard_id = prepare_table_region(&engine, &apply_tx, keyspace_id, table_id);
    let shard = engine.get_shard(shard_id).unwrap();
    let schema = new_schema(table_id, false);
    let schemas = vec![schema.clone()];
    let schema_version = 10;
    let schema_file_data = build_schema_file(keyspace_id, schema_version, schemas, 0);
    let fs = engine.fs.clone();
    let schema_raw_file = Arc::new(InMemFile::new(allocate_id(), Bytes::from(schema_file_data)));
    fs.get_runtime()
        .block_on(
            fs.create(
                schema_raw_file.id(),
                schema_raw_file
                    .read(0, schema_raw_file.size() as usize)
                    .unwrap(),
                dfs::Options::default().with_type(FileType::Schema),
            ),
        )
        .unwrap();
    let schema_file = SchemaFile::open(schema_raw_file).unwrap();
    let mut saved_vals = vec![];
    let l1_tbl_0 = new_sst_table_for_columnar(
        &engine,
        allocate_id(),
        table_id,
        300,
        900,
        350,
        &mut saved_vals,
    );
    let l1_tbl_1 = new_sst_table_for_columnar(
        &engine,
        allocate_id(),
        table_id,
        1000,
        1500,
        350,
        &mut saved_vals,
    );
    let l2_tbl_0 = new_sst_table_for_columnar(
        &engine,
        allocate_id(),
        table_id,
        0,
        1000,
        100,
        &mut saved_vals,
    );
    let l2_tbl_1 = new_sst_table_for_columnar(
        &engine,
        allocate_id(),
        table_id,
        1000,
        2000,
        100,
        &mut saved_vals,
    );

    let level_handler_1 = LevelHandler::new(1, vec![l1_tbl_0.clone(), l1_tbl_1.clone()]);
    let level_handler_2 = LevelHandler::new(2, vec![l2_tbl_0.clone(), l2_tbl_1.clone()]);
    let mut write_cf = ShardCf::new(WRITE_CF);
    write_cf.set_level(level_handler_1);
    write_cf.set_level(level_handler_2);

    let mut builder = ShardDataBuilder::new(shard.get_data());
    builder.set_cfs([write_cf, ShardCf::new(LOCK_CF), ShardCf::new(EXTRA_CF)]);
    builder.set_schema(schema_file.get_version(), 0, Some(schema_file.clone()));
    builder.set_persisted_version(SnapVersion::new(0, 1));
    shard.set_data(builder.build());
    shard.initial_flushed.store(true, Ordering::SeqCst);
    let id_ver = shard.id_ver();
    *shard.compaction_priority.write().unwrap() = Some(CompactionPriority::ColumnarMajor {
        table_ids_to_add: vec![table_id],
        table_ids_to_clear: vec![],
        is_manual: false,
        schema_version: schema_file.get_version(),
    });
    engine.trigger_compact(id_ver);
    info!("trigger columnar major compaction {}", shard.tag());
    let ok = try_wait(
        || {
            info!(
                "wait columnar major compaction {} l0 files: {}, l1 files: {}, l2 files: {}",
                shard.tag(),
                shard.get_data().col_levels.levels[0].files.len(),
                shard.get_data().col_levels.levels[1].files.len(),
                shard.get_data().col_levels.levels[2].files.len()
            );
            !shard.get_data().col_levels.levels[2].files.is_empty()
        },
        COLUMNAR_COMPACTION_WAIT_TIME,
    );
    assert!(ok, "columnar major compaction failed");
    let snap = shard.new_snap_access();
    let mut mvcc_reader = snap
        .new_columnar_mvcc_reader_without_pack_clean_read(
            table_id,
            &schema.columns,
            None,
            500,
            None,
        )
        .unwrap()
        .unwrap();
    // Use a random end int handle
    let end_handle = thread_rng().gen_range(500..2100);
    block_on(mvcc_reader.set_int_handle_range(0, Some(end_handle))).unwrap();
    let mut block = Block::new(&schema);
    let mvcc_reader_counts = block_on(mvcc_reader.read_block(&mut block, usize::MAX)).unwrap();
    info!("mvcc_reader read block with {} rows", mvcc_reader_counts);
    let mut columnar_readers: Vec<Box<dyn ColumnarReader>> = vec![];
    for tbl in [l1_tbl_0, l1_tbl_1, l2_tbl_0, l2_tbl_1] {
        let iter = tbl.new_iterator(false, false);
        let reader = ColumnarRowTableReader::new(schema.clone(), iter, None, false, None).unwrap();
        columnar_readers.push(Box::new(reader));
    }
    let merged_reader = ColumnarMergeReader::new(schema.clone(), columnar_readers);
    let mut mvcc_row_reader = ColumnarMvccReader::new(Box::new(merged_reader), &schema, 500);
    block_on(mvcc_row_reader.set_int_handle_range(0, Some(end_handle))).unwrap();
    let mut row_block = Block::new(&schema);
    let merge_reader_counts =
        block_on(mvcc_row_reader.read_block(&mut row_block, usize::MAX)).unwrap();
    info!("merge_reader read block with {} rows", merge_reader_counts);
    verify_columnar_with_blocks(&row_block, &block);

    let ok = wait_columnar_compaction_idle(&engine, &shard);
    assert!(ok, "wait other compaction failed");
    assert!(shard.get_data().schema_file.is_some());

    // Remove columnar compaction.
    let data = shard.get_data();
    let mut builder = ShardDataBuilder::new(data);
    // Remove schema file to avoid columnar major compaction to be re-triggered.
    builder.set_schema(0, 0, None);
    shard.set_data(builder.build());
    engine.trigger_compact(id_ver);
    info!("trigger remove columnar compaction {}", shard.tag());
    let ok = try_wait(
        || {
            info!(
                "wait remove columnar compaction {} l0 files: {}, l1 files: {}, l2 files: {}",
                shard.tag(),
                shard.get_data().col_levels.levels[0].files.len(),
                shard.get_data().col_levels.levels[1].files.len(),
                shard.get_data().col_levels.levels[2].files.len()
            );
            shard.get_data().col_levels.levels[2].files.is_empty()
        },
        COLUMNAR_COMPACTION_WAIT_TIME,
    );
    assert!(ok);
    assert_eq!(shard.get_columnar_snap_version(), SnapVersion::zero());
}

#[test]
fn test_flush_tracks_unconverted_l0_when_schema_missing_but_columnar_active() {
    ::test_util::init_log_for_test();
    let keyspace_id = KEYSPACE_ID;
    let table_id = 30;
    let (engine, apply_tx) =
        new_test_engine_opt_with_custom_options(true, DEF_BLOCK_SIZE, "", |opts| {
            // Disable background compaction to avoid racing with this test, while keeping
            // the normal flush apply path.
            opts.for_restore = true;
        });
    let shard_id = prepare_table_region(&engine, &apply_tx, keyspace_id, table_id);
    let shard = engine.get_shard(shard_id).unwrap();
    shard.initial_flushed.store(true, Ordering::SeqCst);

    // Simulate schema-file gap during schema refresh / non-overlap handling.
    // Columnar state is still considered active as long as `columnar_table_ids` is
    // non-empty.
    let data = shard.get_data();
    let mut builder = ShardDataBuilder::new(data);
    builder.set_schema(0, 0, None);
    builder.set_columnar_table_ids(vec![table_id]);
    shard.set_data(builder.build());
    assert!(shard.get_data().schema_file.is_none());
    assert_eq!(shard.get_data().columnar_table_ids, vec![table_id]);

    // Write some data, then force a flush.
    let mut wb = WriteBatch::new(shard_id);
    for handle in 0_i64..10 {
        let key = [
            keyspace_prefix(keyspace_id),
            encode_row_key(table_id, handle),
        ]
        .concat();
        wb.put(WRITE_CF, &key, b"v", 0, &[], 10);
    }
    write_data(wb, &apply_tx);
    let mut wb = WriteBatch::new(shard_id);
    wb.set_switch_mem_table();
    write_data(wb, &apply_tx);

    let ok = try_wait(
        || {
            let data = shard.get_data();
            if data.l0_tbls.is_empty() {
                return false;
            }
            let l0_ids: HashSet<u64> = HashSet::from_iter(data.l0_tbls.iter().map(|t| t.id()));
            let unconverted_ids: HashSet<u64> =
                HashSet::from_iter(data.col_levels.unconverted_l0s.iter().map(|t| t.id()));
            l0_ids == unconverted_ids
        },
        5,
    );
    assert!(
        ok,
        "flush did not append newly flushed L0s into unconverted_l0s when schema_file is None"
    );
}

#[test]
fn test_columnar_major_compaction_multiple_tables() {
    use crate::{
        table::{
            columnar::{ColumnarMergeReader, ColumnarMvccReader},
            table::BoundedDataSet,
        },
        table_id::get_table_id_from_data_bound,
    };

    ::test_util::init_log_for_test();
    let (engine, apply_tx) = new_test_engine_opt(true, DEF_BLOCK_SIZE, "");
    engine.opts.set_build_columnar(true);
    let keyspace_id = KEYSPACE_ID;
    let table_ids = vec![1, 2, 3, 4, 5];
    let mut schemas = vec![];
    // Split to keep tables in same region.
    let split_key_1 = [keyspace_prefix(keyspace_id), encode_row_key_prefix(1)].concat();
    let split_key_2 = [keyspace_prefix(keyspace_id), encode_row_key_prefix(6)].concat();
    let mut splitter = Splitter::new(
        vec![split_key_1, split_key_2],
        IdVer::new(1, 1),
        5,
        apply_tx.clone(),
    );
    let handle = thread::spawn(move || {
        splitter.run();
    });
    handle.join().unwrap();

    for &table_id in &table_ids {
        let schema = new_schema(table_id, false);
        schemas.push(schema);
    }
    let allocate_id = || engine.id_allocator.alloc_id(1).unwrap()[0];
    let schema_version = 10;
    // Build schema file for the first 3 tables.
    let schemas_1 = schemas[0..3].to_vec();
    let schema_file_data_1 = build_schema_file(keyspace_id, schema_version, schemas_1, 0);
    let fs = engine.fs.clone();
    let schema_raw_file_1 = Arc::new(InMemFile::new(
        allocate_id(),
        Bytes::from(schema_file_data_1),
    ));
    fs.get_runtime()
        .block_on(
            fs.create(
                schema_raw_file_1.id(),
                schema_raw_file_1
                    .read(0, schema_raw_file_1.size() as usize)
                    .unwrap(),
                dfs::Options::default().with_type(FileType::Schema),
            ),
        )
        .unwrap();
    let schema_file = SchemaFile::open(schema_raw_file_1).unwrap();
    let mut saved_vals = vec![];
    let mut l1_tbls = vec![];
    let mut l2_tbls = vec![];
    for (idx, &table_id) in table_ids.iter().enumerate().rev() {
        let l1_tbl_0 = new_sst_table_for_columnar(
            &engine,
            allocate_id(),
            table_id,
            300,
            900,
            350 + idx as u64,
            &mut saved_vals,
        );
        l1_tbls.push(l1_tbl_0);
        let l1_tbl_1 = new_sst_table_for_columnar(
            &engine,
            allocate_id(),
            table_id,
            1000,
            1500,
            350 + idx as u64,
            &mut saved_vals,
        );
        l1_tbls.push(l1_tbl_1);
        let l2_tbl_0 = new_sst_table_for_columnar(
            &engine,
            allocate_id(),
            table_id,
            0,
            1000,
            100 + idx as u64,
            &mut saved_vals,
        );
        l2_tbls.push(l2_tbl_0);
        let l2_tbl_1 = new_sst_table_for_columnar(
            &engine,
            allocate_id(),
            table_id,
            1000,
            2000,
            100 + idx as u64,
            &mut saved_vals,
        );
        l2_tbls.push(l2_tbl_1);
    }
    l1_tbls.sort_by_key(|tbl| tbl.smallest().to_vec());
    l2_tbls.sort_by_key(|tbl| tbl.smallest().to_vec());
    let level_handler_1 = LevelHandler::new(1, l1_tbls.clone());
    let level_handler_2 = LevelHandler::new(2, l2_tbls.clone());
    let mut write_cf = ShardCf::new(WRITE_CF);
    write_cf.set_level(level_handler_1);
    write_cf.set_level(level_handler_2);

    let shard = engine.get_shard(7).unwrap();
    let mut builder = ShardDataBuilder::new(shard.get_data());
    builder.set_cfs([write_cf, ShardCf::new(LOCK_CF), ShardCf::new(EXTRA_CF)]);
    builder.set_schema(schema_file.get_version(), 0, Some(schema_file.clone()));
    shard.set_data(builder.build());
    shard.initial_flushed.store(true, Ordering::SeqCst);
    let id_ver = shard.id_ver();
    *shard.compaction_priority.write().unwrap() = Some(CompactionPriority::ColumnarMajor {
        table_ids_to_add: schema_file.export_backend_table_ids(),
        table_ids_to_clear: vec![],
        is_manual: false,
        schema_version: schema_file.get_version(),
    });
    engine.trigger_compact(id_ver);
    info!("trigger columnar major compaction {}", shard.tag());
    let ok = try_wait(
        || {
            info!(
                "wait columnar major compaction {} l0 files: {}, l1 files: {}, l2 files: {}",
                shard.tag(),
                shard.get_data().col_levels.levels[0].files.len(),
                shard.get_data().col_levels.levels[1].files.len(),
                shard.get_data().col_levels.levels[2].files.len()
            );
            !shard.get_data().col_levels.levels[2].files.is_empty()
        },
        COLUMNAR_COMPACTION_WAIT_TIME,
    );
    assert!(ok, "columnar major compaction failed");
    let verify_columnar_for_table = |schema_file: &SchemaFile, snap: &SnapAccess, table_id: i64| {
        let schema = schema_file.get_table(table_id).unwrap();
        let mut mvcc_reader = snap
            .new_columnar_mvcc_reader_without_pack_clean_read(
                table_id,
                &schema.columns,
                None,
                500,
                None,
            )
            .unwrap()
            .unwrap();
        // Use a random end int handle
        let end_handle = thread_rng().gen_range(500..2100);
        block_on(mvcc_reader.set_int_handle_range(0, Some(end_handle))).unwrap();
        let mut block = Block::new(schema);
        let mvcc_reader_counts = block_on(mvcc_reader.read_block(&mut block, usize::MAX)).unwrap();
        info!("mvcc_reader read block with {} rows", mvcc_reader_counts);
        let mut columnar_readers: Vec<Box<dyn ColumnarReader>> = vec![];
        for tbl in l1_tbls.iter().chain(l2_tbls.iter()) {
            let data_bound = tbl.data_bound();
            let (min_table_id, max_table_id) = get_table_id_from_data_bound(data_bound);
            if table_id < min_table_id || table_id > max_table_id {
                continue;
            }
            let iter = tbl.new_iterator(false, false);
            let reader =
                ColumnarRowTableReader::new(schema.clone(), iter, None, false, None).unwrap();
            columnar_readers.push(Box::new(reader));
        }
        let merged_reader = ColumnarMergeReader::new(schema.clone(), columnar_readers);
        let mut mvcc_row_reader = ColumnarMvccReader::new(Box::new(merged_reader), schema, 500);
        block_on(mvcc_row_reader.set_int_handle_range(0, Some(end_handle))).unwrap();
        let mut row_block = Block::new(schema);
        let merge_reader_counts =
            block_on(mvcc_row_reader.read_block(&mut row_block, usize::MAX)).unwrap();
        info!("merge_reader read block with {} rows", merge_reader_counts);
        verify_columnar_with_blocks(&row_block, &block);
    };
    let snap = shard.new_snap_access();
    for table_id in schema_file.export_backend_table_ids() {
        verify_columnar_for_table(&schema_file, &snap, table_id);
    }

    // Add table id 4 & 5 to schema file and remove table id 3 from schema file.
    let schemas_2 = vec![
        schemas[0].clone(),
        schemas[1].clone(),
        schemas[3].clone(),
        schemas[4].clone(),
    ];
    let schema_file_data_2 = build_schema_file(keyspace_id, schema_version + 1, schemas_2, 0);
    let schema_raw_file_2 = Arc::new(InMemFile::new(
        allocate_id(),
        Bytes::from(schema_file_data_2),
    ));
    fs.get_runtime()
        .block_on(
            fs.create(
                schema_raw_file_2.id(),
                schema_raw_file_2
                    .read(0, schema_raw_file_2.size() as usize)
                    .unwrap(),
                dfs::Options::default().with_type(FileType::Schema),
            ),
        )
        .unwrap();
    let schema_file = SchemaFile::open(schema_raw_file_2).unwrap();

    let ok = wait_columnar_compaction_idle(&engine, &shard);
    assert!(ok, "wait other compaction failed");

    let mut builder = ShardDataBuilder::new(shard.get_data());
    builder.set_schema(schema_file.get_version(), 0, Some(schema_file.clone()));
    shard.set_data(builder.build());
    *shard.compaction_priority.write().unwrap() = Some(CompactionPriority::ColumnarMajor {
        table_ids_to_add: vec![4, 5],
        table_ids_to_clear: vec![3],
        is_manual: false,
        schema_version: schema_file.get_version(),
    });
    engine.trigger_compact(id_ver);
    info!("trigger columnar major compaction {}", shard.tag());
    let ok = try_wait(
        || {
            info!(
                "wait columnar major compaction {} l0 files: {}, l1 files: {}, l2 files: {}, columnar_table_ids: {:?}",
                shard.tag(),
                shard.get_data().col_levels.levels[0].files.len(),
                shard.get_data().col_levels.levels[1].files.len(),
                shard.get_data().col_levels.levels[2].files.len(),
                shard.get_data().columnar_table_ids
            );
            !shard.get_data().columnar_table_ids.contains(&3)
                && shard.get_data().columnar_table_ids.contains(&4)
                && shard.get_data().columnar_table_ids.contains(&5)
        },
        COLUMNAR_COMPACTION_WAIT_TIME,
    );
    assert!(ok, "columnar major compaction failed");
    let snap = shard.new_snap_access();
    let table_ids = schema_file.export_backend_table_ids();
    assert!(table_ids.contains(&4));
    assert!(table_ids.contains(&5));
    assert!(!table_ids.contains(&3));
    for table_id in table_ids {
        verify_columnar_for_table(&schema_file, &snap, table_id);
    }

    let ok = wait_columnar_compaction_idle(&engine, &shard);
    assert!(ok, "wait other compaction failed");

    // Test manual columnar major compaction.
    let data = shard.get_data();
    shard.set_data(ShardDataBuilder::new(data).build());
    *shard.compaction_priority.write().unwrap() = Some(CompactionPriority::ColumnarMajor {
        table_ids_to_add: vec![1, 2, 4, 5],
        table_ids_to_clear: vec![],
        is_manual: true,
        schema_version: schema_file.get_version(),
    });
    engine.trigger_compact(id_ver);
    info!("trigger manual columnar major compaction {}", shard.tag());
    let old_file_ids = HashSet::from_iter(shard.get_all_col_files().iter().cloned());
    let ok = wait_columnar_compaction_idle(&engine, &shard);
    assert!(ok, "manual columnar major compaction failed");
    let new_file_ids = HashSet::from_iter(shard.get_all_col_files().iter().cloned());
    assert_ne!(old_file_ids, new_file_ids);
    let table_ids = shard.get_data().columnar_table_ids.clone();
    let snap = shard.new_snap_access();
    assert_eq!(table_ids, vec![1, 2, 4, 5]);
    for table_id in table_ids {
        verify_columnar_for_table(&schema_file, &snap, table_id);
    }

    // Remove columnar compaction.
    let data = shard.get_data();
    shard.set_data(ShardDataBuilder::new(data).build());
    *shard.compaction_priority.write().unwrap() = Some(CompactionPriority::ColumnarClear);
    engine.trigger_compact(id_ver);
    info!("trigger remove columnar compaction {}", shard.tag());
    let ok = try_wait(
        || {
            info!(
                "wait remove columnar compaction {} l0 files: {}, l1 files: {}, l2 files: {}",
                shard.tag(),
                shard.get_data().col_levels.levels[0].files.len(),
                shard.get_data().col_levels.levels[1].files.len(),
                shard.get_data().col_levels.levels[2].files.len()
            );
            shard.get_data().col_levels.levels[2].files.is_empty()
        },
        COLUMNAR_COMPACTION_WAIT_TIME,
    );
    assert!(ok);
    assert_eq!(shard.get_columnar_snap_version(), SnapVersion::zero());
    assert!(shard.get_data().schema_file.is_some());
}

#[test]
fn test_clear_keyspace_accepts_only_new_columnar_build() {
    let (engine, tx) = new_test_engine_opt_with_custom_options(true, DEF_BLOCK_SIZE, "", |opts| {
        opts.for_restore = true;
        opts.set_build_columnar(true);
    });
    let (shard, sid) = install_table_schema(&engine, &tx, &new_schema(30, false), false);
    let build = || {
        let task =
            engine.trigger_columnar_major_compaction_from_sst(&shard, (vec![30], vec![]), 10);
        run_compaction(&engine, task)
    };
    let old = build();
    let prefixes = DeletePrefixes::new_with_keyspace_id(KEYSPACE_ID)
        .merge_prefix(&keyspace_prefix(KEYSPACE_ID));
    shard.set_property(DEL_PREFIXES_KEY, &prefixes.marshal());
    let mut meta = crate::ShardMeta::new(1, &shard.new_snap_access().display());
    assert!(!meta.is_duplicated_columnar_compaction(old.get_columnar_compaction()));
    let mut destroy = crate::new_change_set(shard.id, shard.ver);
    destroy.mut_destroy_range().set_clear_keyspace(true);
    destroy.set_property_key(DEL_PREFIXES_KEY.to_owned());
    destroy.set_property_value(prefixes.marshal());
    let destroy = apply_synchronously(&engine, &shard, destroy);
    meta.apply_change_set(&destroy);
    assert!(meta.clear_destroyed_keyspace(&destroy, 9));
    assert_eq!(shard.get_data().col_levels.revision, destroy.sequence);
    assert_eq!(
        meta.to_change_set().get_snapshot().columnar_revision,
        destroy.sequence
    );
    assert_eq!(shard.get_data().schema_version, 10);
    let task = crate::flush::FlushTask::new_initial(
        &shard,
        crate::flush::InitialFlush {
            mem_tbls: vec![],
            base_version: meta.base_version,
            data_sequence: meta.data_sequence,
            shard_data: shard.get_data(),
            columnar_table_ids: vec![],
            max_ts: meta.max_ts,
            properties: None,
        },
    );
    let initial = block_on(engine.flush_initial(task)).unwrap();
    for snapshot in [
        meta.to_change_set(),
        shard.new_snap_access().display(),
        initial,
    ] {
        let restored = crate::ShardMeta::new(1, &snapshot);
        assert!(!restored.schema.is_valid());
        assert_eq!(restored.schema.file_ver(), 10);
        assert_eq!(restored.columnar_revision, destroy.sequence);
        engine
            .prepare_change_set(snapshot, Default::default())
            .unwrap();
    }

    // Reinstall the same schema so only the cleanup revision fences the old build.
    let mut install = crate::new_change_set(shard.id, shard.ver);
    install.sequence = destroy.sequence + 1;
    install.mut_update_schema_meta().set_file_id(sid);
    install.mut_update_schema_meta().set_version(10);
    assert!(!meta.is_duplicated_change_set(&mut install));
    meta.apply_change_set(&apply_synchronously(&engine, &shard, install));
    let new = build();
    assert_eq!(
        new.get_columnar_compaction().input_columnar_revision,
        destroy.sequence
    );
    assert!(meta.is_duplicated_columnar_compaction(old.get_columnar_compaction()));
    assert!(!meta.is_duplicated_columnar_compaction(new.get_columnar_compaction()));
}

#[test]
fn test_stale_schema_wait_allows_only_eligible_whole_keyspace_destroy_range() {
    let (engine, shard, ..) = setup_l2_gc(30, false, false);
    shard.set_active(false);
    shard.set_outdated_schema_ver(10);

    let mut ingest = crate::new_change_set(shard.id, shard.ver);
    add_ingest_sst(&engine, &mut ingest, 0..2, 3);
    apply_synchronously(&engine, &shard, ingest);
    assert_eq!(
        shard.get_data().col_levels.unconverted_ingest_files.len(),
        1
    );
    assert!(shard.get_compaction_priority().is_none());

    let keyspace = keyspace_prefix(KEYSPACE_ID);
    let check_delete = |prefix: &[u8], schedule_at, ready| {
        let mut prefixes = DeletePrefixes::new_with_keyspace_id(KEYSPACE_ID).merge_prefix(prefix);
        shard.set_property(DEL_PREFIXES_KEY, &prefixes.marshal());
        prefixes.schedule_at = schedule_at;
        shard.pending_ops.write().unwrap().del_prefixes = Arc::new(prefixes);
        shard.refresh_states();

        let actual = shard.get_del_prefixes();
        assert_eq!(
            actual.covers_keyspace_shard(&shard.range),
            prefix == keyspace
        );
        assert_eq!(actual.after_scheduled_time(), schedule_at == 0);
        assert_eq!(
            crate::Shard::ready_to_destroy_range(&actual, &shard.get_data()).unwrap(),
            ready
        );
    };

    // A ready table-only delete and a future whole-keyspace delete both wait.
    let mut table = keyspace.clone();
    table.extend_from_slice(&encode_row_key_prefix(30));
    check_delete(&table, 0, true);
    assert!(shard.get_compaction_priority().is_none());
    check_delete(&keyspace, u64::MAX, false);
    assert!(shard.get_compaction_priority().is_none());

    // Even an expired delete waits for overlapping memtable keys to drain.
    let mut wb = WriteBatch::new(shard.id);
    wb.set_sequence(shard.get_write_sequence() + 1);
    let mut row_key = keyspace.clone();
    row_key.extend_from_slice(&encode_row_key(30, 99));
    wb.put(WRITE_CF, &row_key, b"v", 0, &[], 200);
    engine.write(&mut wb, &[]);
    assert!(shard.get_data().mem_tbls.iter().any(|m| !m.is_empty()));
    check_delete(&keyspace, 0, false);
    assert!(shard.get_compaction_priority().is_none());

    let data = shard.get_data();
    let empty_mems = data.mem_tbls.iter().map(|m| m.new_empty_like()).collect();
    let mut builder = ShardDataBuilder::new(data);
    builder.set_mem_tbls(empty_mems);
    shard.set_data(builder.build());
    check_delete(&keyspace, 0, true);
    assert!(matches!(
        shard.get_compaction_priority(),
        Some(CompactionPriority::DestroyRange)
    ));

    shard.set_active(true);
    let destroy = run_compaction(&engine, engine.compact(shard.clone()));
    assert!(destroy.get_destroy_range().clear_keyspace);
    let destroy = apply_synchronously(&engine, &shard, destroy);
    let data = shard.get_data();
    assert!(data.col_levels.unconverted_ingest_files.is_empty());
    assert_eq!(data.col_levels.revision, destroy.sequence);
    assert!(
        data.get_cf(WRITE_CF)
            .levels
            .iter()
            .all(|l| l.tables.is_empty())
    );
}

#[test]
fn test_columnar_destroy_range() {
    ::test_util::init_log_for_test();
    let keyspace_id = 1;
    let table_id = 30;
    let (engine, apply_tx) = new_test_engine_opt(true, DEF_BLOCK_SIZE, "");
    let allocate_id = || engine.id_allocator.alloc_id(1).unwrap()[0];
    let shard_id = prepare_table_region(&engine, &apply_tx, keyspace_id, table_id);
    let shard = engine.get_shard(shard_id).unwrap();
    let schema = new_schema(table_id, true);
    let schemas = vec![schema.clone()];
    let schema_version = 10;
    let schema_file_data = build_schema_file(keyspace_id, schema_version, schemas, 0);
    let fs = engine.fs.clone();
    let schema_raw_file = Arc::new(InMemFile::new(allocate_id(), Bytes::from(schema_file_data)));
    fs.get_runtime()
        .block_on(
            fs.create(
                schema_raw_file.id(),
                schema_raw_file
                    .read(0, schema_raw_file.size() as usize)
                    .unwrap(),
                dfs::Options::default().with_type(FileType::Schema),
            ),
        )
        .unwrap();
    let schema_file = SchemaFile::open(schema_raw_file).unwrap();
    let opts = dfs::Options::default().with_type(FileType::Columnar);
    let (l0_tbl_0, _) = build_table(allocate_id(), &schema, 0, 600, 500);
    let (l0_tbl_1, _) = build_table(allocate_id(), &schema, 300, 900, 500);
    let (l0_tbl_2, _) = build_table(allocate_id(), &schema, 1000, 2000, 500);
    let (l1_tbl_0, _) = build_table(allocate_id(), &schema, 0, 600, 300);
    let (l1_tbl_1, _) = build_table(allocate_id(), &schema, 300, 900, 400);
    let (l1_tbl_2, _) = build_table(allocate_id(), &schema, 1000, 1500, 400);
    let (l2_tbl_0, _) = build_table(allocate_id(), &schema, 0, 1000, 100);
    let (l2_tbl_1, _) = build_table(allocate_id(), &schema, 1000, 2000, 100);
    for file in [
        &l0_tbl_0, &l0_tbl_1, &l0_tbl_2, &l1_tbl_0, &l1_tbl_1, &l1_tbl_2, &l2_tbl_0, &l2_tbl_1,
    ] {
        info!("build file_id: {}, file size: {}", file.id(), file.size());
        fs.get_runtime()
            .block_on(fs.create(file.id(), file.read(0, file.size() as usize).unwrap(), opts))
            .unwrap()
    }

    let columnar_meta_cache = ColumnarMetaCache::default();
    let mut col_levels = ColumnarLevels::new();
    col_levels.add_file(
        0,
        ColumnarFile::open(l0_tbl_0, None, columnar_meta_cache.clone()).unwrap(),
    );
    col_levels.add_file(
        0,
        ColumnarFile::open(l0_tbl_1, None, columnar_meta_cache.clone()).unwrap(),
    );
    col_levels.add_file(
        0,
        ColumnarFile::open(l0_tbl_2, None, columnar_meta_cache.clone()).unwrap(),
    );
    col_levels.add_file(
        1,
        ColumnarFile::open(l1_tbl_0, None, columnar_meta_cache.clone()).unwrap(),
    );
    col_levels.add_file(
        1,
        ColumnarFile::open(l1_tbl_1, None, columnar_meta_cache.clone()).unwrap(),
    );
    col_levels.add_file(
        1,
        ColumnarFile::open(l1_tbl_2, None, columnar_meta_cache.clone()).unwrap(),
    );
    col_levels.add_file(
        2,
        ColumnarFile::open(l2_tbl_0, None, columnar_meta_cache.clone()).unwrap(),
    );
    col_levels.add_file(
        2,
        ColumnarFile::open(l2_tbl_1, None, columnar_meta_cache.clone()).unwrap(),
    );
    let mut builder = ShardDataBuilder::new(shard.get_data());
    builder.set_schema(schema_file.get_version(), 0, Some(schema_file));
    builder.set_columnar_levels(col_levels);
    builder.set_columnar_table_ids(vec![table_id]);
    shard.set_data(builder.build());
    let mut del_prefixes = DeletePrefixes::new_with_keyspace_id(shard.keyspace_id);
    let mut table_prefix = api_version::ApiV2::get_txn_keyspace_prefix(keyspace_id);
    table_prefix.extend_from_slice(b"t");
    del_prefixes.merge_prefix_in_place(&table_prefix);
    shard.set_property(DEL_PREFIXES_KEY, &del_prefixes.marshal());
    shard.initial_flushed.store(true, Ordering::SeqCst);
    let id_ver = shard.id_ver();
    *shard.compaction_priority.write().unwrap() = Some(CompactionPriority::DestroyRange);
    engine.trigger_compact(id_ver);
    info!("trigger columnar destroy range compaction {}", shard.tag());
    let ok = try_wait(
        || {
            shard
                .get_data()
                .col_levels
                .levels
                .iter()
                .any(|l| l.files.is_empty())
        },
        COLUMNAR_COMPACTION_WAIT_TIME,
    );
    assert!(ok, "columnar destroy range compaction failed");
}

#[test]
fn test_columnar_truncate_ts() {
    ::test_util::init_log_for_test();
    let keyspace_id = KEYSPACE_ID;
    let table_id = 30;
    let (engine, apply_tx) = new_test_engine_opt(true, DEF_BLOCK_SIZE, "");
    let allocate_id = || engine.id_allocator.alloc_id(1).unwrap()[0];
    let shard_id = prepare_table_region(&engine, &apply_tx, keyspace_id, table_id);
    let shard = engine.get_shard(shard_id).unwrap();
    let schema = new_schema(table_id, false);
    let schemas = vec![schema.clone()];
    let schema_version = 10;
    let schema_file_data = build_schema_file(keyspace_id, schema_version, schemas, 0);
    let fs = engine.fs.clone();
    let schema_raw_file = Arc::new(InMemFile::new(allocate_id(), Bytes::from(schema_file_data)));
    fs.get_runtime()
        .block_on(
            fs.create(
                schema_raw_file.id(),
                schema_raw_file
                    .read(0, schema_raw_file.size() as usize)
                    .unwrap(),
                dfs::Options::default().with_type(FileType::Schema),
            ),
        )
        .unwrap();
    let schema_file = SchemaFile::open(schema_raw_file).unwrap();
    let opts = dfs::Options::default().with_type(FileType::Columnar);
    let (l0_tbl_0, _) = build_table(allocate_id(), &schema, 0, 600, 500);
    let (l0_tbl_1, _) = build_table(allocate_id(), &schema, 300, 900, 500);
    let (l0_tbl_2, _) = build_table(allocate_id(), &schema, 1000, 2000, 500);
    let (l1_tbl_0, _) = build_table(allocate_id(), &schema, 0, 600, 300);
    let (l1_tbl_1, _) = build_table(allocate_id(), &schema, 300, 900, 400);
    let (l1_tbl_2, _) = build_table(allocate_id(), &schema, 1000, 1500, 400);
    let (l2_tbl_0, _) = build_table(allocate_id(), &schema, 0, 1000, 100);
    let (l2_tbl_1, _) = build_table(allocate_id(), &schema, 1000, 2000, 100);
    for file in [
        &l0_tbl_0, &l0_tbl_1, &l0_tbl_2, &l1_tbl_0, &l1_tbl_1, &l1_tbl_2, &l2_tbl_0, &l2_tbl_1,
    ] {
        info!("build file_id: {}, file size: {}", file.id(), file.size());
        fs.get_runtime()
            .block_on(fs.create(file.id(), file.read(0, file.size() as usize).unwrap(), opts))
            .unwrap()
    }
    let columnar_meta_cache = ColumnarMetaCache::default();
    let mut col_levels = ColumnarLevels::new();
    col_levels.add_file(
        0,
        ColumnarFile::open(l0_tbl_0, None, columnar_meta_cache.clone()).unwrap(),
    );
    col_levels.add_file(
        0,
        ColumnarFile::open(l0_tbl_1, None, columnar_meta_cache.clone()).unwrap(),
    );
    col_levels.add_file(
        0,
        ColumnarFile::open(l0_tbl_2, None, columnar_meta_cache.clone()).unwrap(),
    );
    col_levels.add_file(
        1,
        ColumnarFile::open(l1_tbl_0, None, columnar_meta_cache.clone()).unwrap(),
    );
    col_levels.add_file(
        1,
        ColumnarFile::open(l1_tbl_1, None, columnar_meta_cache.clone()).unwrap(),
    );
    col_levels.add_file(
        1,
        ColumnarFile::open(l1_tbl_2, None, columnar_meta_cache.clone()).unwrap(),
    );
    col_levels.add_file(
        2,
        ColumnarFile::open(l2_tbl_0, None, columnar_meta_cache.clone()).unwrap(),
    );
    col_levels.add_file(
        2,
        ColumnarFile::open(l2_tbl_1, None, columnar_meta_cache.clone()).unwrap(),
    );
    let mut builder = ShardDataBuilder::new(shard.get_data());
    builder.set_schema(schema_file.get_version(), 0, Some(schema_file));
    builder.set_columnar_levels(col_levels);
    builder.set_columnar_table_ids(vec![table_id]);
    shard.set_data(builder.build());
    shard.initial_flushed.store(true, Ordering::SeqCst);
    let id_ver = shard.id_ver();
    shard.pending_ops.write().unwrap().truncate_ts = Some(200);
    *shard.compaction_priority.write().unwrap() = Some(CompactionPriority::TruncateTs);
    engine.trigger_compact(id_ver);
    info!("trigger columnar truncate ts compaction {}", shard.tag());
    let ok = try_wait(
        || {
            shard.get_data().col_levels.levels[0].files.is_empty()
                && shard.get_data().col_levels.levels[1].files.is_empty()
                && shard.get_data().col_levels.levels[2].files.len() == 2
        },
        COLUMNAR_COMPACTION_WAIT_TIME,
    );
    assert!(ok, "columnar truncate_ts compaction failed");
    let snap = shard.new_snap_access();
    let mut mvcc_reader = snap
        .new_columnar_mvcc_reader_without_pack_clean_read(
            table_id,
            &schema.columns,
            None,
            u64::MAX,
            None,
        )
        .unwrap()
        .unwrap();
    block_on(mvcc_reader.set_int_handle_range(0, Some(3000))).unwrap();
    let mut block = Block::new(&schema);
    let counts = block_on(mvcc_reader.read_block(&mut block, usize::MAX)).unwrap();
    for i in 0..counts {
        assert_eq!(100, block.versions.get_version(i));
    }
}

#[test]
fn test_columnar_trim_over_bound() {
    ::test_util::init_log_for_test();
    let keyspace_id = KEYSPACE_ID;
    let table_id = 30;
    let (engine, apply_tx) = new_test_engine_opt(true, DEF_BLOCK_SIZE, "");
    let allocate_id = || engine.id_allocator.alloc_id(1).unwrap()[0];
    let shard_id = prepare_table_region(&engine, &apply_tx, keyspace_id, table_id);
    let shard = engine.get_shard(shard_id).unwrap();
    let schema = new_schema(table_id, false);
    let schemas = vec![schema.clone()];
    let schema_version = 10;
    let schema_file_data = build_schema_file(keyspace_id, schema_version, schemas, 0);
    let fs = engine.fs.clone();
    let schema_raw_file = Arc::new(InMemFile::new(allocate_id(), Bytes::from(schema_file_data)));
    fs.get_runtime()
        .block_on(
            fs.create(
                schema_raw_file.id(),
                schema_raw_file
                    .read(0, schema_raw_file.size() as usize)
                    .unwrap(),
                dfs::Options::default().with_type(FileType::Schema),
            ),
        )
        .unwrap();
    let schema_file = SchemaFile::open(schema_raw_file).unwrap();
    let opts = dfs::Options::default().with_type(FileType::Columnar);
    let (l0_tbl_0, _) = build_table(allocate_id(), &schema, 0, 600, 500);
    let (l0_tbl_1, _) = build_table(allocate_id(), &schema, 300, 900, 600);
    let (l0_tbl_2, _) = build_table(allocate_id(), &schema, 1000, 2000, 510);
    let (l1_tbl_0, _) = build_table(allocate_id(), &schema, 0, 600, 300);
    let (l1_tbl_1, _) = build_table(allocate_id(), &schema, 300, 900, 410);
    let (l1_tbl_2, _) = build_table(allocate_id(), &schema, 1000, 1500, 420);
    let (l2_tbl_0, _) = build_table(allocate_id(), &schema, 0, 1000, 100);
    let (l2_tbl_1, _) = build_table(allocate_id(), &schema, 1000, 2000, 110);
    for file in [
        &l0_tbl_0, &l0_tbl_1, &l0_tbl_2, &l1_tbl_0, &l1_tbl_1, &l1_tbl_2, &l2_tbl_0, &l2_tbl_1,
    ] {
        info!("build file_id: {}, file size: {}", file.id(), file.size());
        fs.get_runtime()
            .block_on(fs.create(file.id(), file.read(0, file.size() as usize).unwrap(), opts))
            .unwrap()
    }
    let columnar_meta_cache = ColumnarMetaCache::default();
    let mut col_levels = ColumnarLevels::new();
    col_levels.add_file(
        0,
        ColumnarFile::open(l0_tbl_0, None, columnar_meta_cache.clone()).unwrap(),
    );
    col_levels.add_file(
        0,
        ColumnarFile::open(l0_tbl_1, None, columnar_meta_cache.clone()).unwrap(),
    );
    col_levels.add_file(
        0,
        ColumnarFile::open(l0_tbl_2, None, columnar_meta_cache.clone()).unwrap(),
    );
    col_levels.add_file(
        1,
        ColumnarFile::open(l1_tbl_0, None, columnar_meta_cache.clone()).unwrap(),
    );
    col_levels.add_file(
        1,
        ColumnarFile::open(l1_tbl_1, None, columnar_meta_cache.clone()).unwrap(),
    );
    col_levels.add_file(
        1,
        ColumnarFile::open(l1_tbl_2, None, columnar_meta_cache.clone()).unwrap(),
    );
    col_levels.add_file(
        2,
        ColumnarFile::open(l2_tbl_0, None, columnar_meta_cache.clone()).unwrap(),
    );
    col_levels.add_file(
        2,
        ColumnarFile::open(l2_tbl_1, None, columnar_meta_cache.clone()).unwrap(),
    );

    let mut builder = ShardDataBuilder::new(shard.get_data());
    builder.set_schema(schema_file.get_version(), 0, Some(schema_file));
    builder.set_columnar_levels(col_levels);
    builder.set_columnar_table_ids(vec![table_id]);
    shard.set_data(builder.build());
    // Split shard by handle key 800
    let split_key = [keyspace_prefix(keyspace_id), encode_row_key(table_id, 800)].concat();
    let mut splitter = Splitter::new(vec![split_key], IdVer::new(4, 4), 5, apply_tx);
    let handle = thread::spawn(move || {
        splitter.run();
    });
    let ok = try_wait(|| engine.shards.len() == 6, 2);
    assert!(ok, "split failed");
    handle.join().unwrap();

    let shard = engine.get_shard(shard_id).unwrap();
    // Read before trim over bound data.
    shard.initial_flushed.store(true, Ordering::SeqCst);
    let snap = shard.new_snap_access();
    let mut mvcc_reader = snap
        .new_columnar_mvcc_reader_without_pack_clean_read(
            table_id,
            &schema.columns,
            None,
            u64::MAX,
            None,
        )
        .unwrap()
        .unwrap();
    block_on(mvcc_reader.set_int_handle_range(0, Some(3000))).unwrap();
    let mut block = Block::new(&schema);
    let read_before_trim = block_on(mvcc_reader.read_block(&mut block, usize::MAX)).unwrap();

    let id_ver = shard.id_ver();
    shard.pending_ops.write().unwrap().trim_over_bound = true;
    *shard.compaction_priority.write().unwrap() = Some(CompactionPriority::TrimOverBound);
    engine.trigger_compact(id_ver);
    info!(
        "trigger columnar trim over bound compaction {}",
        shard.tag()
    );
    let ok = try_wait(
        || shard.get_data().get_col_table_counts(0) == 2,
        COLUMNAR_COMPACTION_WAIT_TIME,
    );
    assert!(ok, "columnar trim over bound compaction failed");
    std::thread::sleep(Duration::from_secs(2));
    let snap = shard.new_snap_access();
    let mut mvcc_reader = snap
        .new_columnar_mvcc_reader_without_pack_clean_read(
            table_id,
            &schema.columns,
            None,
            u64::MAX,
            None,
        )
        .unwrap()
        .unwrap();
    block_on(mvcc_reader.set_int_handle_range(0, Some(3000))).unwrap();
    let mut block = Block::new(&schema);
    let read_after_trim = block_on(mvcc_reader.read_block(&mut block, usize::MAX)).unwrap();
    info!(
        "read_before_trim: {}, read_after_trim: {}",
        read_before_trim, read_after_trim
    );
    assert!(read_before_trim > read_after_trim);
    for i in 0..read_after_trim {
        let handle = i64::from_le_bytes(
            std::convert::TryInto::try_into(block.handles.get_not_null_value(i)).unwrap(),
        );
        assert!(handle >= 800);
        let version = block.versions.get_version(i);
        if handle == 800 {
            assert!(version == 600 || version == 599 || version == 598);
        }
    }
    // Check old version exists
    let mut mvcc_reader = snap
        .new_columnar_mvcc_reader_without_pack_clean_read(
            table_id,
            &schema.columns,
            None,
            300,
            None,
        )
        .unwrap()
        .unwrap();
    block_on(mvcc_reader.set_int_handle_range(0, Some(3000))).unwrap();
    let mut block = Block::new(&schema);
    let read_old_version = block_on(mvcc_reader.read_block(&mut block, usize::MAX)).unwrap();
    for i in 0..read_old_version {
        let handle = i64::from_le_bytes(
            std::convert::TryInto::try_into(block.handles.get_not_null_value(i)).unwrap(),
        );
        if handle == 800 {
            assert!(block.versions.get_version(i) <= 100);
        }
    }
}

#[test]
fn test_min_max_index_not_in() {
    // not-in condition_values, data, has_null, expected
    let cases: Vec<(Vec<i64>, Vec<i64>, bool, bool)> = vec![
        (vec![2, 3, 5], vec![1, 3, 10], false, true),
        (vec![2, 3, 5], vec![1, 4, 6, 10], false, true),
        (vec![2, 3, 5], vec![0, 3, 15], false, true),
        (vec![2, 3, 5], vec![1, 1, 1], false, true),
        (vec![2, 3, 5], vec![3, 3, 3], false, false),
        (vec![2, 3, 5], vec![3, 3, 3], true, true),
    ];
    for (condition_values, data, has_null, expected) in cases {
        let mut min_max_index = MinMaxIndex::new(1, 8, true);
        let min = *data.iter().min().unwrap();
        let max = *data.iter().max().unwrap();
        min_max_index.push_value(&min.to_le_bytes());
        min_max_index.push_value(&max.to_le_bytes());
        let values = condition_values
            .iter()
            .map(|v| v.to_le_bytes().to_vec())
            .collect::<Vec<Vec<u8>>>();
        min_max_index.push_has_null(has_null);
        min_max_index.push_has_value(true);
        assert_eq!(
            min_max_index.check_not_in(
                0,
                &values,
                tidb_query_datatype::FieldTypeTp::LongLong,
                false
            ),
            expected
        );
    }
}

fn verify_columnar_with_blocks(b1: &Block, b2: &Block) {
    assert_eq!(b1.length(), b2.length());
    let len = b1.length();
    for i in 0..len {
        assert_eq!(
            b1.handles.get_not_null_value(i),
            b2.handles.get_not_null_value(i),
            "{}",
            i
        );
        assert_eq!(b1.versions.get_version(i), b2.versions.get_version(i));
        assert_eq!(b1.versions.is_null(i), b2.versions.is_null(i));
        assert_eq!(b1.columns[0].is_null(i), b2.columns[0].is_null(i));
        assert_eq!(b1.columns[1].is_null(i), b2.columns[1].is_null(i));
        assert_eq!(
            b1.columns[0].get_value(i).unwrap().get_i64_le(),
            b2.columns[0].get_value(i).unwrap().get_i64_le()
        );
        assert_eq!(
            b1.columns[1].get_value(i).unwrap(),
            b2.columns[1].get_value(i).unwrap()
        );
    }
}

fn new_sst_table_for_columnar(
    engine: &TestEngine,
    id: u64,
    table_id: i64,
    begin: usize,
    end: usize,
    version: u64,
    saved_vals: &mut Vec<Rc<Vec<u8>>>,
) -> SsTable {
    let block_size = engine.opts.table_builder_options.block_size;
    let comp_tp = engine.opts.table_builder_options.compression_tps[0];
    let comp_lvl = engine.opts.table_builder_options.compression_lvl;
    let fs = engine.fs.clone();

    let mut builder = table::sstable::builder::Builder::new(
        id,
        block_size,
        comp_tp,
        comp_lvl,
        ChecksumType::Crc32,
        None,
    );
    let ctx = Mutex::new(EvalContext::default());
    for i in begin..end {
        let key = engine.key_builder.gen_row_inner_key(table_id, i);
        let val = Rc::new(engine.key_builder.gen_row_val(&ctx, i));
        // Save the val with Rc, make sure the val_rc stay valid during the iterator
        // lifecycle.
        saved_vals.push(val.clone());
        let val = table::Value::new_with_meta_version(0, version, 0, &val);
        builder.add(key.as_ref(), &val, None).unwrap();
    }
    let mut data_buf = Vec::new();
    builder.finish(0, &mut data_buf).unwrap();
    let data = Bytes::from(data_buf);
    let opts = dfs::Options::default();
    let runtime = fs.get_runtime();
    runtime.block_on(fs.create(id, data.clone(), opts)).unwrap();
    let file = InMemFile::new(id, data);
    SsTable::new(
        Arc::new(file),
        BlockCache::None,
        cloud_encryption::EncryptionState::Disabled,
    )
    .unwrap()
}

/// Builds a row SST whose values are stored in a separate blob table, and
/// persists both files to DFS.
fn new_blob_sst_table_for_columnar(
    engine: &TestEngine,
    table_id: i64,
    begin: usize,
    end: usize,
    version: u64,
    remap: bool,
) -> (SsTable, table::blobtable::BlobTables) {
    let sst_id = engine.id_allocator.alloc_id(1).unwrap()[0];
    let blob_id = engine.id_allocator.alloc_id(1).unwrap()[0];
    let physical_id = if remap {
        engine.id_allocator.alloc_id(1).unwrap()[0]
    } else {
        blob_id
    };
    let block_size = engine.opts.table_builder_options.block_size;
    let mut sst_builder = table::sstable::builder::Builder::new(
        sst_id,
        block_size,
        engine.opts.table_builder_options.compression_tps[0],
        engine.opts.table_builder_options.compression_lvl,
        ChecksumType::Crc32,
        None,
    );
    let mut blob_builder = BlobTableBuilder::new(blob_id, LZ4_COMPRESSION, 0, 0, 1024, None);
    let ctx = Mutex::new(EvalContext::default());
    for i in begin..end {
        let key = engine.key_builder.gen_row_inner_key(table_id, i);
        let row = engine.key_builder.gen_row_val(&ctx, i);
        let blob_ref = blob_builder
            .add_blob(key.as_ref(), version, &row, None)
            .unwrap();
        let mut val = table::Value::new_with_meta_version(0, version, 0, &[]);
        val.set_blob_ref();
        sst_builder.add(key.as_ref(), &val, Some(blob_ref)).unwrap();
    }
    let mut sst_buf = Vec::new();
    sst_builder.finish(0, &mut sst_buf).unwrap();
    let sst_data = Bytes::from(sst_buf);
    let blob_data = blob_builder.finish();
    let fs = engine.fs.clone();
    let runtime = fs.get_runtime();
    runtime
        .block_on(fs.create(sst_id, sst_data.clone(), dfs::Options::default()))
        .unwrap();
    runtime
        .block_on(fs.create(
            physical_id,
            blob_data.clone(),
            dfs::Options::default().with_type(FileType::Blob),
        ))
        .unwrap();
    let sst = SsTable::new(
        Arc::new(InMemFile::new(sst_id, sst_data)),
        BlockCache::None,
        cloud_encryption::EncryptionState::Disabled,
    )
    .unwrap();
    let blob_table = BlobTable::new(Arc::new(InMemFile::new(physical_id, blob_data))).unwrap();
    let mut tables = table::blobtable::BlobTables::from(HashMap::from([(physical_id, blob_table)]));
    if remap {
        tables.id_map.insert(blob_id, physical_id);
    }
    (sst, tables)
}

#[rstest::rstest]
#[case::identity(false)]
#[case::mapped(true)]
fn test_columnar_major_compaction_reads_blob_values(#[case] remap: bool) {
    ::test_util::init_log_for_test();
    let keyspace_id = KEYSPACE_ID;
    let table_id = 30;
    let (engine, apply_tx) = new_test_engine_opt(true, DEF_BLOCK_SIZE, "");
    let allocate_id = || engine.id_allocator.alloc_id(1).unwrap()[0];
    engine.opts.set_build_columnar(true);
    let shard_id = prepare_table_region(&engine, &apply_tx, keyspace_id, table_id);
    let shard = engine.get_shard(shard_id).unwrap();
    let schema = new_schema(table_id, false);
    let schema_file_data = build_schema_file(keyspace_id, 10, vec![schema.clone()], 0);
    let schema_file_id = allocate_id();
    let fs = engine.fs.clone();
    fs.get_runtime()
        .block_on(fs.create(
            schema_file_id,
            Bytes::from(schema_file_data.clone()),
            dfs::Options::default().with_type(FileType::Schema),
        ))
        .unwrap();
    let schema_file = SchemaFile::open(Arc::new(InMemFile::new(
        schema_file_id,
        Bytes::from(schema_file_data),
    )))
    .unwrap();

    // Install row data whose values all live in a blob table, as if an
    // earlier compaction had separated them.
    let (sst, blob_table) = new_blob_sst_table_for_columnar(&engine, table_id, 0, 500, 100, remap);
    let expected_kv_bytes = sst.kv_size;
    let mut write_cf = ShardCf::new(WRITE_CF);
    write_cf.set_level(LevelHandler::new(2, vec![sst]));
    let mut builder = ShardDataBuilder::new(shard.get_data());
    builder.set_cfs([write_cf, ShardCf::new(LOCK_CF), ShardCf::new(EXTRA_CF)]);
    builder.set_blob_tbls(blob_table);
    builder.set_schema(schema_file.get_version(), 0, Some(schema_file.clone()));
    builder.set_persisted_version(SnapVersion::new(0, 1));
    shard.set_data(builder.build());
    shard.initial_flushed.store(true, Ordering::SeqCst);

    // Adding the table to columnar converts its existing row data.
    *shard.compaction_priority.write().unwrap() = Some(CompactionPriority::ColumnarMajor {
        table_ids_to_add: vec![table_id],
        table_ids_to_clear: vec![],
        is_manual: false,
        schema_version: schema_file.get_version(),
    });
    let cs = fs
        .get_runtime()
        .block_on(engine.compact(shard.clone()))
        .unwrap()
        .unwrap();

    let columnar_creates = cs
        .get_columnar_compaction()
        .get_columnar_change()
        .get_columnar_creates();
    assert!(
        !columnar_creates.is_empty(),
        "no columnar file built from blob values: {:?}",
        cs
    );
    assert_eq!(
        cs.get_columnar_compaction().converted_kv_bytes,
        expected_kv_bytes
    );
}

#[test]
fn test_legacy_ingest_preserves_existing_blob_mapping() {
    let (engine, shard, ..) = setup_l2_gc(30, false, false);
    shard.set_active(false);
    let (existing, blobs) = new_blob_sst_table_for_columnar(&engine, 30, 0, 10, 100, true);
    let mut write_cf = ShardCf::new(WRITE_CF);
    write_cf.set_level(LevelHandler::new(3, vec![existing]));
    let mut builder = ShardDataBuilder::new(shard.get_data());
    builder.set_cfs([write_cf, ShardCf::new(LOCK_CF), ShardCf::new(EXTRA_CF)]);
    builder.set_blob_tbls(blobs);
    shard.set_data(builder.build());
    let snapshot = shard.new_snap_access().display();
    let mut meta = crate::ShardMeta::new(1, &snapshot);
    let blob = &snapshot.get_snapshot().get_blob_creates()[0];
    assert_eq!(meta.blob_id_map.len(), 1);
    let input = ingest_sst(&engine, 20..30, 110);
    let mut iter = input.new_iterator(false, false);
    let mut cs = engine
        .build_ingest_files(
            shard.id,
            shard.ver,
            &mut *iter,
            b"new-operation".to_vec(),
            meta.clone(),
        )
        .unwrap();
    cs.sequence = meta.seq + 1;
    assert!(!meta.is_duplicated_change_set(&mut cs));
    let ingest = cs.get_ingest_files();
    assert_eq!(ingest.get_table_creates().len(), 1);
    assert!(ingest.get_blob_creates().is_empty());
    assert_eq!(meta.check_overlap_for_ingest(ingest), None);

    // Older builders copied the destination blob into the Raft entry.
    let mut old = ingest.clone();
    old.mut_blob_creates().push(blob.clone());
    assert_eq!(meta.check_overlap_for_ingest(&old), None);
    old.mut_blob_creates()[0].meta_offset += 1;
    assert_eq!(
        meta.check_overlap_for_ingest(&old),
        Some((blob.id, blob.id))
    );
    old.mut_blob_creates()[0] = blob.clone();
    old.mut_blob_creates().push(blob.clone());
    assert!(meta.check_overlap_for_ingest(&old).is_some());
    let mut collision = ingest.clone();
    collision.mut_table_creates()[0].id = blob.id;
    assert!(meta.check_overlap_for_ingest(&collision).is_some());

    meta.apply_change_set(&cs);
    let restored = crate::ShardMeta::new(1, &meta.to_change_set());
    assert_eq!(restored.blob_id_map, snapshot.get_snapshot().blob_id_map);
    assert_eq!(
        restored.unconverted_ingest_files,
        [ingest.get_table_creates()[0].id]
    );
    cs.sequence += 1;
    assert!(restored.is_duplicated_change_set(&mut cs));
}

#[rstest::rstest]
#[case::mapped(true)]
#[case::missing(false)]
fn test_ingest_runner_converts_remapped_blob_values(#[case] with_blob: bool) {
    let (engine, shard, schema, _) = setup_l2_gc(30, false, false);
    let (sst, blobs) = new_blob_sst_table_for_columnar(&engine, 30, 0, 50, 100, true);
    let mut levels = ColumnarLevels::new();
    levels.unconverted_ingest_files.push(sst.id());
    let mut write_cf = ShardCf::new(WRITE_CF);
    write_cf.set_level(LevelHandler::new(2, vec![sst]));
    let mut builder = ShardDataBuilder::new(shard.get_data());
    builder.set_cfs([write_cf, ShardCf::new(LOCK_CF), ShardCf::new(EXTRA_CF)]);
    if with_blob {
        builder.set_blob_tbls(blobs);
    } else {
        shard.set_active(false);
    }
    builder.set_columnar_levels(levels);
    shard.set_data(builder.build());
    if !with_blob {
        let mut reader = shard
            .new_snap_access()
            .new_columnar_mvcc_reader_without_pack_clean_read(30, &schema.columns, None, 150, None)
            .unwrap()
            .unwrap();
        let mut block = Block::new(&schema);
        let err = block_on(async {
            reader.set_int_handle_range(0, Some(10)).await?;
            reader.read_block(&mut block, 10).await
        })
        .unwrap_err();
        assert!(err.to_string().contains("blob table not found"));
        return;
    }
    let check = |snap: SnapAccess| {
        let block = read_ingest_rows(&snap, &schema, 150, None);
        assert_eq!(block.length(), 50);
        for i in 0..50 {
            assert_eq!(
                block.columns[0].get_not_null_value(i).get_i64_le(),
                i as i64
            );
        }
    };
    check(shard.new_snap_access());
    shard.refresh_states();
    engine.trigger_compact(shard.id_ver());
    assert!(try_wait(
        || !shard.get_data().has_pending_columnar_inputs(),
        COLUMNAR_COMPACTION_WAIT_TIME
    ));
    assert!(!shard.get_data().col_levels.levels[0].files.is_empty());
    check(shard.new_snap_access());
}

#[test]
fn test_columnar_not_nullable_to_nullable() {
    ::test_util::init_log_for_test();
    let keyspace_id = 1;
    let table_id = 30;
    let table_id2 = 31;

    let (engine, apply_tx) = new_test_engine_opt(true, DEF_BLOCK_SIZE, "");
    let allocate_id = || engine.id_allocator.alloc_id(1).unwrap()[0];
    let shard_id = prepare_table_region(&engine, &apply_tx, keyspace_id, table_id);
    let shard = engine.get_shard(shard_id).unwrap();
    let schema = new_schema_with_nullable(table_id, true, false);
    let schemas = vec![schema.clone()];
    let schema_version = 10;
    let schema_file_data = build_schema_file(keyspace_id, schema_version, schemas, 0);
    let fs = engine.fs.clone();
    let schema_raw_file = Arc::new(InMemFile::new(allocate_id(), Bytes::from(schema_file_data)));
    fs.get_runtime()
        .block_on(
            fs.create(
                schema_raw_file.id(),
                schema_raw_file
                    .read(0, schema_raw_file.size() as usize)
                    .unwrap(),
                dfs::Options::default().with_type(FileType::Schema),
            ),
        )
        .unwrap();
    let schema_file = SchemaFile::open(schema_raw_file).unwrap();
    let opts = dfs::Options::default().with_type(FileType::Columnar);
    let (l0_tbl_0, _) = build_table(allocate_id(), &schema, 0, 600, 300);
    let (l0_tbl_1, _) = build_table(allocate_id(), &schema, 300, 900, 400);
    for file in [&l0_tbl_0, &l0_tbl_1] {
        info!("build file_id: {}, file size: {}", file.id(), file.size());
        fs.get_runtime()
            .block_on(fs.create(file.id(), file.read(0, file.size() as usize).unwrap(), opts))
            .unwrap()
    }
    let columnar_meta_cache = ColumnarMetaCache::default();
    let mut col_levels = ColumnarLevels::new();
    col_levels.add_file(
        0,
        ColumnarFile::open(l0_tbl_0, None, columnar_meta_cache.clone()).unwrap(),
    );
    col_levels.add_file(
        0,
        ColumnarFile::open(l0_tbl_1, None, columnar_meta_cache.clone()).unwrap(),
    );

    let mut builder = ShardDataBuilder::new(shard.get_data());
    builder.set_schema(schema_file.get_version(), 0, Some(schema_file));
    builder.set_columnar_levels(col_levels);
    builder.set_columnar_table_ids(vec![table_id, table_id2]);
    shard.set_data(builder.build());
    shard.initial_flushed.store(true, Ordering::SeqCst);
    let id_ver = shard.id_ver();
    *shard.compaction_priority.write().unwrap() =
        Some(CompactionPriority::ColumnarL0 { score: 2.0 });
    engine.trigger_compact(id_ver);
    info!("trigger columnar l0 compaction {}", shard.tag());
    let ok = try_wait(
        || {
            info!(
                "wait columnar l0 compaction {} l0 files: {}, l1 files: {}",
                shard.tag(),
                shard.get_data().col_levels.levels[0].files.len(),
                shard.get_data().col_levels.levels[1].files.len()
            );
            shard.get_data().col_levels.levels[0].files.is_empty()
        },
        COLUMNAR_COMPACTION_WAIT_TIME,
    );
    assert!(ok, "columnar l0 compaction failed");
    let snap = shard.new_snap_access();
    // Read with schema with nullable columns.
    let new_schema = new_schema_with_nullable(table_id, true, true);
    let mut mvcc_reader = snap
        .new_columnar_mvcc_reader_without_pack_clean_read(
            table_id,
            &new_schema.columns,
            None,
            500,
            None,
        )
        .unwrap()
        .unwrap();
    block_on(mvcc_reader.set_handle_range(&i_to_common_handle(0), &i_to_common_handle(2100)))
        .unwrap();
    let mut block = Block::new(&schema);
    block_on(mvcc_reader.read_block(&mut block, usize::MAX)).unwrap();
}

#[test]
fn test_store_usage_stats_excludes_columnar_from_row_size() {
    ::test_util::init_log_for_test();
    let keyspace_id = 1;
    let table_id = 40;
    let (engine, apply_tx) = new_test_engine_opt(true, DEF_BLOCK_SIZE, "");
    let allocate_id = || engine.id_allocator.alloc_id(1).unwrap()[0];
    let shard_id = prepare_table_region(&engine, &apply_tx, keyspace_id, table_id);
    let shard = engine.get_shard(shard_id).unwrap();

    let schema = new_schema(table_id, true);
    let opts = dfs::Options::default().with_type(FileType::Columnar);
    let (col_file, _) = build_table(allocate_id(), &schema, 0, 100, 50);
    let columnar_size = col_file.size();
    engine
        .fs
        .get_runtime()
        .block_on(engine.fs.create(
            col_file.id(),
            col_file.read(0, col_file.size() as usize).unwrap(),
            opts,
        ))
        .unwrap();

    let before = engine.collect_store_usage_stats();
    let mut col_levels = ColumnarLevels::new();
    col_levels.add_file(
        0,
        ColumnarFile::open(col_file, None, ColumnarMetaCache::default()).unwrap(),
    );
    let mut builder = ShardDataBuilder::new(shard.get_data());
    builder.set_columnar_levels(col_levels);
    builder.set_columnar_table_ids(vec![table_id]);
    shard.set_data(builder.build());
    shard.set_active(true);
    shard.refresh_estimated_size_and_entries();

    let after = engine.collect_store_usage_stats();
    assert_eq!(
        after.row_size, before.row_size,
        "row_size must stay row-only when columnar files are added"
    );
    assert_eq!(
        after.leader_columnar_size,
        before.leader_columnar_size + columnar_size
    );
    assert_eq!(after.leader_fts_size, before.leader_fts_size);
    assert_eq!(after.leader_vector_size, before.leader_vector_size);
    assert_eq!(after.leader_row_size, after.row_size);

    let engine_stats = engine.get_engine_stats(engine.get_all_shard_stats());
    assert_eq!(
        after.row_size
            + engine_stats
                .columnar_levels
                .iter()
                .map(|l| l.data_size)
                .sum::<u64>()
            + engine_stats
                .fts_levels
                .iter()
                .map(|l| l.data_size)
                .sum::<u64>()
            + engine_stats.vector_indexes.data_size,
        engine_stats.total_data_size
    );
    assert_eq!(
        after.leader_columnar_size,
        engine_stats
            .columnar_levels
            .iter()
            .map(|l| l.data_size)
            .sum::<u64>()
    );

    shard.set_active(false);
    let inactive = engine.collect_store_usage_stats();
    assert_eq!(inactive.row_size, after.row_size);
    assert_eq!(inactive.leader_row_size, 0);
    assert_eq!(inactive.leader_columnar_size, 0);
    assert_eq!(inactive.leader_fts_size, 0);
    assert_eq!(inactive.leader_vector_size, 0);
    // total_data_size still includes inactive-shard format sizes; do not sum
    // leader_*.
    assert_eq!(
        inactive.row_size
            + engine_stats
                .columnar_levels
                .iter()
                .map(|l| l.data_size)
                .sum::<u64>()
            + engine_stats
                .fts_levels
                .iter()
                .map(|l| l.data_size)
                .sum::<u64>()
            + engine_stats.vector_indexes.data_size,
        engine_stats.total_data_size
    );
}

fn build_test_vector_index_file(file_id: u64, table_id: i64) -> (VectorIndexFile, Bytes) {
    const DIMENSION: usize = 3;
    let snap_version = SnapVersion::from(1);
    let mut builder =
        VectorIndexBuilder::new(DIMENSION, "cosine", snap_version, table_id, 1, 1, false).unwrap();
    let mut vec_col_info = tipb::ColumnInfo::new();
    vec_col_info.set_column_id(1);
    vec_col_info.set_tp(FieldTypeTp::TiDbVectorFloat32 as i32);
    vec_col_info.set_flen(DIMENSION as isize);
    let schema = Schema::new(SchemaBuf::new(
        table_id,
        new_int_handle_column_info(),
        new_version_column_info(),
        vec![vec_col_info],
        vec![],
        0,
        vec![],
        vec![],
        StorageClassSpec::default(),
        None,
    ));
    let mut block = Block::new(&schema);
    for i in 0i64..4 {
        block.handles.push_value(&i.to_le_bytes());
        block
            .versions
            .push_version(snap_version.into_inner(), false);
        let vec_f32 = VectorFloat32::copy_from_f32(&[i as f32, (i + 1) as f32, (i + 2) as f32]);
        let mut buf = vec![];
        buf.write_vector_float32(vec_f32.as_ref()).unwrap();
        block.columns[0].push_value(&buf);
    }
    builder.add_block(&block, 0).unwrap();
    let data = Bytes::from(builder.build().unwrap());
    let vec_file =
        VectorIndexFile::new(Arc::new(InMemFile::new(file_id, data.clone())), 0, None).unwrap();
    (vec_file, data)
}

#[test]
fn test_split_shared_vector_index_filters_hits_before_projection_lookup() {
    use crate::table::columnar::{
        ColumnarFileBuilder, ColumnarTableBuildOptions, ColumnarTableBuilder,
    };

    ::test_util::init_log_for_test();
    let (engine, apply_tx) = new_test_engine_opt(true, DEF_BLOCK_SIZE, "");
    let table_id = 42;
    let shard_id = prepare_table_region(&engine, &apply_tx, KEYSPACE_ID, table_id);
    let shard = engine.get_shard(shard_id).unwrap();
    let allocate_id = || engine.id_allocator.alloc_id(1).unwrap()[0];
    let vector_id = allocate_id();
    let (index, index_data) = build_test_vector_index_file(vector_id, table_id);
    let stored_schema = Schema::new(
        new_schema(table_id, false)
            .to_schema_buf()
            .retain_columns(|column| column.get_column_id() == 2),
    );

    // Install two disjoint columnar files and an index spanning both.
    let mut levels = ColumnarLevels::new();
    for start in [0_i64, 2] {
        let file_id = allocate_id();
        let mut block = Block::new(&stored_schema);
        for handle in start..start + 2 {
            block.handles.push_value(&handle.to_le_bytes());
            block.versions.push_version(1, false);
            block.columns[0].push_value(handle.to_string().as_bytes());
        }
        let mut table = ColumnarTableBuilder::new(
            stored_schema.clone(),
            ColumnarTableBuildOptions::default(),
            None,
            file_id,
            2,
        );
        assert_eq!(table.append_block(&block, 0), 2);
        let mut builder = ColumnarFileBuilder::new(file_id, Some(1.into()), None);
        builder.add_table(table);
        let data = Bytes::from(builder.build().0);
        let opts = dfs::Options::default().with_type(FileType::Columnar);
        block_on(engine.fs.create(file_id, data.clone(), opts)).unwrap();
        let file = Arc::new(InMemFile::new(file_id, data));
        levels.add_file(
            2,
            ColumnarFile::open(file, None, ColumnarMetaCache::default()).unwrap(),
        );
    }
    let opts = dfs::Options::default().with_type(FileType::VectorIndex);
    block_on(engine.fs.create(vector_id, index_data, opts)).unwrap();
    levels.l2_snap_version = 1.into();
    let mut indexes = VectorIndexes::default();
    indexes.add_index_file(index);
    let mut builder = ShardDataBuilder::new(shard.get_data());
    builder.set_columnar_levels(levels);
    builder.set_vector_indexes(indexes);
    builder.set_columnar_table_ids(vec![table_id]);
    shard.set_data(builder.build());

    // Split between the base files and read both children without an MVCC range
    // bound.
    let split_key = [keyspace_prefix(KEYSPACE_ID), encode_row_key(table_id, 2)].concat();
    let left_id = 20;
    Splitter::new(vec![], shard.id_ver(), left_id, apply_tx)
        .split(split_key, vec![left_id, shard_id]);
    let mut vector = tipb::ColumnInfo::new();
    vector.set_column_id(1);
    vector.set_tp(FieldTypeTp::TiDbVectorFloat32 as i32);
    let mut ann = tipb::AnnQueryInfo::new();
    ann.set_distance_metric(tipb::VectorDistanceMetric::Cosine);
    ann.set_column(vector.clone());
    let ann = Arc::new(ann);
    for (child_id, start) in [(left_id, 0_i64), (shard_id, 2)] {
        let child = engine.get_shard(child_id).unwrap();
        let data = child.get_data();
        assert_eq!(data.col_levels.levels[2].files.len(), 1);
        assert_eq!(
            data.vector_indexes.get(table_id, 1, 1).unwrap().files[0].file_id(),
            vector_id
        );
        let snap = child.new_snap_access();
        for with_payload in [false, true] {
            let mut schema = stored_schema
                .to_schema_buf()
                .retain_columns(|_| with_payload);
            Arc::make_mut(&mut schema.inner)
                .columns
                .insert(0, vector.clone());
            let schema = Schema::new(schema);
            let mut reader = snap
                .new_vector_index_reader(
                    table_id,
                    1,
                    1,
                    &[0.0, 1.0, 2.0],
                    4,
                    schema,
                    u64::MAX,
                    None,
                    None,
                    ann.clone(),
                )
                .unwrap()
                .unwrap();
            block_on(reader.set_unbounded_handle_range()).unwrap();
            let output = block_on(reader.read_all());
            assert_eq!(output.length(), 2);
            for row in 0..2 {
                let handle = start + row as i64;
                assert_eq!(output.handles.get_int_handle_value(row), handle);
                if with_payload {
                    assert_eq!(
                        output.get_column(2).get_not_null_value(row),
                        handle.to_string().as_bytes()
                    );
                }
            }
        }
    }
}

#[test]
fn test_store_usage_stats_excludes_vector_from_row_size() {
    ::test_util::init_log_for_test();
    let keyspace_id = 1;
    let table_id = 42;
    let (engine, apply_tx) = new_test_engine_opt(true, DEF_BLOCK_SIZE, "");
    let allocate_id = || engine.id_allocator.alloc_id(1).unwrap()[0];
    let shard_id = prepare_table_region(&engine, &apply_tx, keyspace_id, table_id);
    let shard = engine.get_shard(shard_id).unwrap();

    let file_id = allocate_id();
    let (vec_file, data) = build_test_vector_index_file(file_id, table_id);
    let vector_size = data.len() as u64;
    engine
        .fs
        .get_runtime()
        .block_on(engine.fs.create(
            file_id,
            data,
            dfs::Options::default().with_type(FileType::VectorIndex),
        ))
        .unwrap();

    let before = engine.collect_store_usage_stats();
    let mut vector_indexes = VectorIndexes::default();
    vector_indexes.add_index_file(vec_file);
    let mut builder = ShardDataBuilder::new(shard.get_data());
    builder.set_vector_indexes(vector_indexes);
    shard.set_data(builder.build());
    shard.set_active(true);
    shard.refresh_estimated_size_and_entries();

    let after = engine.collect_store_usage_stats();
    assert_eq!(
        after.row_size, before.row_size,
        "row_size must stay row-only when vector index files are added"
    );
    assert_eq!(
        after.leader_vector_size,
        before.leader_vector_size + vector_size
    );
    assert_eq!(after.leader_columnar_size, before.leader_columnar_size);
    assert_eq!(after.leader_fts_size, before.leader_fts_size);
    assert_eq!(after.leader_row_size, after.row_size);

    let engine_stats = engine.get_engine_stats(engine.get_all_shard_stats());
    assert_eq!(
        after.row_size
            + engine_stats
                .columnar_levels
                .iter()
                .map(|l| l.data_size)
                .sum::<u64>()
            + engine_stats
                .fts_levels
                .iter()
                .map(|l| l.data_size)
                .sum::<u64>()
            + engine_stats.vector_indexes.data_size,
        engine_stats.total_data_size
    );
    assert_eq!(
        after.leader_vector_size,
        engine_stats.vector_indexes.data_size
    );

    shard.set_active(false);
    let inactive = engine.collect_store_usage_stats();
    assert_eq!(inactive.row_size, after.row_size);
    assert_eq!(inactive.leader_row_size, 0);
    assert_eq!(inactive.leader_vector_size, 0);
    assert_eq!(
        inactive.row_size
            + engine_stats
                .columnar_levels
                .iter()
                .map(|l| l.data_size)
                .sum::<u64>()
            + engine_stats
                .fts_levels
                .iter()
                .map(|l| l.data_size)
                .sum::<u64>()
            + engine_stats.vector_indexes.data_size,
        engine_stats.total_data_size
    );
}

#[test]
fn test_lm_is_supported_does_not_advance_hybrid_cursor() {
    ::test_util::init_log_for_test();
    let keyspace_id = 1;
    let table_id = 42;
    let (engine, apply_tx) = new_test_engine_opt(true, DEF_BLOCK_SIZE, "");
    let allocate_id = || engine.id_allocator.alloc_id(1).unwrap()[0];
    let shard_id = prepare_table_region(&engine, &apply_tx, keyspace_id, table_id);
    let shard = engine.get_shard(shard_id).unwrap();
    let schema = new_schema(table_id, false);
    let schema_version = 10;
    let schema_file_data = build_schema_file(keyspace_id, schema_version, vec![schema.clone()], 0);
    let fs = engine.fs.clone();
    let schema_raw_file = Arc::new(InMemFile::new(allocate_id(), Bytes::from(schema_file_data)));
    fs.get_runtime()
        .block_on(
            fs.create(
                schema_raw_file.id(),
                schema_raw_file
                    .read(0, schema_raw_file.size() as usize)
                    .unwrap(),
                dfs::Options::default().with_type(FileType::Schema),
            ),
        )
        .unwrap();
    let schema_file = SchemaFile::open(schema_raw_file).unwrap();

    let (l2_file, _) = build_table(allocate_id(), &schema, 0, 32, 100);
    fs.get_runtime()
        .block_on(fs.create(
            l2_file.id(),
            l2_file.read(0, l2_file.size() as usize).unwrap(),
            dfs::Options::default().with_type(FileType::Columnar),
        ))
        .unwrap();

    let mut col_levels = ColumnarLevels::new();
    col_levels.add_file(
        2,
        ColumnarFile::open(l2_file, None, ColumnarMetaCache::default()).unwrap(),
    );
    let mut builder = ShardDataBuilder::new(shard.get_data());
    builder.set_schema(schema_file.get_version(), 0, Some(schema_file));
    builder.set_columnar_levels(col_levels);
    builder.set_columnar_table_ids(vec![table_id]);
    shard.set_data(builder.build());

    let mut range_a = tipb::KeyRange::default();
    let mut low_a = keyspace_prefix(keyspace_id);
    low_a.extend_from_slice(&encode_row_key(table_id, i64::MIN));
    let mut high_a = keyspace_prefix(keyspace_id);
    high_a.extend_from_slice(&encode_row_key(table_id, 16));
    range_a.set_low(low_a);
    range_a.set_high(high_a);

    let mut range_b = tipb::KeyRange::default();
    let mut low_b = keyspace_prefix(keyspace_id);
    low_b.extend_from_slice(&encode_row_key(table_id, 16));
    let mut high_b = keyspace_prefix(keyspace_id);
    high_b.extend_from_slice(&encode_row_key(table_id, i64::MAX));
    range_b.set_low(low_b);
    range_b.set_high(high_b);
    let ranges = vec![range_a, range_b];

    let mut tbl_scan = tipb::TableScan::default();
    tbl_scan.set_table_id(table_id);
    let mut executor = tipb::Executor::default();
    executor.set_tbl_scan(tbl_scan);
    let scan_ctx = TableScanCtx::new(executor, vec![]);

    let runtime = tokio::runtime::Builder::new_multi_thread()
        .thread_name("test-lm-is-supported")
        .enable_all()
        .worker_threads(2)
        .build()
        .unwrap();
    let mut reader = CloudColumnarReader::new(
        runtime.handle().clone(),
        shard.new_snap_access(),
        IaCtx::disabled(&crate::ia::util::IaConfig::default()),
        table_id,
        ranges,
        &schema.columns,
        &scan_ctx,
        None,
        None,
        200,
    )
    .unwrap();

    // handle + version + one filter column; column 2 remains late.
    let early_column_ids = [HANDLE_COL_ID as i64, VERSION_COL_ID as i64, 1i64];
    assert!(
        reader
            .ffi_is_late_materialization_supported(&early_column_ids)
            .unwrap()
    );
    assert!(
        !reader.hybrid_reader_is_some_for_test(),
        "is_supported must not construct a hybrid reader"
    );
    assert!(
        !reader.hybrid_early_column_ids_is_some_for_test(),
        "is_supported must not pin the early projection"
    );
    assert!(
        !reader.hybrid_inited_for_test(),
        "is_supported must not seek the hybrid cursor"
    );
    assert_eq!(
        reader.hybrid_ranges_len_for_test(),
        0,
        "is_supported must not clone/consume hybrid ranges"
    );
    assert_eq!(reader.ranges_len_for_test(), 2);
    assert_eq!(
        reader.runtime_stats().remote_segments,
        0,
        "is_supported must not record segment stats"
    );
    assert_eq!(reader.runtime_stats().total_segments, 0);

    let early = reader
        .ffi_read_early_block(64, &early_column_ids)
        .unwrap()
        .expect("expected a non-empty early batch");
    assert!(early.1 > 0);
    assert!(
        reader.hybrid_inited_for_test(),
        "first early read should initialize the hybrid cursor"
    );
    assert_eq!(
        reader.hybrid_ranges_len_for_test(),
        1,
        "first early read should consume exactly one hybrid range"
    );
}

#[test]
fn test_lm_is_supported_does_not_pin_early_projection() {
    ::test_util::init_log_for_test();
    let keyspace_id = 1;
    let table_id = 42;
    let (engine, apply_tx) = new_test_engine_opt(true, DEF_BLOCK_SIZE, "");
    let allocate_id = || engine.id_allocator.alloc_id(1).unwrap()[0];
    let shard_id = prepare_table_region(&engine, &apply_tx, keyspace_id, table_id);
    let shard = engine.get_shard(shard_id).unwrap();
    let schema = new_schema(table_id, false);
    let schema_version = 10;
    let schema_file_data = build_schema_file(keyspace_id, schema_version, vec![schema.clone()], 0);
    let fs = engine.fs.clone();
    let schema_raw_file = Arc::new(InMemFile::new(allocate_id(), Bytes::from(schema_file_data)));
    fs.get_runtime()
        .block_on(
            fs.create(
                schema_raw_file.id(),
                schema_raw_file
                    .read(0, schema_raw_file.size() as usize)
                    .unwrap(),
                dfs::Options::default().with_type(FileType::Schema),
            ),
        )
        .unwrap();
    let schema_file = SchemaFile::open(schema_raw_file).unwrap();

    let (l2_file, _) = build_table(allocate_id(), &schema, 0, 32, 100);
    fs.get_runtime()
        .block_on(fs.create(
            l2_file.id(),
            l2_file.read(0, l2_file.size() as usize).unwrap(),
            dfs::Options::default().with_type(FileType::Columnar),
        ))
        .unwrap();

    let mut col_levels = ColumnarLevels::new();
    col_levels.add_file(
        2,
        ColumnarFile::open(l2_file, None, ColumnarMetaCache::default()).unwrap(),
    );
    let mut builder = ShardDataBuilder::new(shard.get_data());
    builder.set_schema(schema_file.get_version(), 0, Some(schema_file));
    builder.set_columnar_levels(col_levels);
    builder.set_columnar_table_ids(vec![table_id]);
    shard.set_data(builder.build());

    let mut range = tipb::KeyRange::default();
    let mut low = keyspace_prefix(keyspace_id);
    low.extend_from_slice(&encode_row_key(table_id, i64::MIN));
    let mut high = keyspace_prefix(keyspace_id);
    high.extend_from_slice(&encode_row_key(table_id, i64::MAX));
    range.set_low(low);
    range.set_high(high);

    let mut tbl_scan = tipb::TableScan::default();
    tbl_scan.set_table_id(table_id);
    let mut executor = tipb::Executor::default();
    executor.set_tbl_scan(tbl_scan);
    let scan_ctx = TableScanCtx::new(executor, vec![]);

    let runtime = tokio::runtime::Builder::new_multi_thread()
        .thread_name("test-lm-probe-projection")
        .enable_all()
        .worker_threads(2)
        .build()
        .unwrap();
    let mut reader = CloudColumnarReader::new(
        runtime.handle().clone(),
        shard.new_snap_access(),
        IaCtx::disabled(&crate::ia::util::IaConfig::default()),
        table_id,
        vec![range],
        &schema.columns,
        &scan_ctx,
        None,
        None,
        200,
    )
    .unwrap();

    let probe_early = [HANDLE_COL_ID as i64, VERSION_COL_ID as i64, 1i64];
    let read_early = [HANDLE_COL_ID as i64, VERSION_COL_ID as i64, 2i64];
    assert!(
        reader
            .ffi_is_late_materialization_supported(&probe_early)
            .unwrap()
    );
    assert!(!reader.hybrid_reader_is_some_for_test());

    let early = reader
        .ffi_read_early_block(64, &read_early)
        .unwrap()
        .expect("read with a different early projection should succeed");
    assert!(early.1 > 0);
    assert!(reader.hybrid_reader_is_some_for_test());
}

#[test]
fn test_lm_read_early_hard_rejects_sequential_multi_table() {
    ::test_util::init_log_for_test();
    let keyspace_id = 1;
    let table_id_a = 42;
    let table_id_b = 43;
    let (engine, apply_tx) = new_test_engine_opt(true, DEF_BLOCK_SIZE, "");
    let allocate_id = || engine.id_allocator.alloc_id(1).unwrap()[0];
    // prepare_table_region returns a shard covering table_id_a; add schema/files
    // for both tables.
    let shard_id = prepare_table_region(&engine, &apply_tx, keyspace_id, table_id_a);
    let shard = engine.get_shard(shard_id).unwrap();
    let schema_a = new_schema(table_id_a, false);
    let schema_b = new_schema(table_id_b, false);
    let schema_version = 10;
    let schema_file_data = build_schema_file(
        keyspace_id,
        schema_version,
        vec![schema_a.clone(), schema_b.clone()],
        0,
    );
    let fs = engine.fs.clone();
    let schema_raw_file = Arc::new(InMemFile::new(allocate_id(), Bytes::from(schema_file_data)));
    fs.get_runtime()
        .block_on(
            fs.create(
                schema_raw_file.id(),
                schema_raw_file
                    .read(0, schema_raw_file.size() as usize)
                    .unwrap(),
                dfs::Options::default().with_type(FileType::Schema),
            ),
        )
        .unwrap();
    let schema_file = SchemaFile::open(schema_raw_file).unwrap();

    let (l2_a, _) = build_table(allocate_id(), &schema_a, 0, 16, 100);
    let (l2_b, _) = build_table(allocate_id(), &schema_b, 0, 16, 100);
    for file in [&l2_a, &l2_b] {
        fs.get_runtime()
            .block_on(fs.create(
                file.id(),
                file.read(0, file.size() as usize).unwrap(),
                dfs::Options::default().with_type(FileType::Columnar),
            ))
            .unwrap();
    }

    let mut col_levels = ColumnarLevels::new();
    col_levels.add_file(
        2,
        ColumnarFile::open(l2_a, None, ColumnarMetaCache::default()).unwrap(),
    );
    col_levels.add_file(
        2,
        ColumnarFile::open(l2_b, None, ColumnarMetaCache::default()).unwrap(),
    );
    let mut builder = ShardDataBuilder::new(shard.get_data());
    builder.set_schema(schema_file.get_version(), 0, Some(schema_file));
    builder.set_columnar_levels(col_levels);
    builder.set_columnar_table_ids(vec![table_id_a, table_id_b]);
    shard.set_data(builder.build());

    let make_range = |table_id: i64| {
        let mut range = tipb::KeyRange::default();
        let mut low = keyspace_prefix(keyspace_id);
        low.extend_from_slice(&encode_row_key(table_id, i64::MIN));
        let mut high = keyspace_prefix(keyspace_id);
        high.extend_from_slice(&encode_row_key(table_id, i64::MAX));
        range.set_low(low);
        range.set_high(high);
        range
    };

    let mut tbl_scan = tipb::TableScan::default();
    tbl_scan.set_table_id(table_id_a);
    let mut executor = tipb::Executor::default();
    executor.set_tbl_scan(tbl_scan);
    let scan_ctx = TableScanCtx::new(executor, vec![]);

    let mut readers = CloudColumnarReaders::new(
        engine.fs.get_runtime().handle().clone(),
        shard.new_snap_access(),
        vec![
            TableCtx {
                table_id: table_id_a,
                ranges: vec![make_range(table_id_a)],
            },
            TableCtx {
                table_id: table_id_b,
                ranges: vec![make_range(table_id_b)],
            },
        ],
        schema_a.columns.clone(),
        scan_ctx,
        None,
        None,
        IaCtx::disabled(&crate::ia::util::IaConfig::default()),
        200,
        0, // sequential multi-table (no worker aggregation)
    )
    .unwrap();

    let early_column_ids = [HANDLE_COL_ID as i64, VERSION_COL_ID as i64, 1i64];
    assert!(
        !readers
            .ffi_is_late_materialization_supported(&early_column_ids)
            .unwrap(),
        "capability probe should soft-reject sequential multi-table"
    );

    let err = readers
        .ffi_read_early_block(64, &early_column_ids)
        .expect_err("early read must hard-reject sequential multi-table");
    assert!(
        err.to_string().contains("sequential multi-table readers"),
        "unexpected error: {}",
        err
    );
}
