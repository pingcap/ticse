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
    context::IaCtx,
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

#[rstest::rstest]
#[case(false, 8, false)] // 3/11, even though one file is entirely deleted.
#[case(false, 7, true)] // Exactly 30%.
#[case(true, 0, true)] // Empty output.
fn test_columnar_l2_tombstone_gc(
    #[case] common_handle: bool,
    #[case] live: i32,
    #[case] eligible: bool,
) {
    use crate::table::columnar::{ColumnarFileBuilder, ColumnarTableBuilder};

    let (engine, apply_tx) =
        new_test_engine_opt_with_custom_options(true, DEF_BLOCK_SIZE, "", |opts| {
            opts.set_build_columnar(true);
            opts.enable_columnar_gc = true;
            opts.enable_watch_gc_states = true;
        });
    let table_id = 30;
    let shard_id = prepare_table_region(&engine, &apply_tx, KEYSPACE_ID, table_id);
    let shard = engine.get_shard(shard_id).unwrap();
    let schema = new_schema(table_id, common_handle);
    let allocate_id = || engine.id_allocator.alloc_id(1).unwrap()[0];
    let persist = |id, bytes: Bytes, kind| {
        let opts = dfs::Options::default().with_type(kind);
        engine
            .fs
            .get_runtime()
            .block_on(engine.fs.create(id, bytes.clone(), opts))
            .unwrap();
        Arc::new(InMemFile::new(id, bytes))
    };
    let schema_bytes = build_schema_file(KEYSPACE_ID, 10, vec![schema.clone()], 0);
    let schema_file = SchemaFile::open(persist(
        allocate_id(),
        schema_bytes.into(),
        FileType::Schema,
    ))
    .unwrap();
    let mut levels = ColumnarLevels::new();
    levels.l2_snap_version = 20.into();
    let mut add_file = |level, start, end, delete| {
        let id = allocate_id();
        let mut block = Block::new(&schema);
        for i in start..end {
            if common_handle {
                block.handles.push_value(&i_to_common_handle(i));
            } else {
                block.handles.push_value(&i64::from(i).to_le_bytes());
            }
            block
                .versions
                .push_version(if delete { 100 } else { 200 }, delete);
            block.columns[0].push_value(&i64::from(i).to_le_bytes());
            block.columns[1].push_value(b"value");
        }
        let mut table =
            ColumnarTableBuilder::new(schema.clone(), Default::default(), None, id, level);
        assert_eq!(table.append_block(&block, 0), block.length());
        let mut builder = ColumnarFileBuilder::new(id, Some(30.into()), None);
        builder.add_table(table);
        let file = persist(id, builder.build().0.into(), FileType::Columnar);
        levels.add_file(
            level as usize,
            ColumnarFile::open(file, None, Default::default()).unwrap(),
        );
    };
    add_file(2, 0, 3, true);
    if live > 0 {
        add_file(2, 3, 3 + live, false);
        add_file(1, 20, 21, false);
    }
    let mut data = ShardDataBuilder::new(shard.get_data());
    data.set_schema(10, 0, Some(schema_file));
    data.set_columnar_table_ids(vec![table_id]);
    data.set_columnar_levels(levels);
    shard.set_data(data.build());
    shard.initial_flushed.store(true, Ordering::SeqCst);
    let safe_point = if live == 0 { 100 } else { 200 };
    assert!(!shard.check_need_columnar_gc(safe_point - 1));
    engine.apply_gc_states_changes(vec![txn_types::GcStateChange::Upsert(super::gc_state(
        KEYSPACE_ID,
        true,
        safe_point,
    ))]);
    assert_eq!(shard.check_need_columnar_gc(safe_point), eligible);
    if !eligible {
        return;
    }
    let mut cs = block_on(engine.compact(shard.clone())).unwrap().unwrap();
    let comp = cs.get_columnar_compaction();
    assert!(!comp.is_manual_major_compaction);
    assert!(shard.matches_columnar_gc(comp, safe_point));
    assert!(!shard.matches_columnar_gc(comp, safe_point - 1));
    cs.sequence = shard.get_meta_sequence() + 1;
    let prepared = engine.prepare_change_set(cs, Default::default()).unwrap();
    engine.apply_change_set(&prepared).unwrap();
    engine.apply_change_set(&prepared).unwrap();
    assert!(!shard.matches_columnar_gc(prepared.get_columnar_compaction(), safe_point));
    let data = shard.get_data();
    assert_eq!(data.col_levels.l2_snap_version.into_inner(), 20);
    assert_eq!(data.columnar_table_ids.as_slice(), &[table_id]);
    assert!(!shard.check_need_columnar_gc(safe_point));
    if live > 0 {
        assert_eq!(data.get_col_table_counts(1), 1);
        assert_eq!(data.get_col_table_counts(2), 1);
        assert_eq!(
            data.col_levels.levels[2].files[0].row_counts(),
            Some((live as u64, 0))
        );
    } else {
        assert_eq!(data.get_col_table_counts(2), 0);
        shard.set_property(
            crate::MANUAL_MAJOR_COMPACTION,
            crate::MANUAL_MAJOR_COMPACTION_ENABLE_COLUMNAR,
        );
        engine.refresh_shard_states(&shard);
        assert!(try_wait(
            || !shard.has_pending_manual_major_compaction(),
            COLUMNAR_COMPACTION_WAIT_TIME
        ));
    }
}

#[rstest::rstest]
#[case::vector_protected_l0(true, false)]
#[case::fts_protected_l0(false, false)]
#[case::build_columnar_disabled(false, true)]
fn test_columnar_l2_gc_manual_defers_when_blocked_and_resumes(
    #[case] use_vector_index: bool,
    #[case] disable_build_columnar: bool,
) {
    use crate::table::{
        columnar::{ColumnarFileBuilder, ColumnarTableBuilder},
        fts::FtsLevels,
    };

    let (engine, apply_tx) =
        new_test_engine_opt_with_custom_options(true, DEF_BLOCK_SIZE, "", |opts| {
            opts.set_build_columnar(true);
            opts.enable_columnar_gc = true;
            opts.enable_watch_gc_states = true;
            opts.set_build_fts_index(false);
        });
    let table_id = 31;
    let shard_id = prepare_table_region(&engine, &apply_tx, KEYSPACE_ID, table_id);
    let shard = engine.get_shard(shard_id).unwrap();
    let mut schema = new_schema(table_id, false);
    if use_vector_index {
        let vec_idx = crate::table::columnar::VectorIndexDef {
            index_id: 1,
            col_id: 1,
            dimension: 3,
            index_kind: "HNSW".to_string(),
            specs: Default::default(),
        };
        schema = Schema::new(SchemaBuf::new(
            table_id,
            schema.handle_column.clone(),
            schema.version_column.clone(),
            schema.columns.clone(),
            vec![],
            0,
            vec![vec_idx],
            vec![],
            StorageClassSpec::default(),
            None,
        ));
    }
    let allocate_id = || engine.id_allocator.alloc_id(1).unwrap()[0];
    let persist = |id, bytes: Bytes, kind| {
        let opts = dfs::Options::default().with_type(kind);
        block_on(engine.fs.create(id, bytes.clone(), opts)).unwrap();
        Arc::new(InMemFile::new(id, bytes))
    };
    let schema_file = SchemaFile::open(persist(
        allocate_id(),
        build_schema_file(KEYSPACE_ID, 10, vec![schema.clone()], 0).into(),
        FileType::Schema,
    ))
    .unwrap();
    let mut levels = ColumnarLevels::new();
    levels.l2_snap_version = 20.into();
    let mut add_file = |level: u32, snap: u64, start: i32, end: i32, delete: bool| {
        let id = allocate_id();
        let mut block = Block::new(&schema);
        for i in start..end {
            block.handles.push_value(&i64::from(i).to_le_bytes());
            block
                .versions
                .push_version(if delete { 100 } else { 200 }, delete);
            block.columns[0].push_value(&i64::from(i).to_le_bytes());
            block.columns[1].push_value(b"value");
        }
        let mut table =
            ColumnarTableBuilder::new(schema.clone(), Default::default(), None, id, level);
        assert_eq!(table.append_block(&block, 0), block.length());
        let mut builder = ColumnarFileBuilder::new(id, Some(snap.into()), None);
        builder.add_table(table);
        let file = persist(id, builder.build().0.into(), FileType::Columnar);
        levels.add_file(
            level as usize,
            ColumnarFile::open(file, None, Default::default()).unwrap(),
        );
    };
    add_file(2, 20, 0, 3, true);
    if !disable_build_columnar {
        add_file(0, 30, 10, 12, false);
    }

    let mut data = ShardDataBuilder::new(shard.get_data());
    data.set_schema(10, 0, Some(schema_file));
    data.set_columnar_table_ids(vec![table_id]);
    data.set_columnar_levels(levels);
    if !disable_build_columnar {
        if use_vector_index {
            let vec_id = allocate_id();
            let (_, vec_data) = build_test_vector_index_file(vec_id, table_id);
            let vec_file =
                VectorIndexFile::new(Arc::new(InMemFile::new(vec_id, vec_data)), 1, None).unwrap();
            assert!(!vec_file.is_legacy_format());
            let mut indexes = VectorIndexes::default();
            indexes.add_index_file(vec_file);
            indexes.update_snap_version(table_id, 1, 1, 20.into());
            data.set_vector_indexes(indexes);
        } else {
            let mut fts = FtsLevels::default();
            fts.l0_snap_version = 20.into();
            data.set_fts_levels(fts);
        }
    }
    shard.set_data(data.build());
    shard.initial_flushed.store(true, Ordering::SeqCst);
    engine.apply_gc_states_changes(vec![txn_types::GcStateChange::Upsert(super::gc_state(
        KEYSPACE_ID,
        true,
        100,
    ))]);
    assert!(shard.check_need_columnar_gc(100));
    let mut cs = block_on(engine.compact(shard.clone())).unwrap().unwrap();
    cs.sequence = shard.get_meta_sequence() + 1;
    let prepared = engine.prepare_change_set(cs, Default::default()).unwrap();
    engine.apply_change_set(&prepared).unwrap();
    assert_eq!(shard.get_data().get_col_table_counts(2), 0);

    if disable_build_columnar {
        engine.set_build_columnar(false);
    }
    shard.set_property(
        crate::MANUAL_MAJOR_COMPACTION,
        crate::MANUAL_MAJOR_COMPACTION_ENABLE_COLUMNAR,
    );
    engine.refresh_shard_states(&shard);
    assert!(shard.get_compaction_priority().is_none());
    std::thread::sleep(Duration::from_millis(100));
    assert!(shard.get_compaction_priority().is_none());
    assert!(!shard.is_compacting());
    assert!(shard.has_pending_manual_major_compaction());

    if disable_build_columnar {
        engine.set_build_columnar(true);
    } else if use_vector_index {
        let mut indexes = shard.get_data().vector_indexes.clone();
        indexes.update_snap_version(table_id, 1, 1, 30.into());
        let mut builder = ShardDataBuilder::new(shard.get_data());
        builder.set_vector_indexes(indexes);
        shard.set_data(builder.build());
        engine.refresh_shard_states(&shard);
    } else {
        let mut fts = (*shard.get_data().fts_levels).clone();
        fts.l0_snap_version = 30.into();
        let mut builder = ShardDataBuilder::new(shard.get_data());
        builder.set_fts_levels(fts);
        shard.set_data(builder.build());
        engine.refresh_shard_states(&shard);
    }
    assert!(try_wait(
        || !shard.has_pending_manual_major_compaction() && !shard.is_compacting(),
        COLUMNAR_COMPACTION_WAIT_TIME
    ));
    let final_data = shard.get_data();
    if disable_build_columnar {
        assert_eq!(final_data.col_levels.l2_snap_version.into_inner(), 20);
        assert!(final_data.get_all_columnar_files().is_empty());
    } else {
        assert_eq!(final_data.col_levels.l2_snap_version.into_inner(), 30);
        assert_eq!(final_data.get_col_table_counts(0), 0);
        assert_eq!(final_data.get_col_table_counts(2), 1);
    }
}

#[test]
fn test_columnar_l2_gc_empty_property_and_meta_fence() {
    use crate::{
        FileMeta, ShardMeta, new_change_set,
        table::columnar::{ColumnarFileBuilder, ColumnarTableBuilder},
    };

    let (engine, apply_tx) =
        new_test_engine_opt_with_custom_options(true, DEF_BLOCK_SIZE, "", |opts| {
            opts.set_build_columnar(true);
            opts.enable_columnar_gc = true;
            opts.enable_watch_gc_states = true;
        });
    let table_id = 32;
    let shard_id = prepare_table_region(&engine, &apply_tx, KEYSPACE_ID, table_id);
    let shard = engine.get_shard(shard_id).unwrap();
    shard.set_active(false);
    let schema = new_schema(table_id, false);
    let allocate_id = || engine.id_allocator.alloc_id(1).unwrap()[0];
    let persist = |id, bytes: Bytes, kind| {
        let opts = dfs::Options::default().with_type(kind);
        block_on(engine.fs.create(id, bytes.clone(), opts)).unwrap();
        Arc::new(InMemFile::new(id, bytes))
    };
    let schema_id = allocate_id();
    let schema_file = SchemaFile::open(persist(
        schema_id,
        build_schema_file(KEYSPACE_ID, 10, vec![schema.clone()], 0).into(),
        FileType::Schema,
    ))
    .unwrap();
    let make_col = |id: u64, level: u32, start: i32, end: i32, delete: bool| {
        let mut block = Block::new(&schema);
        for i in start..end {
            block.handles.push_value(&i64::from(i).to_le_bytes());
            block
                .versions
                .push_version(if delete { 100 } else { 200 }, delete);
            block.columns[0].push_value(&i64::from(i).to_le_bytes());
            block.columns[1].push_value(b"value");
        }
        let mut table =
            ColumnarTableBuilder::new(schema.clone(), Default::default(), None, id, level);
        assert_eq!(table.append_block(&block, 0), block.length());
        let mut builder = ColumnarFileBuilder::new(id, Some(20.into()), None);
        builder.add_table(table);
        let file = persist(id, builder.build().0.into(), FileType::Columnar);
        ColumnarFile::open(file, None, Default::default()).unwrap()
    };

    // 1. Stale GC result must be rejected by ShardMeta once a disjoint L2 promotion
    //    advances meta.
    let f_del = make_col(allocate_id(), 2, 0, 3, true);
    let f_live1 = make_col(allocate_id(), 2, 3, 6, false);
    let f_live2 = make_col(allocate_id(), 2, 11, 15, false);
    let f_promo = make_col(allocate_id(), 2, 8, 9, false);
    let mut levels = ColumnarLevels::new();
    levels.l2_snap_version = 20.into();
    levels.add_file(2, f_del.clone());
    levels.add_file(2, f_live1.clone());
    levels.add_file(2, f_live2.clone());
    levels.sort();
    let mut data = ShardDataBuilder::new(shard.get_data());
    data.set_schema(10, 0, Some(schema_file.clone()));
    data.set_columnar_table_ids(vec![table_id]);
    data.set_columnar_levels(levels);
    shard.set_data(data.build());
    shard.initial_flushed.store(true, Ordering::SeqCst);
    shard.set_active(true);
    engine.apply_gc_states_changes(vec![txn_types::GcStateChange::Upsert(super::gc_state(
        KEYSPACE_ID,
        true,
        200,
    ))]);
    assert!(shard.check_need_columnar_gc(200));
    let mut gc_cs = block_on(engine.compact(shard.clone())).unwrap().unwrap();
    let gc_comp = gc_cs.get_columnar_compaction().clone();
    assert!(crate::is_columnar_l2_gc(&gc_comp));

    let mut meta = ShardMeta::default();
    meta.seq = 1;
    meta.ver = shard.ver;
    meta.columnar_table_ids = vec![table_id];
    meta.columnar_l2_snap_version = 20.into();
    meta.schema.update_by_restore(schema_id, 10, 0);
    let add_meta_l2 = |meta: &mut ShardMeta, f: &ColumnarFile, snap: u64| {
        let mut create = kvenginepb::ColumnarCreate::new();
        create.set_id(f.id());
        create.set_level(2);
        create.set_smallest(f.get_smallest().to_vec());
        create.set_biggest(f.get_biggest().to_vec());
        create.set_snap_version(snap);
        meta.add_file(f.id(), FileMeta::from_columnar_table(&create));
    };
    for f in [&f_del, &f_live1, &f_live2] {
        add_meta_l2(&mut meta, f, 20);
    }
    assert!(meta.matches_columnar_l2_gc(&gc_comp));
    gc_cs.sequence = 2;
    assert!(!meta.is_duplicated_change_set(&mut gc_cs));

    // Simulate a disjoint L1->L2 promotion advancing meta while retaining original
    // L2 inputs.
    meta.columnar_l2_snap_version = 30.into();
    add_meta_l2(&mut meta, &f_promo, 30);
    assert!(!meta.matches_columnar_l2_gc(&gc_comp));
    assert!(meta.is_duplicated_change_set(&mut gc_cs));

    // 2. Empty manual completion is a pure property change without watermark
    //    restoration.
    let mut empty_levels = ColumnarLevels::new();
    empty_levels.l2_snap_version = 20.into();
    let mut data = ShardDataBuilder::new(shard.get_data());
    data.set_columnar_levels(empty_levels);
    shard.set_data(data.build());
    shard.set_property(
        crate::MANUAL_MAJOR_COMPACTION,
        crate::MANUAL_MAJOR_COMPACTION_ENABLE_COLUMNAR,
    );
    shard.refresh_states();
    let mut empty_cs = block_on(engine.compact(shard.clone())).unwrap().unwrap();
    assert!(crate::is_empty_manual_columnar_property(&empty_cs));
    assert!(!empty_cs.has_columnar_compaction());

    let mut clear_cs = new_change_set(shard.id, shard.ver);
    clear_cs.sequence = shard.get_meta_sequence() + 1;
    clear_cs
        .mut_clear_columnar_with_restore_version()
        .set_restore_version(0);
    meta.seq = clear_cs.sequence - 1;
    meta.apply_change_set(&clear_cs);
    let prepared_clear = engine
        .prepare_change_set(clear_cs, Default::default())
        .unwrap();
    engine.apply_change_set(&prepared_clear).unwrap();
    assert_eq!(meta.columnar_l2_snap_version.into_inner(), 0);
    assert_eq!(shard.get_data().col_levels.l2_snap_version.into_inner(), 0);

    // Even if applied after clear, the property-only ChangeSet never restores
    // watermark.
    empty_cs.sequence = shard.get_meta_sequence() + 1;
    meta.apply_change_set(&empty_cs);
    let prepared_empty = engine
        .prepare_change_set(empty_cs, Default::default())
        .unwrap();
    engine.apply_change_set(&prepared_empty).unwrap();
    assert_eq!(meta.columnar_l2_snap_version.into_inner(), 0);
    assert_eq!(shard.get_data().col_levels.l2_snap_version.into_inner(), 0);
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
