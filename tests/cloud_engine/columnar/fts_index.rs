// Copyright 2025 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    convert::TryInto,
    sync::{Arc, Mutex},
};

use futures::executor::block_on;
use kvengine::{
    dfs,
    dfs::FileType,
    table::{
        columnar::{
            new_int_handle_column_info, new_version_column_info, Block, ColumnarFilterReader,
        },
        schema_file::{build_schema_file, Schema, SchemaBuf},
    },
};
use kvenginepb::fts as ftspb;
use schema::schema::StorageClassSpec;
use test_cloud_server::{
    copr::{build_row_key, build_row_val_for_fts, SCORE_SAMPLE_DOCS},
    must_wait, ServerCluster,
};
use tidb_query_datatype::{expr::EvalContext, FieldTypeFlag, FieldTypeTp};
use tipb::{ColumnInfo, FtsQueryInfo};
use tokio::runtime::Runtime;

use crate::{
    alloc_node_id,
    columnar::{create_keyspace_and_split_tables, send_schema_file_request},
};

struct FtsOpts {
    with_score: bool,
    with_fts_col: bool,
}

const TEST_FTS_INDEX_ID: i64 = 7;

fn wait_for_fts_files(kvengine: &kvengine::Engine) -> [Vec<u64>; 3] {
    must_wait(
        || {
            let all_id_vers = kvengine.get_all_shard_id_vers();
            for id_ver in all_id_vers {
                if let Ok(shard) = kvengine.get_shard_with_ver(id_ver.id, id_ver.ver) {
                    if shard
                        .export_fts_level_file_ids()
                        .iter()
                        .any(|level| !level.is_empty())
                    {
                        return true;
                    }
                }
            }
            false
        },
        30,
        || "failed to build FTS files".to_string(),
    );

    collect_fts_files(kvengine)
}

#[test]
fn test_fts_brute_read() {
    test_util::init_log_for_test();
    let node_id = alloc_node_id();
    let mut cluster = ServerCluster::new(vec![node_id], |_, conf| {
        conf.kvengine
            .columnar_table_build_options
            .max_columnar_table_size = 1024;
        conf.kvengine
            .columnar_table_build_options
            .pack_max_row_count = 9;
        conf.kvengine.build_columnar = true;
        conf.kvengine.read_columnar = true;
    });
    let dfs = cluster.get_dfs().unwrap();
    let (keyspace_id, table_ids) = dfs
        .get_runtime()
        .block_on(create_keyspace_and_split_tables(&mut cluster));
    let table_id = table_ids[1];
    let schema = build_fts_schema(
        table_id,
        FtsOpts {
            with_score: false,
            with_fts_col: true,
        },
    );
    let schema_version = 10;
    let schema_file_data = build_schema_file(keyspace_id, schema_version, vec![schema.clone()], 0);
    let schema_file_id = 100;
    let opts = dfs::Options::default().with_type(FileType::Schema);
    dfs.get_runtime()
        .block_on(dfs.create(schema_file_id, schema_file_data.into(), opts))
        .unwrap();
    let status_addr = cluster.status_addr(node_id);

    let kvengine = cluster.get_kvengine(node_id);
    must_wait(
        || {
            dfs.get_runtime().block_on(send_schema_file_request(
                &status_addr,
                keyspace_id,
                schema_file_id,
            ));
            let all_id_vers = kvengine.get_all_shard_id_vers();
            for id_ver in all_id_vers {
                if let Ok(shard) = kvengine.get_shard_with_ver(id_ver.id, id_ver.ver) {
                    if shard.get_schema_file().is_some() {
                        return true;
                    }
                }
            }
            false
        },
        10,
        || "failed to build schema file".to_string(),
    );

    let mut client = cluster.new_client();
    let ctx = Mutex::new(EvalContext::default());
    let step = 1;
    let total_cnt = 10;
    for i in (0..total_cnt).step_by(step) {
        client.put_kv(
            i..i + step,
            |i: usize| {
                let mut guard = ctx.lock().unwrap();
                build_row_key(keyspace_id, &schema, &mut guard, i)
            },
            |i| {
                let mut guard = ctx.lock().unwrap();
                build_row_val_for_fts(&schema, &mut guard, i)
            },
        );
    }

    let mut shard_id = None;
    must_wait(
        || {
            let all_id_vers = kvengine.get_all_shard_id_vers();
            for id_ver in all_id_vers {
                if let Ok(shard) = kvengine.get_shard_with_ver(id_ver.id, id_ver.ver) {
                    if shard.get_columnar_table_ids().contains(&table_id) {
                        shard_id = Some(id_ver.id);
                        return true;
                    }
                }
            }
            false
        },
        10,
        || "failed to build columnar file".to_string(),
    );
    let shard_id = shard_id.unwrap();
    let shard = kvengine.get_shard(shard_id).unwrap();
    let snap_access = shard.new_snap_access();
    let ts = client.get_ts().into_inner();
    let mut table_scan = tipb::Executor::default();
    table_scan
        .mut_tbl_scan()
        .set_columns(schema.columns.clone().into());

    // fts_type=FtsQueryTypeWithScore, read schema: [fts_col, score_col]
    {
        let schema_to_read = build_fts_schema(
            table_id,
            FtsOpts {
                with_score: true,
                with_fts_col: true,
            },
        );

        let mut fts_query = FtsQueryInfo::new();
        let src = "machine learning machine learning";
        fts_query.set_query_text(src.to_string());
        fts_query.set_query_tokenizer("STANDARD_V1".to_string());
        fts_query.set_index_id(TEST_FTS_INDEX_ID);
        fts_query.set_query_type(tipb::FtsQueryType::FtsQueryTypeWithScore);

        let mut fts_column = ColumnInfo::new();
        fts_column.set_column_id(2);
        fts_column.set_tp(FieldTypeTp::String as i32);
        fts_column.set_flag(schema_to_read.columns[0].get_flag());
        fts_query.set_columns(vec![fts_column].into());

        let fts_query_arc = Arc::new(fts_query);

        let mut fts_reader = snap_access
            .new_columnar_fts_index_reader(
                schema_to_read.table_id,
                &schema_to_read.columns,
                ts,
                None,
                None,
                fts_query_arc,
            )
            .unwrap()
            .unwrap();
        block_on(fts_reader.set_unbounded_handle_range()).unwrap();
        let mut block = Block::new(&schema_to_read);
        let read_rows = block_on(fts_reader.read_block(&mut block, 10)).unwrap();
        (100..110).contains(&read_rows);

        // (handle, score)
        let mut scored_rows: Vec<(i64, f64)> = Vec::new();

        for i in 0..read_rows {
            let handle = block.get_handle_buf().get_int_handle_value(i);

            let column_text = &block.get_columns()[0];
            assert_eq!(
                std::str::from_utf8(column_text.get_not_null_value(i)).unwrap(),
                SCORE_SAMPLE_DOCS[handle as usize],
                "test read schema: [fts_col, score_col] failed, not equal index in :{}",
                i,
            );

            let column_score = &block.get_columns()[1];
            let score_bytes = column_score.get_not_null_value(i);
            let score =
                f64::from_le_bytes(score_bytes.try_into().expect("Invalid byte length for f64"));

            scored_rows.push((handle, score));
        }
        // Sort by score descending
        scored_rows.sort_by(|a, b| b.1.partial_cmp(&a.1).unwrap());

        let actual_ordered_handles: Vec<i64> =
            scored_rows.iter().map(|(handle, _)| *handle).collect();

        let expected_ordered_handles: Vec<i64> = vec![2, 6, 1, 3, 4, 0, 5, 9];

        assert_eq!(
            actual_ordered_handles, expected_ordered_handles,
            "FTS result handles not in expected descending score order.\nExpected: {:?}\nActual: {:?}",
            expected_ordered_handles, actual_ordered_handles
        );
    }

    // fts_type=FtsQueryTypeWithScore, read schema: [score_col]
    {
        let schema_to_read = build_fts_schema(
            table_id,
            FtsOpts {
                with_score: true,
                with_fts_col: false,
            },
        );

        let mut fts_query = FtsQueryInfo::new();
        let src = "machine learning machine learning";
        fts_query.set_query_text(src.to_string());
        fts_query.set_query_tokenizer("STANDARD_V1".to_string());
        fts_query.set_index_id(TEST_FTS_INDEX_ID);
        fts_query.set_query_type(tipb::FtsQueryType::FtsQueryTypeWithScore);

        let mut fts_column = ColumnInfo::new();
        fts_column.set_column_id(2);
        fts_column.set_tp(FieldTypeTp::String as i32);
        fts_column.set_flag(schema.columns[0].get_flag());
        fts_query.set_columns(vec![fts_column].into());

        let fts_query_arc = Arc::new(fts_query);

        let mut fts_reader = snap_access
            .new_columnar_fts_index_reader(
                schema_to_read.table_id,
                &schema_to_read.columns,
                ts,
                None,
                None,
                fts_query_arc,
            )
            .unwrap()
            .unwrap();
        block_on(fts_reader.set_unbounded_handle_range()).unwrap();
        let mut block = Block::new(&schema_to_read);
        let read_rows = block_on(fts_reader.read_block(&mut block, 10)).unwrap();
        (100..110).contains(&read_rows);

        // (handle, score)
        let mut scored_rows: Vec<(i64, f64)> = Vec::new();

        for i in 0..read_rows {
            let handle = block.get_handle_buf().get_int_handle_value(i);

            let column_score = &block.get_columns()[0];
            let score_bytes = column_score.get_not_null_value(i);
            let score =
                f64::from_le_bytes(score_bytes.try_into().expect("Invalid byte length for f64"));

            scored_rows.push((handle, score));
        }

        // Sort by score descending
        scored_rows.sort_by(|a, b| b.1.partial_cmp(&a.1).unwrap());

        let actual_ordered_handles: Vec<i64> =
            scored_rows.iter().map(|(handle, _)| *handle).collect();

        let expected_ordered_handles: Vec<i64> = vec![2, 6, 1, 3, 4, 0, 5, 9];

        assert_eq!(
            actual_ordered_handles, expected_ordered_handles,
            "FTS result handles not in expected descending score order (read schema: [score_col]).\nExpected: {:?}\nActual: {:?}",
            expected_ordered_handles, actual_ordered_handles
        );
    }
    // fts_type=FtsQueryTypeNoScore, read schema: [fts_col]
    {
        let schema_to_read = build_fts_schema(
            table_id,
            FtsOpts {
                with_score: false,
                with_fts_col: true,
            },
        );

        let mut fts_query = FtsQueryInfo::new();
        let src = "machine learning machine learning";
        fts_query.set_query_text(src.to_string());
        fts_query.set_query_tokenizer("STANDARD_V1".to_string());
        fts_query.set_index_id(TEST_FTS_INDEX_ID);
        fts_query.set_query_type(tipb::FtsQueryType::FtsQueryTypeNoScore);

        let mut fts_column = ColumnInfo::new();
        fts_column.set_column_id(2);
        fts_column.set_tp(FieldTypeTp::String as i32);
        fts_column.set_flag(schema.columns[0].get_flag());
        fts_query.set_columns(vec![fts_column].into());

        let fts_query_arc = Arc::new(fts_query);

        let mut fts_reader = snap_access
            .new_columnar_fts_index_reader(
                schema_to_read.table_id,
                &schema_to_read.columns,
                ts,
                None,
                None,
                fts_query_arc,
            )
            .unwrap()
            .unwrap();
        block_on(fts_reader.set_unbounded_handle_range()).unwrap();
        let mut block = Block::new(&schema_to_read);
        let read_rows = block_on(fts_reader.read_block(&mut block, 10)).unwrap();
        (100..110).contains(&read_rows);
        let handle_result: Vec<i64> = vec![0, 1, 2, 3, 4, 5, 6, 9];

        for i in 0..read_rows {
            let handle = block.get_handle_buf().get_int_handle_value(i);
            assert_eq!(
                handle, handle_result[i],
                "read schema: [fts_col] failed, not euqal in index: {}",
                i
            );

            let column_text = &block.get_columns()[0];
            assert_eq!(
                column_text.get_not_null_value(i),
                SCORE_SAMPLE_DOCS[handle_result[i] as usize].as_bytes(),
                "read schema: [fts_col] failed, not euqal in index: {}",
                i
            );
        }
    }
}

fn build_fts_schema(table_id: i64, opts: FtsOpts) -> Schema {
    // fts col
    let mut handle_column = new_int_handle_column_info();
    handle_column.set_column_id(1);
    handle_column.set_pk_handle(true);
    let version_column = new_version_column_info();
    let mut fts_column = ColumnInfo::new();
    fts_column.set_column_id(2);
    fts_column.set_tp(FieldTypeTp::String as i32);

    // score col
    let mut score_col = ColumnInfo::new();
    score_col.set_column_id(-2050);
    score_col.set_tp(FieldTypeTp::Float as i32);
    score_col.set_flag(FieldTypeFlag::NOT_NULL.bits() as i32);

    let mut columns: Vec<ColumnInfo> = vec![];
    if opts.with_fts_col {
        columns.push(fts_column.clone());
    }
    if opts.with_score {
        columns.push(score_col.clone());
    }

    let mut fts_index = ftspb::FullTextIndexDef::new();
    fts_index.set_index_id(TEST_FTS_INDEX_ID);
    fts_index.set_col_id(2);
    fts_index.set_parser_type("STANDARD_V1".to_string());

    SchemaBuf::new(
        table_id,
        handle_column,
        version_column,
        columns,
        vec![],
        0,
        vec![],
        vec![fts_index],
        StorageClassSpec::default(),
        None,
    )
    .into()
}

fn collect_fts_files(kvengine: &kvengine::Engine) -> [Vec<u64>; 3] {
    let mut l0_ids = Vec::new();
    let mut l1_ids = Vec::new();
    let mut l2_ids = Vec::new();
    for id_ver in kvengine.get_all_shard_id_vers() {
        if let Ok(shard) = kvengine.get_shard_with_ver(id_ver.id, id_ver.ver) {
            let [level_l0, level_l1, level_l2] = shard.export_fts_level_file_ids();
            l0_ids.extend(level_l0);
            l1_ids.extend(level_l1);
            l2_ids.extend(level_l2);
        }
    }
    [l0_ids, l1_ids, l2_ids]
}

#[test]
fn test_fts_memtable_and_l0_read() {
    use kvengine::table::fts::test_util::{SchemaBuilder, TiDbTableEncoder};
    use kvenginepb::fts::FullTextIndexDef;
    use tidb_query_datatype::codec::data_type::ScalarValue as SV;

    use crate::{columnar::prepare_dfs, info};

    test_util::init_log_for_test();
    let runtime = Runtime::new().unwrap();
    let _runtime_guard = runtime.enter();
    let node_id = alloc_node_id();
    let (_temp_dir, _oss, dfs_config) = prepare_dfs("test_fts_create_l0");
    let mut cluster = ServerCluster::new(vec![node_id], |_, conf| {
        conf.kvengine.build_columnar = true;
        conf.kvengine.read_columnar = true;
        conf.dfs = dfs_config.clone();
    });

    let dfs = cluster.get_dfs().unwrap();
    let (keyspace_id, table_ids) = dfs
        .get_runtime()
        .block_on(create_keyspace_and_split_tables(&mut cluster));
    let table_id = table_ids[0];
    let index_id = 7;
    let schema = SchemaBuilder::<i64>::new(table_id)
        .column(2, FieldTypeTp::String)
        .fts_index(FullTextIndexDef {
            index_id,
            col_id: 2,
            parser_type: "STANDARD_V1".to_string(),
            ..Default::default()
        })
        .schema();
    let schema_file_data = build_schema_file(keyspace_id, 10, vec![schema.clone()], 0);
    let schema_file_id = 100;
    let opts = dfs::Options::default().with_type(FileType::Schema);
    dfs.get_runtime()
        .block_on(dfs.create(schema_file_id, schema_file_data.into(), opts))
        .unwrap();
    let status_addr = cluster.status_addr(node_id);
    let kvengine = cluster.get_kvengine(node_id);
    let all_ids_vers = kvengine.get_all_shard_id_vers();

    must_wait(
        || {
            dfs.get_runtime().block_on(send_schema_file_request(
                &status_addr,
                keyspace_id,
                schema_file_id,
            ));
            for &id_ver in &all_ids_vers {
                let shard = kvengine.get_shard(id_ver.id).unwrap();
                if shard.get_schema_file().is_some() {
                    return true;
                }
            }
            false
        },
        10,
        || "failed to wait schema file".to_string(),
    );

    let mut client = cluster.new_client();
    let row = TiDbTableEncoder::<i64>::new(keyspace_id, table_id, [2]);

    // SCORE_SAMPLE_DOCS[0] ... SCORE_SAMPLE_DOCS[4] will create fts L0 file, and
    // read by FtsIndexReader
    client.put_kv(
        0..5,
        |i| row.key(i as i64),
        |i| row.value([SV::from(SCORE_SAMPLE_DOCS[i])]),
    );

    // Newly inserted data is very small, so flush all memtables to make sure data
    // is persisted and columnar files are built.
    let all_ids_vers = kvengine.get_all_shard_id_vers();
    for region_id in all_ids_vers.iter().map(|id_ver| id_ver.id) {
        cluster.flush_memtable(region_id).unwrap();
    }

    // SCORE_SAMPLE_DOCS[5] ... SCORE_SAMPLE_DOCS[9] will be in mem_table, and read
    // by FtsBruteForeceReader
    client.put_kv(
        5..10,
        |i| row.key(i as i64),
        |i| row.value([SV::from(SCORE_SAMPLE_DOCS[i])]),
    );

    // Wait for FTS files (FtsAddIndex should trigger immediately, then FtsCreateL0
    // after columnar files)
    let [l0_files, l1_files, _] = wait_for_fts_files(&kvengine);
    assert!(l1_files.is_empty());
    assert_eq!(l0_files.len(), 1);

    let mut shard_id = None;
    must_wait(
        || {
            let all_id_vers = kvengine.get_all_shard_id_vers();
            for id_ver in all_id_vers {
                if let Ok(shard) = kvengine.get_shard_with_ver(id_ver.id, id_ver.ver) {
                    if shard.get_columnar_table_ids().contains(&table_id) {
                        shard_id = Some(id_ver.id);
                        return true;
                    }
                }
            }
            false
        },
        10,
        || "failed to build columnar file".to_string(),
    );
    let shard_id = shard_id.unwrap();
    let shard = kvengine.get_shard(shard_id).unwrap();
    let ts = client.get_ts().into_inner();

    let mut table_scan = tipb::Executor::default();
    table_scan
        .mut_tbl_scan()
        .set_columns(schema.columns.clone().into());

    // schema: [fts_col, score_col]
    let schema_to_read = build_fts_schema(
        table_id,
        FtsOpts {
            with_score: true,
            with_fts_col: true,
        },
    );

    let snap_access = shard.new_snap_access();
    let mut fts_query = FtsQueryInfo::new();
    let src = "machine learning machine learning";
    fts_query.set_query_text(src.to_string());
    fts_query.set_query_tokenizer("STANDARD_V1".to_string());
    fts_query.set_query_type(tipb::FtsQueryType::FtsQueryTypeWithScore);
    fts_query.set_index_id(7);
    fts_query.set_top_k(10);

    let mut fts_column = ColumnInfo::new();
    fts_column.set_column_id(2);
    fts_column.set_tp(FieldTypeTp::String as i32);
    fts_column.set_flag(schema_to_read.columns[0].get_flag());
    fts_query.set_columns(vec![fts_column].into());

    let fts_query_arc = Arc::new(fts_query);

    let mut fts_reader = snap_access
        .new_columnar_fts_index_reader(
            schema_to_read.table_id,
            &schema_to_read.columns,
            ts,
            None,
            None,
            fts_query_arc,
        )
        .unwrap()
        .unwrap();
    block_on(fts_reader.set_unbounded_handle_range()).unwrap();
    let mut block = Block::new(&schema_to_read);
    let read_rows = block_on(fts_reader.read_block(&mut block, 10)).unwrap();

    let mut scored_rows: Vec<(i64, f64)> = Vec::new();
    for i in 0..read_rows {
        let handle = block.get_handle_buf().get_int_handle_value(i);
        let column_text = &block.get_columns()[0];
        assert_eq!(
            std::str::from_utf8(column_text.get_not_null_value(i)).unwrap(),
            SCORE_SAMPLE_DOCS[handle as usize],
            "FTS index read failed, unexpected row at index {}",
            i,
        );

        let column_score = &block.get_columns()[1];
        let score_bytes = column_score.get_not_null_value(i);
        let score =
            f64::from_le_bytes(score_bytes.try_into().expect("Invalid byte length for f64"));

        info!(
            "id: {}, text: {}, score: {}",
            handle,
            std::str::from_utf8(column_text.get_not_null_value(i)).unwrap(),
            score
        );
        scored_rows.push((handle, score));
    }
    scored_rows.sort_by(|a, b| b.1.partial_cmp(&a.1).unwrap());
    for item in &scored_rows {
        info!("id: {}, score: {}", item.0, item.1);
    }
    let actual_ordered_handles: Vec<i64> = scored_rows.iter().map(|(handle, _)| *handle).collect();
    let expected_ordered_handles: Vec<i64> = vec![6, 9, 5, 2, 0, 1, 4, 3];
    assert_eq!(
        actual_ordered_handles, expected_ordered_handles,
        "FTS L0 reader results not in expected descending score order.\nExpected: {:?}\nActual: {:?}",
        expected_ordered_handles, actual_ordered_handles
    );
}

#[test]
fn test_fts_l0_read() {
    use kvengine::table::fts::test_util::{SchemaBuilder, TiDbTableEncoder};
    use kvenginepb::fts::FullTextIndexDef;
    use tidb_query_datatype::codec::data_type::ScalarValue as SV;

    use crate::{columnar::prepare_dfs, info};

    test_util::init_log_for_test();
    let runtime = Runtime::new().unwrap();
    let _runtime_guard = runtime.enter();
    let node_id = alloc_node_id();
    let (_temp_dir, _oss, dfs_config) = prepare_dfs("test_fts_create_l0");
    let mut cluster = ServerCluster::new(vec![node_id], |_, conf| {
        conf.kvengine.build_columnar = true;
        conf.kvengine.read_columnar = true;
        conf.dfs = dfs_config.clone();
    });

    let dfs = cluster.get_dfs().unwrap();
    let (keyspace_id, table_ids) = dfs
        .get_runtime()
        .block_on(create_keyspace_and_split_tables(&mut cluster));
    let table_id = table_ids[0];
    let index_id = 7;
    let schema = SchemaBuilder::<i64>::new(table_id)
        .column(2, FieldTypeTp::String)
        .fts_index(FullTextIndexDef {
            index_id,
            col_id: 2,
            parser_type: "STANDARD_V1".to_string(),
            ..Default::default()
        })
        .schema();
    let schema_file_data = build_schema_file(keyspace_id, 10, vec![schema.clone()], 0);
    let schema_file_id = 100;
    let opts = dfs::Options::default().with_type(FileType::Schema);
    dfs.get_runtime()
        .block_on(dfs.create(schema_file_id, schema_file_data.into(), opts))
        .unwrap();
    let status_addr = cluster.status_addr(node_id);
    let kvengine = cluster.get_kvengine(node_id);
    let all_ids_vers = kvengine.get_all_shard_id_vers();

    must_wait(
        || {
            dfs.get_runtime().block_on(send_schema_file_request(
                &status_addr,
                keyspace_id,
                schema_file_id,
            ));
            for &id_ver in &all_ids_vers {
                let shard = kvengine.get_shard(id_ver.id).unwrap();
                if shard.get_schema_file().is_some() {
                    return true;
                }
            }
            false
        },
        10,
        || "failed to wait schema file".to_string(),
    );

    let mut client = cluster.new_client();
    let row = TiDbTableEncoder::<i64>::new(keyspace_id, table_id, [2]);

    // SCORE_SAMPLE_DOCS[0] ... SCORE_SAMPLE_DOCS[4] will create fts L0 file, and
    // read by FtsIndexReader
    client.put_kv(
        0..10,
        |i| row.key(i as i64),
        |i| row.value([SV::from(SCORE_SAMPLE_DOCS[i])]),
    );

    // Newly inserted data is very small, so flush all memtables to make sure data
    // is persisted and columnar files are built.
    let all_ids_vers = kvengine.get_all_shard_id_vers();
    for region_id in all_ids_vers.iter().map(|id_ver| id_ver.id) {
        cluster.flush_memtable(region_id).unwrap();
    }

    // Wait for FTS files (FtsAddIndex should trigger immediately, then FtsCreateL0
    // after columnar files)
    let [l0_files, l1_files, _] = wait_for_fts_files(&kvengine);
    assert!(l1_files.is_empty());
    assert_eq!(l0_files.len(), 1);

    let mut shard_id = None;
    must_wait(
        || {
            let all_id_vers = kvengine.get_all_shard_id_vers();
            for id_ver in all_id_vers {
                if let Ok(shard) = kvengine.get_shard_with_ver(id_ver.id, id_ver.ver) {
                    if shard.get_columnar_table_ids().contains(&table_id) {
                        shard_id = Some(id_ver.id);
                        return true;
                    }
                }
            }
            false
        },
        10,
        || "failed to build columnar file".to_string(),
    );
    let shard_id = shard_id.unwrap();
    let shard = kvengine.get_shard(shard_id).unwrap();
    let ts = client.get_ts().into_inner();

    let mut table_scan = tipb::Executor::default();
    table_scan
        .mut_tbl_scan()
        .set_columns(schema.columns.clone().into());

    // schema: [fts_col, score_col]
    let schema_to_read = build_fts_schema(
        table_id,
        FtsOpts {
            with_score: true,
            with_fts_col: true,
        },
    );

    let snap_access = shard.new_snap_access();
    let mut fts_query = FtsQueryInfo::new();
    let src = "machine learning machine learning";
    fts_query.set_query_text(src.to_string());
    fts_query.set_query_tokenizer("STANDARD_V1".to_string());
    fts_query.set_query_type(tipb::FtsQueryType::FtsQueryTypeWithScore);
    fts_query.set_index_id(7);
    fts_query.set_top_k(10);

    let mut fts_column = ColumnInfo::new();
    fts_column.set_column_id(2);
    fts_column.set_tp(FieldTypeTp::String as i32);
    fts_column.set_flag(schema_to_read.columns[0].get_flag());
    fts_query.set_columns(vec![fts_column].into());

    let fts_query_arc = Arc::new(fts_query);

    let mut fts_reader = snap_access
        .new_columnar_fts_index_reader(
            schema_to_read.table_id,
            &schema_to_read.columns,
            ts,
            None,
            None,
            fts_query_arc,
        )
        .unwrap()
        .unwrap();
    block_on(fts_reader.set_unbounded_handle_range()).unwrap();
    let mut block = Block::new(&schema_to_read);
    let read_rows = block_on(fts_reader.read_block(&mut block, 10)).unwrap();

    let mut scored_rows: Vec<(i64, f64)> = Vec::new();
    for i in 0..read_rows {
        let handle = block.get_handle_buf().get_int_handle_value(i);
        let column_text = &block.get_columns()[0];
        assert_eq!(
            std::str::from_utf8(column_text.get_not_null_value(i)).unwrap(),
            SCORE_SAMPLE_DOCS[handle as usize],
            "FTS index read failed, unexpected row at index {}",
            i,
        );

        let column_score = &block.get_columns()[1];
        let score_bytes = column_score.get_not_null_value(i);
        let score =
            f64::from_le_bytes(score_bytes.try_into().expect("Invalid byte length for f64"));

        info!(
            "id: {}, text: {}, score: {}",
            handle,
            std::str::from_utf8(column_text.get_not_null_value(i)).unwrap(),
            score
        );
        scored_rows.push((handle, score));
    }
    scored_rows.sort_by(|a, b| b.1.partial_cmp(&a.1).unwrap());
    for item in &scored_rows {
        info!("id: {}, score: {}", item.0, item.1);
    }
    let actual_ordered_handles: Vec<i64> = scored_rows.iter().map(|(handle, _)| *handle).collect();
    let expected_ordered_handles: Vec<i64> = vec![2, 0, 6, 1, 3, 4, 5, 9];
    assert_eq!(
        actual_ordered_handles, expected_ordered_handles,
        "FTS L0 reader results not in expected descending score order.\nExpected: {:?}\nActual: {:?}",
        expected_ordered_handles, actual_ordered_handles
    );
}

#[test]
fn test_fts_l0_and_l1_read() {
    use kvengine::table::fts::test_util::{SchemaBuilder, TiDbTableEncoder};
    use kvenginepb::fts::FullTextIndexDef;
    use tidb_query_datatype::codec::data_type::ScalarValue as SV;

    use crate::{
        columnar::{prepare_dfs, ReadableSize},
        info,
    };

    test_util::init_log_for_test();
    let runtime = Runtime::new().unwrap();
    let _runtime_guard = runtime.enter();
    let node_id = alloc_node_id();
    let (_temp_dir, _oss, dfs_config) = prepare_dfs("test_fts_create_l0");
    let mut cluster = ServerCluster::new(vec![node_id], |_, conf| {
        conf.kvengine.build_columnar = true;
        conf.kvengine.read_columnar = true;
        conf.kvengine.fts_build_options.max_l0_files = 2;
        conf.kvengine.fts_build_options.l0_file_max_size = ReadableSize::kb(1);
        conf.dfs = dfs_config.clone();
    });

    let dfs = cluster.get_dfs().unwrap();
    let (keyspace_id, table_ids) = dfs
        .get_runtime()
        .block_on(create_keyspace_and_split_tables(&mut cluster));
    let table_id = table_ids[0];
    let index_id = 7;
    let schema = SchemaBuilder::<i64>::new(table_id)
        .column(2, FieldTypeTp::String)
        .fts_index(FullTextIndexDef {
            index_id,
            col_id: 2,
            parser_type: "STANDARD_V1".to_string(),
            ..Default::default()
        })
        .schema();
    let schema_file_data = build_schema_file(keyspace_id, 10, vec![schema.clone()], 0);
    let schema_file_id = 100;
    let opts = dfs::Options::default().with_type(FileType::Schema);
    dfs.get_runtime()
        .block_on(dfs.create(schema_file_id, schema_file_data.into(), opts))
        .unwrap();
    let status_addr = cluster.status_addr(node_id);
    let kvengine = cluster.get_kvengine(node_id);
    let all_ids_vers = kvengine.get_all_shard_id_vers();

    must_wait(
        || {
            dfs.get_runtime().block_on(send_schema_file_request(
                &status_addr,
                keyspace_id,
                schema_file_id,
            ));
            for &id_ver in &all_ids_vers {
                let shard = kvengine.get_shard(id_ver.id).unwrap();
                if shard.get_schema_file().is_some() {
                    return true;
                }
            }
            false
        },
        10,
        || "failed to wait schema file".to_string(),
    );

    let mut client = cluster.new_client();
    let row = TiDbTableEncoder::<i64>::new(keyspace_id, table_id, [2]);

    let flush_all = |cluster: &mut ServerCluster| {
        let all_ids_vers = kvengine.get_all_shard_id_vers();
        for region_id in all_ids_vers.iter().map(|id_ver| id_ver.id) {
            cluster.flush_memtable(region_id).unwrap();
        }
    };

    // SCORE_SAMPLE_DOCS[0] ... SCORE_SAMPLE_DOCS[4] will be compacted to L1.
    client.put_kv(
        0..3,
        |i| row.key(i as i64),
        |i| row.value([SV::from(SCORE_SAMPLE_DOCS[i])]),
    );
    flush_all(&mut cluster);

    client.put_kv(
        3..5,
        |i| row.key(i as i64),
        |i| row.value([SV::from(SCORE_SAMPLE_DOCS[i])]),
    );
    flush_all(&mut cluster);

    must_wait(
        || {
            let [l0_files, l1_files, _] = collect_fts_files(&kvengine);
            l0_files.is_empty() && !l1_files.is_empty()
        },
        60,
        || "failed to promote SCORE_SAMPLE_DOCS[0..5] to L1".to_string(),
    );

    // SCORE_SAMPLE_DOCS[5] ... SCORE_SAMPLE_DOCS[9] remain in L0.
    client.put_kv(
        5..10,
        |i| row.key(i as i64),
        |i| row.value([SV::from(SCORE_SAMPLE_DOCS[i])]),
    );
    flush_all(&mut cluster);

    must_wait(
        || {
            let [l0_files, l1_files, _] = collect_fts_files(&kvengine);
            !l0_files.is_empty() && !l1_files.is_empty()
        },
        60,
        || "failed to keep both L0 and L1 FTS files".to_string(),
    );

    let mut shard_id = None;
    must_wait(
        || {
            let all_id_vers = kvengine.get_all_shard_id_vers();
            for id_ver in all_id_vers {
                if let Ok(shard) = kvengine.get_shard_with_ver(id_ver.id, id_ver.ver) {
                    if shard.get_columnar_table_ids().contains(&table_id) {
                        shard_id = Some(id_ver.id);
                        return true;
                    }
                }
            }
            false
        },
        10,
        || "failed to build columnar file".to_string(),
    );

    let [l0_files, l1_files, _] = collect_fts_files(&kvengine);
    assert!(
        !l1_files.is_empty(),
        "expected at least one L1 file containing SCORE_SAMPLE_DOCS[0..5]"
    );
    assert!(
        !l0_files.is_empty(),
        "expected at least one L0 file containing SCORE_SAMPLE_DOCS[5..10]"
    );

    let shard_id = shard_id.unwrap();
    let shard = kvengine.get_shard(shard_id).unwrap();
    let ts = client.get_ts().into_inner();

    let mut table_scan = tipb::Executor::default();
    table_scan
        .mut_tbl_scan()
        .set_columns(schema.columns.clone().into());

    // schema: [fts_col, score_col]
    let schema_to_read = build_fts_schema(
        table_id,
        FtsOpts {
            with_score: true,
            with_fts_col: true,
        },
    );

    let snap_access = shard.new_snap_access();
    let mut fts_query = FtsQueryInfo::new();
    let src = "machine learning machine learning";
    fts_query.set_query_text(src.to_string());
    fts_query.set_query_tokenizer("STANDARD_V1".to_string());
    fts_query.set_query_type(tipb::FtsQueryType::FtsQueryTypeWithScore);
    fts_query.set_index_id(7);
    fts_query.set_top_k(10);

    let mut fts_column = ColumnInfo::new();
    fts_column.set_column_id(2);
    fts_column.set_tp(FieldTypeTp::String as i32);
    fts_column.set_flag(schema_to_read.columns[0].get_flag());
    fts_query.set_columns(vec![fts_column].into());

    let fts_query_arc = Arc::new(fts_query);

    let mut fts_reader = snap_access
        .new_columnar_fts_index_reader(
            schema_to_read.table_id,
            &schema_to_read.columns,
            ts,
            None,
            None,
            fts_query_arc,
        )
        .unwrap()
        .unwrap();
    block_on(fts_reader.set_unbounded_handle_range()).unwrap();
    let mut block = Block::new(&schema_to_read);
    let read_rows = block_on(fts_reader.read_block(&mut block, 10)).unwrap();

    let mut scored_rows: Vec<(i64, f64)> = Vec::new();
    for i in 0..read_rows {
        let handle = block.get_handle_buf().get_int_handle_value(i);
        let column_text = &block.get_columns()[0];
        assert_eq!(
            std::str::from_utf8(column_text.get_not_null_value(i)).unwrap(),
            SCORE_SAMPLE_DOCS[handle as usize],
            "FTS index read failed, unexpected row at index {}",
            i,
        );

        let column_score = &block.get_columns()[1];
        let score_bytes = column_score.get_not_null_value(i);
        let score =
            f64::from_le_bytes(score_bytes.try_into().expect("Invalid byte length for f64"));

        info!(
            "id: {}, text: {}, score: {}",
            handle,
            std::str::from_utf8(column_text.get_not_null_value(i)).unwrap(),
            score
        );
        scored_rows.push((handle, score));
    }
    scored_rows.sort_by(|a, b| b.1.partial_cmp(&a.1).unwrap());
    for item in &scored_rows {
        info!("id: {}, score: {}", item.0, item.1);
    }
    let actual_ordered_handles: Vec<i64> = scored_rows.iter().map(|(handle, _)| *handle).collect();
    let expected_ordered_handles: Vec<i64> = vec![6, 5, 9, 2, 0, 1, 4, 3];
    assert_eq!(
        actual_ordered_handles, expected_ordered_handles,
        "FTS L0 reader results not in expected descending score order.\nExpected: {:?}\nActual: {:?}",
        expected_ordered_handles, actual_ordered_handles
    );
}

#[test]
fn test_fts_l0_and_l2_read() {
    use kvengine::table::fts::test_util::{SchemaBuilder, TiDbTableEncoder};
    use kvenginepb::fts::FullTextIndexDef;
    use tidb_query_datatype::codec::data_type::ScalarValue as SV;

    use crate::{
        columnar::{prepare_dfs, ReadableSize},
        info,
    };

    test_util::init_log_for_test();
    let runtime = Runtime::new().unwrap();
    let _runtime_guard = runtime.enter();
    let node_id = alloc_node_id();
    let (_temp_dir, _oss, dfs_config) = prepare_dfs("test_fts_create_l0");
    let mut cluster = ServerCluster::new(vec![node_id], |_, conf| {
        conf.kvengine.build_columnar = true;
        conf.kvengine.read_columnar = true;
        conf.kvengine.fts_build_options.max_l0_files = 2;
        // Set promotion threshold extremely low so the test deterministically
        // promotes even the tiny synthetic workload to L2.
        conf.kvengine.fts_build_options.min_l2_lp_size = ReadableSize::kb(0);
        conf.dfs = dfs_config.clone();
    });

    let dfs = cluster.get_dfs().unwrap();
    let (keyspace_id, table_ids) = dfs
        .get_runtime()
        .block_on(create_keyspace_and_split_tables(&mut cluster));
    let table_id = table_ids[0];
    let index_id = 7;
    let schema = SchemaBuilder::<i64>::new(table_id)
        .column(2, FieldTypeTp::String)
        .fts_index(FullTextIndexDef {
            index_id,
            col_id: 2,
            parser_type: "STANDARD_V1".to_string(),
            ..Default::default()
        })
        .schema();
    let schema_file_data = build_schema_file(keyspace_id, 10, vec![schema.clone()], 0);
    let schema_file_id = 100;
    let opts = dfs::Options::default().with_type(FileType::Schema);
    dfs.get_runtime()
        .block_on(dfs.create(schema_file_id, schema_file_data.into(), opts))
        .unwrap();
    let status_addr = cluster.status_addr(node_id);
    let kvengine = cluster.get_kvengine(node_id);
    let all_ids_vers = kvengine.get_all_shard_id_vers();

    must_wait(
        || {
            dfs.get_runtime().block_on(send_schema_file_request(
                &status_addr,
                keyspace_id,
                schema_file_id,
            ));
            for &id_ver in &all_ids_vers {
                let shard = kvengine.get_shard(id_ver.id).unwrap();
                if shard.get_schema_file().is_some() {
                    return true;
                }
            }
            false
        },
        10,
        || "failed to wait schema file".to_string(),
    );

    let mut client = cluster.new_client();
    let row = TiDbTableEncoder::<i64>::new(keyspace_id, table_id, [2]);

    let flush_all = |cluster: &mut ServerCluster| {
        let all_ids_vers = kvengine.get_all_shard_id_vers();
        for region_id in all_ids_vers.iter().map(|id_ver| id_ver.id) {
            cluster.flush_memtable(region_id).unwrap();
        }
    };

    // SCORE_SAMPLE_DOCS[0] ... SCORE_SAMPLE_DOCS[4] will be compacted to L1.
    client.put_kv(
        0..3,
        |i| row.key(i as i64),
        |i| row.value([SV::from(SCORE_SAMPLE_DOCS[i])]),
    );
    flush_all(&mut cluster);

    client.put_kv(
        3..5,
        |i| row.key(i as i64),
        |i| row.value([SV::from(SCORE_SAMPLE_DOCS[i])]),
    );
    flush_all(&mut cluster);

    must_wait(
        || {
            let [l0_files, _, l2_files] = collect_fts_files(&kvengine);
            l0_files.is_empty() && !l2_files.is_empty()
        },
        60,
        || "failed to promote SCORE_SAMPLE_DOCS[0..5] to L2".to_string(),
    );

    // SCORE_SAMPLE_DOCS[5] ... SCORE_SAMPLE_DOCS[9] remain in L0.
    client.put_kv(
        5..10,
        |i| row.key(i as i64),
        |i| row.value([SV::from(SCORE_SAMPLE_DOCS[i])]),
    );
    flush_all(&mut cluster);

    must_wait(
        || {
            let [l0_files, _, l2_files] = collect_fts_files(&kvengine);
            !l0_files.is_empty() && !l2_files.is_empty()
        },
        60,
        || "failed to keep both L0 and L2 FTS files".to_string(),
    );

    let mut shard_id = None;
    must_wait(
        || {
            let all_id_vers = kvengine.get_all_shard_id_vers();
            for id_ver in all_id_vers {
                if let Ok(shard) = kvengine.get_shard_with_ver(id_ver.id, id_ver.ver) {
                    if shard.get_columnar_table_ids().contains(&table_id) {
                        shard_id = Some(id_ver.id);
                        return true;
                    }
                }
            }
            false
        },
        10,
        || "failed to build columnar file".to_string(),
    );

    let [l0_files, _, l2_files] = collect_fts_files(&kvengine);
    assert!(
        !l2_files.is_empty(),
        "expected at least one L2 file containing SCORE_SAMPLE_DOCS[0..5]"
    );
    assert!(
        !l0_files.is_empty(),
        "expected at least one L0 file containing SCORE_SAMPLE_DOCS[5..10]"
    );

    let shard_id = shard_id.unwrap();
    let shard = kvengine.get_shard(shard_id).unwrap();
    let ts = client.get_ts().into_inner();

    let mut table_scan = tipb::Executor::default();
    table_scan
        .mut_tbl_scan()
        .set_columns(schema.columns.clone().into());

    // schema: [fts_col, score_col]
    let schema_to_read = build_fts_schema(
        table_id,
        FtsOpts {
            with_score: true,
            with_fts_col: true,
        },
    );

    let snap_access = shard.new_snap_access();
    let mut fts_query = FtsQueryInfo::new();
    let src = "machine learning machine learning";
    fts_query.set_query_text(src.to_string());
    fts_query.set_query_tokenizer("STANDARD_V1".to_string());
    fts_query.set_query_type(tipb::FtsQueryType::FtsQueryTypeWithScore);
    fts_query.set_index_id(7);
    fts_query.set_top_k(10);

    let mut fts_column = ColumnInfo::new();
    fts_column.set_column_id(2);
    fts_column.set_tp(FieldTypeTp::String as i32);
    fts_column.set_flag(schema_to_read.columns[0].get_flag());
    fts_query.set_columns(vec![fts_column].into());

    let fts_query_arc = Arc::new(fts_query);

    let mut fts_reader = snap_access
        .new_columnar_fts_index_reader(
            schema_to_read.table_id,
            &schema_to_read.columns,
            ts,
            None,
            None,
            fts_query_arc,
        )
        .unwrap()
        .unwrap();
    block_on(fts_reader.set_unbounded_handle_range()).unwrap();
    let mut block = Block::new(&schema_to_read);
    let read_rows = block_on(fts_reader.read_block(&mut block, 10)).unwrap();

    let mut scored_rows: Vec<(i64, f64)> = Vec::new();
    for i in 0..read_rows {
        let handle = block.get_handle_buf().get_int_handle_value(i);
        let column_text = &block.get_columns()[0];
        assert_eq!(
            std::str::from_utf8(column_text.get_not_null_value(i)).unwrap(),
            SCORE_SAMPLE_DOCS[handle as usize],
            "FTS index read failed, unexpected row at index {}",
            i,
        );

        let column_score = &block.get_columns()[1];
        let score_bytes = column_score.get_not_null_value(i);
        let score =
            f64::from_le_bytes(score_bytes.try_into().expect("Invalid byte length for f64"));

        info!(
            "id: {}, text: {}, score: {}",
            handle,
            std::str::from_utf8(column_text.get_not_null_value(i)).unwrap(),
            score
        );
        scored_rows.push((handle, score));
    }
    scored_rows.sort_by(|a, b| b.1.partial_cmp(&a.1).unwrap());
    for item in &scored_rows {
        info!("id: {}, score: {}", item.0, item.1);
    }
    let actual_ordered_handles: Vec<i64> = scored_rows.iter().map(|(handle, _)| *handle).collect();
    let expected_ordered_handles: Vec<i64> = vec![6, 5, 9, 2, 0, 1, 4, 3];
    assert_eq!(
        actual_ordered_handles, expected_ordered_handles,
        "FTS L0 reader results not in expected descending score order.\nExpected: {:?}\nActual: {:?}",
        expected_ordered_handles, actual_ordered_handles
    );
}
