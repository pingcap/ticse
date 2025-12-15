// Copyright 2025 TiKV Project Authors. Licensed under Apache-2.0.

use std::{convert::TryInto, sync::Mutex, time::Duration};

use clara_fts::test_util::{make_scored_query, make_unscored_query, PlainFtsQueryInfo};
use futures::executor::block_on;
use kvengine::{
    dfs,
    dfs::FileType,
    table::{
        columnar::Block,
        fts::{test_util::SchemaBuilder, IntPk, VIRTUAL_SCORE_COLUMN_ID},
        schema_file::build_schema_file,
    },
};
use kvenginepb::fts::FullTextIndexDef;
use pd_client::PdClient;
use test_cloud_server::{must_wait, oss::prepare_dfs, ServerCluster};
use tidb_query_datatype::{
    codec::row::v2::encoder_for_test::{Column, RowEncoder},
    expr::EvalContext,
    FieldTypeTp,
};
use tikv_util::codec::bytes::encode_bytes;

use crate::{
    alloc_node_id,
    columnar::{create_keyspace_and_split_tables, gen_row_key, send_schema_file_request},
};

fn encode_fts_row_val(ctx: &Mutex<EvalContext>, col1: i64, text: &str) -> Vec<u8> {
    let mut row_val = vec![];
    let cols = vec![
        Column::new(1, Some(col1)),
        Column::new(2, Some(text.as_bytes().to_vec())),
    ];
    let mut guard = ctx.lock().unwrap();
    row_val.write_row(&mut guard, cols).unwrap();
    row_val
}

#[test]
fn test_fts_indexed_and_unindexed_mvcc_end_to_end_scored_and_unscored() {
    test_util::init_log_for_test();

    let node_id = alloc_node_id();
    let (_temp_dir, mut oss, dfs_config) =
        prepare_dfs("test_fts_indexed_and_unindexed_mvcc_end_to_end");
    let mut cluster = ServerCluster::new(vec![node_id], |_, conf| {
        conf.kvengine
            .columnar_table_build_options
            .max_columnar_table_size = 1024;
        conf.kvengine
            .columnar_table_build_options
            .pack_max_row_count = 9;
        conf.kvengine.build_columnar = true;
        conf.kvengine.read_columnar = true;
        conf.kvengine.build_fts_index = true;
        // Keep thresholds small so compaction triggers quickly in tests.
        conf.kvengine.fts_build_options.max_l0_files = 1;
        conf.kvengine.fts_build_options.min_l2_lp_size = tikv_util::config::ReadableSize::kb(0);
        conf.dfs = dfs_config.clone();
    });

    let dfs = cluster.get_dfs().unwrap();
    let (keyspace_id, table_ids) = dfs
        .get_runtime()
        .block_on(create_keyspace_and_split_tables(&mut cluster));
    let table_id = table_ids[1];
    let index_id = 1i64;
    let text_col_id = 2i64;

    let table_schema = SchemaBuilder::<IntPk>::new(table_id)
        .column(1, FieldTypeTp::LongLong)
        .column(text_col_id, FieldTypeTp::String)
        .fts_index(FullTextIndexDef {
            index_id,
            col_id: text_col_id,
            parser_type: "STANDARD_V1".to_string(),
            ..Default::default()
        })
        .schema();

    let schema_version = 10;
    let schema_file_data =
        build_schema_file(keyspace_id, schema_version, vec![table_schema.clone()], 0);
    let schema_file_id = 100;
    let opts = dfs::Options::default().with_type(FileType::Schema);
    dfs.get_runtime()
        .block_on(dfs.create(schema_file_id, schema_file_data.into(), opts))
        .unwrap();
    let status_addr = cluster.status_addr(node_id);

    let pd_client = cluster.get_pd_client();
    let region = pd_client
        .get_region(&encode_bytes(&gen_row_key(keyspace_id, table_id, 0)))
        .unwrap();
    let shard_id = region.id;

    let kvengine = cluster.get_kvengine(node_id);
    must_wait(
        || {
            dfs.get_runtime().block_on(send_schema_file_request(
                &status_addr,
                keyspace_id,
                schema_file_id,
            ));
            let Some(shard) = kvengine.get_shard(shard_id) else {
                return false;
            };
            shard.get_schema_file().is_some()
        },
        10,
        || "failed to sync schema file".to_string(),
    );

    let mut client = cluster.new_client();
    let eval_ctx = Mutex::new(EvalContext::default());

    // ======================================================
    // Stage 1: insert rows and flush to build a real FTS index
    // ======================================================
    // Query term: "alpha"
    // Visible at ts_before: 1, 2, 4
    // Visible at ts_after: 4 (updated), 6 (new)
    client.put_kv(
        1..6,
        |i: usize| gen_row_key(keyspace_id, table_id, i),
        |i| match i {
            1 => encode_fts_row_val(&eval_ctx, 101, "alpha alpha"),
            2 => encode_fts_row_val(&eval_ctx, 102, "alpha beta"),
            3 => encode_fts_row_val(&eval_ctx, 103, "beta"),
            4 => encode_fts_row_val(&eval_ctx, 104, "alpha"),
            5 => encode_fts_row_val(&eval_ctx, 105, "gamma"),
            _ => unreachable!(),
        },
    );

    cluster.flush_memtable(shard_id).unwrap();
    assert!(
        cluster.wait_for_memtable_flushed(shard_id, Duration::from_secs(10)),
        "memtable flush timeout"
    );

    must_wait(
        || {
            let Some(shard) = kvengine.get_shard(shard_id) else {
                return false;
            };
            shard.get_columnar_table_ids().contains(&table_id)
        },
        10,
        || "failed to build columnar files".to_string(),
    );

    must_wait(
        || {
            let Some(shard) = kvengine.get_shard(shard_id) else {
                return false;
            };
            !shard.get_all_fts_files().is_empty()
        },
        20,
        || "failed to build FTS index files".to_string(),
    );

    let ts_before = client.get_ts().into_inner();

    // ============================================================
    // Stage 2: insert/update/delete WITHOUT flushing (unindexed part)
    // ============================================================
    client.put_kv(
        vec![2usize, 4usize, 6usize],
        |i: usize| gen_row_key(keyspace_id, table_id, i),
        |i| match i {
            // Indexed hit at pk=2 becomes non-matching in the unindexed part.
            2 => encode_fts_row_val(&eval_ctx, 202, "beta"),
            // Indexed hit at pk=4 stays matching but changes content.
            4 => encode_fts_row_val(&eval_ctx, 404, "alpha updated"),
            // New unindexed row.
            6 => encode_fts_row_val(&eval_ctx, 106, "alpha new"),
            _ => unreachable!(),
        },
    );
    client.del_kv(1..2, |i: usize| gen_row_key(keyspace_id, table_id, i));

    let shard_stats = kvengine.get_shard_stat(shard_id);
    assert!(
        !shard_stats.mem_table_is_empty(),
        "expected unflushed memtable (unindexed part), got empty memtable: {:?}",
        shard_stats
    );

    let ts_after = client.get_ts().into_inner();

    // ============================================================
    // Query helpers
    // ============================================================
    let read_scored = |read_ts: u64| -> Vec<(i64, i64, String, f64)> {
        let shard = kvengine.get_shard(shard_id).unwrap();
        let snap = shard.new_snap_access();
        let query = make_scored_query(&PlainFtsQueryInfo {
            query: "alpha".to_string(),
            top_k: 10,
            column_id: text_col_id,
            index_id,
            ..Default::default()
        });
        assert_eq!(
            query.info().get_query_type(),
            tipb::FtsQueryType::FtsQueryTypeWithScore
        );
        assert_eq!(query.info().get_columns().len(), 1);
        assert_eq!(query.info().get_columns()[0].get_column_id(), text_col_id);
        assert_eq!(
            query.info().get_columns()[0].get_tp(),
            FieldTypeTp::String as i32
        );
        assert!(
            query
                .info()
                .get_columns()
                .iter()
                .all(|c| c.get_column_id() != VIRTUAL_SCORE_COLUMN_ID),
            "score column is in output schema, not FtsQueryInfo"
        );

        let schema = SchemaBuilder::<IntPk>::new(table_id)
            .column(1, FieldTypeTp::LongLong)
            .column(text_col_id, FieldTypeTp::String)
            .fts_score_column(false)
            .schema();
        kvengine::table::fts::validate_schema(&schema, &query).unwrap();

        let mut reader = snap
            .new_fts_reader(table_id, query, schema, read_ts, None, None)
            .unwrap();
        block_on(async {
            reader.set_int_handle_range(0, Some(10)).await.unwrap();
            let mut rows = Vec::new();
            let schema = reader.get_schema().clone();
            let mut block = Block::new(&schema);
            loop {
                block.reset();
                let read = reader.read_block(&mut block, 1024).await.unwrap();
                if read == 0 {
                    break;
                }
                let cols = block.get_columns();
                assert_eq!(cols.len(), 3);
                for row in 0..read {
                    let handle = block.get_handle_buf().get_int_handle_value(row);
                    let col1 =
                        i64::from_le_bytes(cols[0].get_not_null_value(row).try_into().unwrap());
                    let text = std::str::from_utf8(cols[1].get_not_null_value(row))
                        .unwrap()
                        .to_string();
                    let score =
                        f64::from_le_bytes(cols[2].get_not_null_value(row).try_into().unwrap());
                    rows.push((handle, col1, text, score));
                }
            }
            rows.sort_by_key(|(h, ..)| *h);
            rows
        })
    };

    let read_noscore = |read_ts: u64| -> Vec<(i64, i64, String)> {
        let shard = kvengine.get_shard(shard_id).unwrap();
        let snap = shard.new_snap_access();
        let query = make_unscored_query(&PlainFtsQueryInfo {
            query: "alpha".to_string(),
            top_k: 0,
            column_id: text_col_id,
            index_id,
            ..Default::default()
        });
        assert_eq!(
            query.info().get_query_type(),
            tipb::FtsQueryType::FtsQueryTypeNoScore
        );
        assert!(
            query
                .info()
                .get_columns()
                .iter()
                .all(|c| c.get_column_id() != VIRTUAL_SCORE_COLUMN_ID),
            "unscored query schema must not contain score column"
        );

        let schema = SchemaBuilder::<IntPk>::new(table_id)
            .column(1, FieldTypeTp::LongLong)
            .column(text_col_id, FieldTypeTp::String)
            .schema();
        kvengine::table::fts::validate_schema(&schema, &query).unwrap();

        let mut reader = snap
            .new_fts_reader(table_id, query, schema, read_ts, None, None)
            .unwrap();
        block_on(async {
            reader.set_int_handle_range(0, Some(10)).await.unwrap();
            let mut rows = Vec::new();
            let schema = reader.get_schema().clone();
            let mut block = Block::new(&schema);
            loop {
                block.reset();
                let read = reader.read_block(&mut block, 1024).await.unwrap();
                if read == 0 {
                    break;
                }
                let cols = block.get_columns();
                assert_eq!(cols.len(), 2);
                for row in 0..read {
                    let handle = block.get_handle_buf().get_int_handle_value(row);
                    let col1 =
                        i64::from_le_bytes(cols[0].get_not_null_value(row).try_into().unwrap());
                    let text = std::str::from_utf8(cols[1].get_not_null_value(row))
                        .unwrap()
                        .to_string();
                    rows.push((handle, col1, text));
                }
            }
            rows.sort_by_key(|(h, ..)| *h);
            rows
        })
    };

    // ============================================================
    // Scored query
    // ============================================================
    let scored_before = read_scored(ts_before);
    assert_eq!(
        scored_before.iter().map(|(h, ..)| *h).collect::<Vec<_>>(),
        vec![1, 2, 4]
    );
    assert_eq!(scored_before[0].1, 101);
    assert_eq!(scored_before[0].2.as_str(), "alpha alpha");
    assert_eq!(scored_before[1].1, 102);
    assert_eq!(scored_before[1].2.as_str(), "alpha beta");
    assert_eq!(scored_before[2].1, 104);
    assert_eq!(scored_before[2].2.as_str(), "alpha");
    assert!(scored_before.iter().all(|(_, _, _, s)| *s > 0.0));

    let scored_after = read_scored(ts_after);
    assert_eq!(
        scored_after.iter().map(|(h, ..)| *h).collect::<Vec<_>>(),
        vec![4, 6]
    );
    assert_eq!(scored_after[0].1, 404);
    assert_eq!(scored_after[0].2.as_str(), "alpha updated");
    assert_eq!(scored_after[1].1, 106);
    assert_eq!(scored_after[1].2.as_str(), "alpha new");
    assert!(scored_after.iter().all(|(_, _, _, s)| *s > 0.0));

    // ============================================================
    // Unscored query
    // ============================================================
    let noscore_before = read_noscore(ts_before);
    assert_eq!(
        noscore_before.iter().map(|(h, ..)| *h).collect::<Vec<_>>(),
        vec![1, 2, 4]
    );
    assert_eq!(noscore_before[0].1, 101);
    assert_eq!(noscore_before[0].2.as_str(), "alpha alpha");
    assert_eq!(noscore_before[1].1, 102);
    assert_eq!(noscore_before[1].2.as_str(), "alpha beta");
    assert_eq!(noscore_before[2].1, 104);
    assert_eq!(noscore_before[2].2.as_str(), "alpha");

    let noscore_after = read_noscore(ts_after);
    assert_eq!(
        noscore_after.iter().map(|(h, ..)| *h).collect::<Vec<_>>(),
        vec![4, 6]
    );
    assert_eq!(noscore_after[0].1, 404);
    assert_eq!(noscore_after[0].2.as_str(), "alpha updated");
    assert_eq!(noscore_after[1].1, 106);
    assert_eq!(noscore_after[1].2.as_str(), "alpha new");

    cluster.stop();
    oss.shutdown();
}
