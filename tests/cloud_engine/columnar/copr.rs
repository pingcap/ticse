// Copyright 2024 PingCAP, Inc.

use std::sync::Mutex;

use api_version::ApiV2;
use kvengine::{
    GLOBAL_SHARD_END_KEY, dfs,
    dfs::FileType,
    table::{
        columnar::{new_int_handle_column_info, new_version_column_info},
        schema_file::{Schema, SchemaBuf, build_schema_file},
    },
};
use kvproto::coprocessor::KeyRange;
use protobuf::Message;
use test_cloud_server::{
    ServerCluster,
    copr::{build_dag, build_row_key, build_row_val, col_val_datum},
    must_wait,
};
use test_coprocessor::DagChunkSpliter;
use tidb_query_datatype::{
    FieldTypeAccessor, FieldTypeFlag, FieldTypeTp,
    codec::{
        Datum,
        mysql::{Time, TimeType},
        row::v2::encoder_for_test::{Column, RowEncoder},
        table::{encode_common_handle_row_key, encode_row_key},
    },
    expr::EvalContext,
};
use tikv::coprocessor::REQ_TYPE_DAG;
use tipb::{ColumnInfo, ExecType, Executor, ScalarFuncSig};
use tipb_helper::ExprDefBuilder;

use crate::{
    alloc_node_id,
    columnar::{create_keyspace_and_split_tables, send_schema_file_request},
};

#[test]
fn test_coprocessor() {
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
    let t1 = table_ids[0];
    let ddl_t1 = format!(
        "create table t{} (c1 int, c2 varchar, c3 int, c4 varchar, pk(c1))",
        t1
    );
    let t2 = table_ids[1];
    let ddl_t2 = format!(
        "create table t{} (c1 int, c2 varchar, c3 int, c4 varchar, c5 float, pk(c3, c2))",
        t2
    );
    let schema_t1 = test_cloud_server::copr::build_schema(&ddl_t1);
    let schema_t2 = test_cloud_server::copr::build_schema(&ddl_t2);
    let schemas = vec![schema_t1.clone(), schema_t2.clone()];
    let schema_file_data = build_schema_file(keyspace_id, 10, schemas, 0);
    let schema_file_id = 100;
    let opts = dfs::Options::default().with_type(FileType::Schema);
    dfs.get_runtime()
        .block_on(dfs.create(schema_file_id, schema_file_data.into(), opts))
        .unwrap();
    let status_addr = cluster.status_addr(node_id);

    let kvengine = cluster.get_kvengine(node_id);
    let all_ids_vers = kvengine.get_all_shard_id_vers();
    assert_eq!(all_ids_vers.len(), 8);
    must_wait(
        || {
            dfs.get_runtime().block_on(send_schema_file_request(
                &status_addr,
                keyspace_id,
                schema_file_id,
            ));
            let mut shard_with_schema_file_count = 0;
            for &id_ver in &all_ids_vers {
                let shard = kvengine.get_shard(id_ver.id).unwrap();
                if shard.get_schema_file().is_some() {
                    shard_with_schema_file_count += 1;
                }
            }
            shard_with_schema_file_count == 2
        },
        10,
        || "failed to wait schema file".to_string(),
    );
    let mut client = cluster.new_client();
    let ctx = Mutex::new(EvalContext::default());
    let step = 200;
    let total_cnt = 1000;
    for i in (0..total_cnt).step_by(step) {
        client.put_kv(
            i..i + step,
            |i: usize| {
                let mut guard = ctx.lock().unwrap();
                build_row_key(keyspace_id, &schema_t1, &mut guard, i)
            },
            |i| {
                let mut guard = ctx.lock().unwrap();
                build_row_val(&schema_t1, &mut guard, i)
            },
        );
    }
    for i in (0..total_cnt).step_by(step) {
        client.put_kv(
            i..i + step,
            |i: usize| {
                let mut guard = ctx.lock().unwrap();
                build_row_key(keyspace_id, &schema_t2, &mut guard, i)
            },
            |i| {
                let mut guard = ctx.lock().unwrap();
                build_row_val(&schema_t2, &mut guard, i)
            },
        );
    }
    let statements = vec![
        (
            format!("select c1, c2, c3, c4 from t{t1}"),
            schema_t1.clone(),
        ),
        (format!("select c3, c2 from t{t1}"), schema_t1.clone()),
        (format!("select c3, c4 from t{t2}"), schema_t2.clone()),
        (format!("select c2, c1 from t{t2}"), schema_t2.clone()),
        (format!("select c5 from t{t2}"), schema_t2.clone()),
    ];
    for (stmt, schema) in statements {
        let dag = build_dag(&stmt, &schema);
        let tbl_id = schema.table_id;
        let dag_columns = dag
            .get_executors()
            .first()
            .unwrap()
            .get_tbl_scan()
            .get_columns()
            .to_vec();
        let mut req = kvproto::coprocessor::Request::new();
        req.set_tp(REQ_TYPE_DAG);
        let ts = client.get_ts().into_inner();
        req.set_start_ts(ts);
        req.set_data(dag.write_to_bytes().unwrap());
        let mut start_key = ApiV2::get_txn_keyspace_prefix(keyspace_id);
        let mut end_key = ApiV2::get_txn_keyspace_prefix(keyspace_id);
        let mut key_range = KeyRange::new();
        if schema.is_common_handle() {
            start_key.extend_from_slice(&encode_common_handle_row_key(tbl_id, &[]));
            end_key.extend_from_slice(&encode_common_handle_row_key(tbl_id, GLOBAL_SHARD_END_KEY));
        } else {
            start_key.extend_from_slice(&encode_row_key(tbl_id, 0));
            end_key.extend_from_slice(&encode_row_key(tbl_id, i64::MAX));
        }
        key_range.set_start(start_key);
        key_range.set_end(end_key);
        req.set_ranges(vec![key_range.clone()].into());
        let cop_resp = client.simple_cop_request(req.clone());
        let mut resp = tipb::SelectResponse::default();
        resp.merge_from_bytes(cop_resp.get_data()).unwrap();
        let chunk_splitter = DagChunkSpliter::new(resp.take_chunks().into(), dag_columns.len());
        let mut count = 0;
        for (row_i, row) in chunk_splitter.enumerate() {
            for (col_i, col_info) in dag_columns.iter().enumerate() {
                if row_i % 5 == 0 && !col_info.flag().contains(FieldTypeFlag::NOT_NULL) {
                    assert_eq!(row[col_i], Datum::Null);
                } else {
                    assert_eq!(
                        row[col_i],
                        col_val_datum(col_info, row_i),
                        "row_i: {}, col_id: {}",
                        row_i,
                        col_info.get_column_id()
                    );
                }
            }
            count += 1;
        }
        assert_eq!(count, total_cnt);

        // Enable paging
        req.set_paging_size(32);
        let mut count = 0;
        let mut paging_count = 0;
        loop {
            let cop_resp = client.simple_cop_request(req.clone());
            let mut resp = tipb::SelectResponse::default();
            resp.merge_from_bytes(cop_resp.get_data()).unwrap();
            let chunk_splitter = DagChunkSpliter::new(resp.take_chunks().into(), dag_columns.len());
            for (row_i, row) in chunk_splitter.enumerate() {
                let row_i = row_i + paging_count * 32;
                for (col_i, col_info) in dag_columns.iter().enumerate() {
                    if row_i % 5 == 0 && !col_info.flag().contains(FieldTypeFlag::NOT_NULL) {
                        assert_eq!(row[col_i], Datum::Null);
                    } else {
                        assert_eq!(
                            row[col_i],
                            col_val_datum(col_info, row_i),
                            "row_i: {}, col_id: {}",
                            row_i,
                            col_info.get_column_id()
                        );
                    }
                }
                count += 1;
            }
            paging_count += 1;
            let scanned_range = cop_resp.get_range();
            if scanned_range.get_end().is_empty() && scanned_range.get_start().is_empty() {
                break;
            }
            key_range.set_start(scanned_range.get_end().to_vec());
            req.set_ranges(vec![key_range.clone()].into());
        }
        assert_eq!(count, total_cnt);
    }
}

#[test]
fn test_columnar_timestamp_respects_request_timezone() {
    let node_id = alloc_node_id();
    let mut cluster = ServerCluster::new(vec![node_id], |_, conf| {
        conf.kvengine.build_columnar = true;
        conf.kvengine.read_columnar = true;
    });
    let dfs = cluster.get_dfs().unwrap();
    let (keyspace_id, table_ids) = dfs
        .get_runtime()
        .block_on(create_keyspace_and_split_tables(&mut cluster));
    let table_id = table_ids[0];
    let mut handle = new_int_handle_column_info();
    handle.set_column_id(1);
    handle.set_pk_handle(true);
    let columns = [FieldTypeTp::Timestamp, FieldTypeTp::DateTime]
        .iter()
        .copied()
        .enumerate()
        .map(|(i, tp)| {
            let mut column = ColumnInfo::default();
            column.set_column_id(i as i64 + 2);
            column.set_tp(tp as i32);
            column.set_decimal(6);
            column
        })
        .collect();
    let schema: Schema = SchemaBuf::new(
        table_id,
        handle,
        new_version_column_info(),
        columns,
        vec![1],
        3,
        vec![],
        vec![],
        Default::default(),
        None,
    )
    .into();

    // Encode known UTC instants, a matching DATETIME, and NULL before building
    // columnar files. Fractional seconds must survive both read paths.
    let mut ctx = EvalContext::default();
    let times = ["2026-08-24 01:09:37.123456", "2026-08-24 01:09:38.123456"];
    let mut values = Vec::new();
    let mut expected = Vec::new();
    for i in 0..3 {
        let timestamp = times
            .get(i)
            .map(|s| Time::parse_timestamp(&mut ctx, s, 6, false).unwrap());
        let datetime = times
            .get(i)
            .map(|s| Time::parse_datetime(&mut ctx, s, 6, false).unwrap());
        let mut value = vec![];
        value
            .write_row(
                &mut ctx,
                vec![Column::new(2, timestamp), Column::new(3, datetime)],
            )
            .unwrap();
        values.push(value);
        expected.push(vec![
            Datum::I64(i as i64),
            timestamp
                .map(|t| Datum::U64(t.to_packed_u64(&mut ctx).unwrap()))
                .unwrap_or(Datum::Null),
            datetime
                .map(|t| Datum::U64(t.to_packed_u64(&mut ctx).unwrap()))
                .unwrap_or(Datum::Null),
        ]);
    }
    let row_key = |i| {
        let mut key = ApiV2::get_txn_keyspace_prefix(keyspace_id);
        key.extend_from_slice(&encode_row_key(table_id, i));
        key
    };
    let mut client = cluster.new_client();
    client.put_kv(0..3, |i| row_key(i as i64), |i| values[i].clone());
    let region = client.get_region_by_key(&row_key(0));
    let schema_file_id = 100;
    let schema_data = build_schema_file(keyspace_id, 10, vec![schema.clone()], 0);
    dfs.get_runtime()
        .block_on(dfs.create(
            schema_file_id,
            schema_data.into(),
            dfs::Options::default().with_type(FileType::Schema),
        ))
        .unwrap();
    let status_addr = cluster.status_addr(node_id);
    let engine = cluster.get_kvengine(node_id);
    must_wait(
        || {
            dfs.get_runtime().block_on(send_schema_file_request(
                &status_addr,
                keyspace_id,
                schema_file_id,
            ));
            engine
                .get_shard(region.id)
                .unwrap()
                .get_columnar_table_ids()
                .contains(&table_id)
        },
        10,
        || "timestamp table did not become available for columnar reads".to_string(),
    );

    let range = |start, end| {
        let mut range = KeyRange::default();
        range.set_start(row_key(start));
        range.set_end(row_key(end));
        range
    };
    let read_ts = client.get_ts().into_inner();
    for (tz_name, tz_offset) in [
        ("", 0),
        ("", 8 * 3600),
        ("", 5 * 3600 + 1800),
        ("", -7 * 3600),
        ("Asia/Shanghai", 0),
    ] {
        for (predicate, expected_rows) in [
            (None, expected.clone()),
            (Some(ScalarFuncSig::EqTime), expected[..1].to_vec()),
            (Some(ScalarFuncSig::GeTime), expected[..2].to_vec()),
        ] {
            let mut dag = build_dag(&format!("select c1, c2, c3 from t{table_id}"), &schema);
            dag.set_time_zone_name(tz_name.to_string());
            dag.set_time_zone_offset(tz_offset);
            if let Some(sig) = predicate {
                let mut constant =
                    ExprDefBuilder::constant_time(expected[0][1].u64(), TimeType::Timestamp)
                        .build();
                constant.mut_field_type().set_decimal(6);
                let mut timestamp_type = tipb::FieldType::from(FieldTypeTp::Timestamp);
                timestamp_type.set_decimal(6);
                let condition = ExprDefBuilder::scalar_func(sig, FieldTypeTp::LongLong)
                    .push_child(ExprDefBuilder::column_ref(1, timestamp_type))
                    .push_child(constant)
                    .build();
                let mut selection = Executor::default();
                selection.set_tp(ExecType::TypeSelection);
                selection.mut_selection().mut_conditions().push(condition);
                dag.mut_executors().push(selection);
            }

            // One range uses columnar; two adjacent ranges in this same request
            // force the independent row scanner without changing the snapshot.
            for ranges in [vec![range(0, 1), range(1, 3)], vec![range(0, 3)]] {
                let range_count = ranges.len();
                let mut request = kvproto::coprocessor::Request::default();
                request.set_tp(REQ_TYPE_DAG);
                request.set_start_ts(read_ts);
                request.set_ranges(ranges.into());
                request.set_data(dag.write_to_bytes().unwrap());
                let response = client.simple_cop_request(request);
                assert!(!response.has_region_error(), "{:?}", response);
                assert!(response.get_other_error().is_empty(), "{:?}", response);
                let mut result = tipb::SelectResponse::default();
                result.merge_from_bytes(response.get_data()).unwrap();
                assert!(!result.has_error(), "{:?}", result);
                let rows: Vec<_> = DagChunkSpliter::new(result.take_chunks().into(), 3).collect();
                assert_eq!(
                    rows, expected_rows,
                    "timezone={tz_name}/{tz_offset}, predicate={predicate:?}, ranges={range_count}"
                );
            }
        }
    }
}
