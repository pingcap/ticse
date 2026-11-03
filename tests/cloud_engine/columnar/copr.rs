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
    collections::BTreeMap,
    sync::{Arc, Mutex},
};

use api_version::ApiV2;
use futures::{TryStreamExt, executor::block_on};
use kvengine::{
    GLOBAL_SHARD_END_KEY, dfs,
    dfs::FileType,
    table::{
        columnar::{is_version_column, new_version_column_info},
        schema_file::build_schema_file,
    },
};
use kvproto::coprocessor::KeyRange;
use pd_client::PdClient;
use protobuf::Message;
use test_cloud_server::{
    ServerCluster,
    copr::{build_dag, build_row_key, build_row_val, col_val_datum},
    must_wait,
};
use test_coprocessor::DagChunkSpliter;
use tidb_query_common::storage::{scanner::ScanRescheduleOptions, test_fixture::FixtureStorage};
use tidb_query_datatype::{
    FieldTypeAccessor, FieldTypeFlag,
    codec::{
        Datum,
        batch::LazyBatchColumnVec,
        data_type::ScalarValue,
        table::{encode_common_handle_row_key, encode_row_key},
    },
    expr::{EvalConfig, EvalContext},
};
use tidb_query_executors::{BatchTableScanExecutor, interface::BatchExecutor};
use tikv::coprocessor::REQ_TYPE_DAG;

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
    let mut table_versions = BTreeMap::new();
    for i in (0..total_cnt).step_by(step) {
        let commit_ts = client.put_kv(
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
        table_versions
            .entry(t1)
            .or_insert_with(Vec::new)
            .extend(vec![commit_ts.into_inner(); step]);
    }
    for i in (0..total_cnt).step_by(step) {
        let commit_ts = client.put_kv(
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
        table_versions
            .entry(t2)
            .or_insert_with(Vec::new)
            .extend(vec![commit_ts.into_inner(); step]);
    }

    // Require a real columnar source before checking version projections. An
    // empty row-store fixture below makes accidental executor fallback fail.
    for schema in [&schema_t1, &schema_t2] {
        let mut table_shard = None;
        must_wait(
            || {
                table_shard = kvengine.get_all_shard_id_vers().iter().find_map(|id_ver| {
                    let shard = kvengine.get_shard(id_ver.id).unwrap();
                    shard
                        .get_columnar_table_ids()
                        .contains(&schema.table_id)
                        .then_some(shard)
                });
                table_shard.is_some()
            },
            10,
            || "failed to build columnar source for version projection".to_string(),
        );
        let snap = table_shard.unwrap().new_snap_access();
        let mut key_range = KeyRange::default();
        let prefix = ApiV2::get_txn_keyspace_prefix(keyspace_id);
        let (start, end) = if schema.is_common_handle() {
            (
                encode_common_handle_row_key(schema.table_id, &[]),
                encode_common_handle_row_key(schema.table_id, GLOBAL_SHARD_END_KEY),
            )
        } else {
            (
                encode_row_key(schema.table_id, 0),
                encode_row_key(schema.table_id, i64::MAX),
            )
        };
        key_range.set_start([prefix.as_slice(), &start].concat());
        key_range.set_end([prefix.as_slice(), &end].concat());
        for ids in [vec![-1024], vec![-1024, 3], vec![4, -1024, 3]] {
            let columns = ids
                .iter()
                .map(|&id| {
                    if is_version_column(id) {
                        let mut column = new_version_column_info();
                        column.set_column_id(id);
                        column
                    } else {
                        schema.find_column_by_id(id).unwrap().clone()
                    }
                })
                .collect::<Vec<_>>();
            let mut table_scan = tipb::TableScan::default();
            table_scan.set_table_id(schema.table_id);
            table_scan.set_primary_column_ids(schema.pk_col_ids.clone());
            table_scan.set_columns(columns.clone().into());
            let versions = &table_versions[&schema.table_id];
            let mut executor = BatchTableScanExecutor::<_, ApiV2>::new(
                FixtureStorage::from(Vec::<(Vec<u8>, Vec<u8>)>::new()),
                Arc::new(EvalConfig::default()),
                table_scan,
                vec![key_range.clone()],
                Some(snap.clone()),
                true,
                ScanRescheduleOptions::default(),
            )
            .unwrap();
            let mut offset = 0;
            loop {
                let batch = dfs.get_runtime().block_on(executor.next_batch(32));
                assert_version_projection(&batch.physical_columns, &columns, offset, versions);
                offset += batch.physical_columns.rows_len();
                if batch.is_drained.unwrap().stop() {
                    break;
                }
            }
            assert_eq!(offset, total_cnt);
        }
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
fn test_coprocessor_rejects_malformed_dag_without_killing_store() {
    use codec::number::NumberEncoder;
    use tidb_query_datatype::{
        FieldTypeTp,
        codec::{datum, mysql::Decimal},
    };

    let node_id = alloc_node_id();
    let (cluster, schema, keyspace_id) = super::prepare_columnar_cluster(node_id);
    let engine = cluster.get_kvengine(node_id);
    let mut client = cluster.new_client();
    let ctx = Mutex::new(EvalContext::default());
    client.put_kv(
        0..1000,
        |i| super::gen_row_key(keyspace_id, schema.table_id, i),
        |i| super::gen_row_val(&ctx, i),
    );
    let shard_id = super::wait_columnar_built(&engine, schema.table_id);
    let dfs = cluster.get_dfs().unwrap();
    let query = format!("major_compact=true&columnar=true&region_id={}", shard_id);
    for store in cluster.get_pd_client().get_all_stores(true).unwrap() {
        dfs.get_runtime()
            .block_on(test_cloud_server::util::request_major_compact_on_store(
                &store, &query, false,
            ));
    }
    // Require persisted packs, not only the columnar scanner's row-backed sources.
    must_wait(
        || {
            engine
                .get_shard(shard_id)
                .unwrap()
                .new_snap_access()
                .get_columnar_levels()
                .iter()
                .any(|(file, _)| file.get_table_ids().contains(&schema.table_id))
        },
        10,
        || "failed to build persisted columnar packs".to_owned(),
    );
    let snap = engine.get_shard(shard_id).unwrap().new_snap_access();
    let dag = build_dag(&format!("select c1, c2 from t{}", schema.table_id), &schema);
    let mut range = KeyRange::default();
    range.set_start(super::gen_row_key(keyspace_id, schema.table_id, 0));
    range.set_end(super::gen_row_key(keyspace_id, schema.table_id, 1000));

    // Empty row storage makes a successful scan prove the columnar path ran.
    let mut scan = BatchTableScanExecutor::<_, ApiV2>::new(
        FixtureStorage::from(Vec::<(Vec<u8>, Vec<u8>)>::new()),
        Arc::new(EvalConfig::default()),
        dag.get_executors()[0].get_tbl_scan().clone(),
        vec![range.clone()],
        Some(snap.clone()),
        true,
        ScanRescheduleOptions::default(),
    )
    .unwrap();
    let batch = dfs.get_runtime().block_on(scan.next_batch(32));
    assert!(batch.physical_columns.rows_len() > 0);
    batch.is_drained.unwrap();

    // Forged Enum ordinals and fixed/variable layout mismatches must return
    // errors before infallible physical buffer copies, with regular output.
    for (index, tp) in [
        (0, FieldTypeTp::Enum),
        (0, FieldTypeTp::VarString),
        (1, FieldTypeTp::LongLong),
    ] {
        let mut table_scan = dag.get_executors()[0].get_tbl_scan().clone();
        table_scan.mut_columns()[index].set_tp(tp as i32);
        table_scan.mut_columns()[index].mut_elems().clear();
        let mut scan = BatchTableScanExecutor::<_, ApiV2>::new(
            FixtureStorage::from(Vec::<(Vec<u8>, Vec<u8>)>::new()),
            Arc::new(EvalConfig::default()),
            table_scan,
            vec![range.clone()],
            Some(snap.clone()),
            true,
            ScanRescheduleOptions::default(),
        )
        .unwrap();
        loop {
            let batch = dfs.get_runtime().block_on(scan.next_batch(32));
            batch.physical_columns.assert_columns_equal_length();
            match batch.is_drained {
                Err(_) => break,
                Ok(drained) => assert!(
                    !drained.stop(),
                    "forged {:?} schema unexpectedly succeeded",
                    tp
                ),
            }
        }
    }

    let mut bad_dags = vec![];
    let mut invalid_enum = tipb::Expr::default();
    invalid_enum.set_tp(tipb::ExprType::MysqlEnum);
    invalid_enum
        .mut_field_type()
        .set_tp(FieldTypeTp::Enum as i32);
    invalid_enum.set_val(1u64.to_be_bytes().to_vec());
    let mut invalid_dag = dag.clone();
    let mut projection = tipb::Executor::default();
    projection.set_tp(tipb::ExecType::TypeProjection);
    projection.mut_projection().mut_exprs().push(invalid_enum);
    invalid_dag.mut_executors().push(projection);
    bad_dags.push(invalid_dag);
    for val in (0..8)
        .map(|len| vec![0; len])
        .chain([-1, 2, i64::MAX].map(|offset| {
            let mut value = vec![];
            value.write_i64(offset).unwrap();
            value
        }))
    {
        let mut invalid_dag = dag.clone();
        let scan = invalid_dag.mut_executors()[0].mut_tbl_scan();
        let mut filter =
            super::build_where_expr(scan.get_columns(), scan.get_columns()[0].get_column_id(), 1);
        filter.mut_children()[0].set_val(val);
        scan.mut_pushed_down_filter_conditions().push(filter);
        bad_dags.push(invalid_dag);
    }

    let mut out_of_range_enum = bad_dags[0].clone();
    let expr = &mut out_of_range_enum
        .mut_executors()
        .last_mut()
        .unwrap()
        .mut_projection()
        .mut_exprs()[0];
    expr.mut_field_type().mut_elems().push("first".to_owned());
    expr.set_val(u64::MAX.to_be_bytes().to_vec());
    bad_dags.push(out_of_range_enum);
    for tp in [-1, 12345] {
        let mut invalid_dag = dag.clone();
        invalid_dag.mut_executors()[0].mut_tbl_scan().mut_columns()[0].set_tp(tp);
        bad_dags.push(invalid_dag);
    }
    for len in 0..8 {
        let mut invalid_dag = dag.clone();
        let scan = invalid_dag.mut_executors()[0].mut_tbl_scan();
        let mut filter =
            super::build_where_expr(scan.get_columns(), scan.get_columns()[0].get_column_id(), 1);
        filter.mut_children()[1].set_val(vec![0; len]);
        scan.mut_pushed_down_filter_conditions().push(filter);
        bad_dags.push(invalid_dag);
    }

    // A request can synthesize a missing column with a default. Validate its
    // datum when row-backed or persisted-pack readers are opened.
    let missing_column_id = schema
        .columns
        .iter()
        .map(|col| col.get_column_id())
        .max()
        .unwrap()
        + 1;
    for (precision, default) in [
        (66, Datum::Dec(Decimal::from(1))),
        (9, Datum::Dec(Decimal::from(1))),
        (18, Datum::Bytes(b"bad".to_vec())),
    ] {
        let mut invalid_dag = dag.clone();
        let table_scan = invalid_dag.mut_executors()[0].mut_tbl_scan();
        let column = &mut table_scan.mut_columns()[1];
        column.set_column_id(missing_column_id);
        column.set_tp(FieldTypeTp::LongLong as i32);
        column.set_column_len(precision);
        column
            .set_default_val(datum::encode_value(&mut EvalContext::default(), &[default]).unwrap());
        let error = match BatchTableScanExecutor::<_, ApiV2>::new(
            FixtureStorage::from(Vec::<(Vec<u8>, Vec<u8>)>::new()),
            Arc::new(EvalConfig::default()),
            table_scan.clone(),
            vec![range.clone()],
            Some(snap.clone()),
            true,
            ScanRescheduleOptions::default(),
        ) {
            Err(error) => error,
            Ok(mut scan) => {
                // L2 concat readers open their column readers lazily on seek.
                let batch = dfs.get_runtime().block_on(scan.next_batch(1));
                batch.physical_columns.assert_columns_equal_length();
                assert_eq!(batch.physical_columns.rows_len(), 0);
                batch.is_drained.unwrap_err()
            }
        };
        assert!(
            error.to_string().contains("failed to decode default value"),
            "{}",
            error
        );
        // The RPC loop below sends each request over unary and streaming gRPC,
        // followed by a successful query on the same store.
        bad_dags.push(invalid_dag);
    }

    // Short ends decline columnar scanning and reach the row scanner's range
    // validation. Columnar-only predicates must reject the range explicitly.
    for len in 0..4 {
        let mut short_range = range.clone();
        short_range.set_end(range.get_start()[..len].to_vec());
        let table_scan = dag.get_executors()[0].get_tbl_scan().clone();
        let new_scan = |table_scan| {
            BatchTableScanExecutor::<_, ApiV2>::new(
                FixtureStorage::from(Vec::<(Vec<u8>, Vec<u8>)>::new()),
                Arc::new(EvalConfig::default()),
                table_scan,
                vec![short_range.clone()],
                Some(snap.clone()),
                true,
                ScanRescheduleOptions::default(),
            )
        };
        let error = new_scan(table_scan.clone())
            .err()
            .expect("row scanning must reject malformed table keys");
        assert!(error.to_string().contains("bad format key"), "{}", error);
        let mut filtered_scan = table_scan;
        let filter = super::build_where_expr(
            filtered_scan.get_columns(),
            filtered_scan.get_columns()[0].get_column_id(),
            1,
        );
        filtered_scan
            .mut_pushed_down_filter_conditions()
            .push(filter);
        new_scan(filtered_scan)
            .err()
            .expect("columnar-only range must fail");
    }

    // Exercise unary and streaming RPCs, then query the same store successfully.
    let mut req = kvproto::coprocessor::Request::default();
    req.set_tp(REQ_TYPE_DAG);
    req.set_start_ts(client.get_ts().into_inner());
    req.mut_ranges().push(range);
    for invalid_dag in bad_dags {
        req.set_data(invalid_dag.write_to_bytes().unwrap());
        let response = client.simple_cop_request(req.clone());
        let mut select = tipb::SelectResponse::default();
        select.merge_from_bytes(response.get_data()).unwrap();
        assert!(
            !response.get_other_error().is_empty() || select.has_error(),
            "{:?}",
            response
        );
        let region = client.get_region_by_key(&req.get_ranges()[0].start);
        let rpc_ctx = client
            .new_rpc_ctx(region.id, &req.get_ranges()[0].start)
            .unwrap();
        let kv_client = client.get_kv_client(rpc_ctx.get_peer().get_store_id());
        req.set_context(rpc_ctx);
        let responses: Vec<kvproto::coprocessor::Response> =
            block_on(kv_client.coprocessor_stream(&req).unwrap().try_collect()).unwrap();
        assert!(!responses.is_empty());
        assert!(responses.iter().any(|response| {
            let mut stream = tipb::StreamResponse::default();
            stream.merge_from_bytes(response.get_data()).unwrap();
            !response.get_other_error().is_empty() || stream.has_error()
        }));

        req.set_data(dag.write_to_bytes().unwrap());
        let responses: Vec<kvproto::coprocessor::Response> =
            block_on(kv_client.coprocessor_stream(&req).unwrap().try_collect()).unwrap();
        assert!(!responses.is_empty());
        for response in responses {
            assert!(response.get_other_error().is_empty(), "{:?}", response);
            assert!(!response.has_region_error(), "{:?}", response);
            let mut stream = tipb::StreamResponse::default();
            stream.merge_from_bytes(response.get_data()).unwrap();
            assert!(!stream.has_error(), "{:?}", stream);
            assert!(!stream.get_data().is_empty());
        }
        let response = client.simple_cop_request(req.clone());
        assert!(response.get_other_error().is_empty(), "{:?}", response);
        assert!(!response.has_region_error(), "{:?}", response);
        let mut select = tipb::SelectResponse::default();
        select.merge_from_bytes(response.get_data()).unwrap();
        assert!(!select.has_error(), "{:?}", select);
        assert!(!select.get_chunks().is_empty());
    }
    for (expr_type, field_type) in [
        (tipb::ExprType::MysqlEnum, FieldTypeTp::Enum),
        (tipb::ExprType::MysqlBit, FieldTypeTp::Bit),
    ] {
        let mut valid_dag = dag.clone();
        let mut expr = tipb::Expr::default();
        expr.set_tp(expr_type);
        expr.mut_field_type().set_tp(field_type as i32);
        expr.mut_field_type().mut_elems().push("first".to_owned());
        expr.set_val(1u64.to_be_bytes().to_vec());
        let mut projection = tipb::Executor::default();
        projection.set_tp(tipb::ExecType::TypeProjection);
        projection.mut_projection().mut_exprs().push(expr);
        valid_dag.mut_executors().push(projection);
        valid_dag.set_output_offsets(vec![0]);
        req.set_data(valid_dag.write_to_bytes().unwrap());
        let response = client.simple_cop_request(req.clone());
        assert!(response.get_other_error().is_empty(), "{:?}", response);
        assert!(!response.has_region_error(), "{:?}", response);
        let mut select = tipb::SelectResponse::default();
        select.merge_from_bytes(response.get_data()).unwrap();
        assert!(!select.has_error(), "{:?}", select);
        assert_eq!(
            DagChunkSpliter::new(select.take_chunks().into(), 1).count(),
            1000
        );
    }
}

// Validate dedicated versions and ordinary columns together so a shifted offset
// cannot pass merely by returning the expected row count.
fn assert_version_projection(
    batch: &LazyBatchColumnVec,
    columns: &[tipb::ColumnInfo],
    offset: usize,
    versions: &[u64],
) {
    for (column_index, column) in columns.iter().enumerate() {
        for row in 0..batch.rows_len() {
            let index = offset + row;
            let expected = if is_version_column(column.get_column_id()) {
                ScalarValue::Int(Some(versions[index] as i64))
            } else {
                match col_val_datum(column, index) {
                    Datum::I64(value) => ScalarValue::Int(
                        (!index.is_multiple_of(5)
                            || column.flag().contains(FieldTypeFlag::NOT_NULL))
                        .then_some(value),
                    ),
                    Datum::Bytes(value) => ScalarValue::Bytes(
                        (!index.is_multiple_of(5)
                            || column.flag().contains(FieldTypeFlag::NOT_NULL))
                        .then_some(value),
                    ),
                    value => panic!("unexpected projection value: {:?}", value),
                }
            };
            assert_eq!(
                batch[column_index].decoded().get_scalar_ref(row).to_owned(),
                expected
            );
        }
    }
}
