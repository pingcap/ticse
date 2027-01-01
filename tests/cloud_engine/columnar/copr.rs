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
use kvengine::{
    GLOBAL_SHARD_END_KEY, dfs,
    dfs::FileType,
    table::{
        columnar::{is_version_column, new_version_column_info},
        schema_file::build_schema_file,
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
use tidb_query_common::storage::{scanner::ScanRescheduleOptions, test_fixture::FixtureStorage};
use tidb_query_datatype::{
    FieldTypeAccessor, FieldTypeFlag, FieldTypeTp,
    codec::{
        Datum,
        batch::LazyBatchColumnVec,
        data_type::ScalarValue,
        table::{decode_common_handle, encode_common_handle_row_key, encode_row_key},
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
        conf.server.cop_max_resp_size = tikv_util::config::ReadableSize(1);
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

        let build_executor = |columns: Vec<tipb::ColumnInfo>| {
            let mut table_scan = tipb::TableScan::default();
            table_scan.set_table_id(schema.table_id);
            table_scan.set_primary_column_ids(schema.pk_col_ids.clone());
            table_scan.set_columns(columns.into());
            BatchTableScanExecutor::<_, ApiV2>::new(
                FixtureStorage::from(Vec::<(Vec<u8>, Vec<u8>)>::new()),
                Arc::new(EvalConfig::default()),
                table_scan,
                vec![key_range.clone()],
                Some(snap.clone()),
                true,
                ScanRescheduleOptions::default(),
            )
        };
        let assert_projection_error = |columns, expected: &str| {
            let Err(error) = build_executor(columns) else {
                panic!("expected projection error containing {}", expected);
            };
            assert!(
                error.to_string().contains(expected),
                "unexpected error: {}",
                error
            );
        };

        // The integer PK has a positive ID but occupies the handle buffer.
        let mut handle = schema.handle_column.clone();
        if !schema.is_common_handle() {
            assert!(handle.get_column_id() > 0 && handle.get_pk_handle());
            let mut unmarked = handle.clone();
            unmarked.set_pk_handle(false);
            assert_projection_error(vec![unmarked], "Missing pk_handle");
        }

        // Reject mismatched vectors at construction, but accept different SQL
        // types that use the same integer or byte representation.
        let (compatible, incompatible) = if schema.is_common_handle() {
            (FieldTypeTp::Blob, FieldTypeTp::LongLong)
        } else {
            (FieldTypeTp::Long, FieldTypeTp::VarChar)
        };
        handle.set_tp(incompatible as i32);
        assert_projection_error(vec![handle.clone()], "Columnar projection");
        handle.set_tp(compatible as i32);
        let mut version = new_version_column_info();
        version.set_tp(FieldTypeTp::VarChar as i32);
        assert_projection_error(vec![handle.clone(), version.clone()], "column -1024");
        version.set_tp(FieldTypeTp::Long as i32);
        let mut executor = build_executor(vec![handle, version]).unwrap();
        let batch = dfs.get_runtime().block_on(executor.next_batch(1));
        batch.is_drained.unwrap();
        let columns = batch.physical_columns;
        assert_eq!(columns.rows_len(), 1);
        let expected_handle = if schema.is_common_handle() {
            let key = build_row_key(keyspace_id, schema, &mut ctx.lock().unwrap(), 0);
            let handle = decode_common_handle(&key[prefix.len()..]).unwrap();
            ScalarValue::Bytes(Some(handle.to_vec()))
        } else {
            ScalarValue::Int(Some(0))
        };
        assert_eq!(
            columns[0].decoded().get_scalar_ref(0).to_owned(),
            expected_handle
        );
        let versions = &table_versions[&schema.table_id];
        assert_eq!(
            columns[1].decoded().get_scalar_ref(0).to_owned(),
            ScalarValue::Int(Some(versions[0] as i64))
        );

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
            let mut executor = build_executor(columns.clone()).unwrap();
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

        // Malformed DAG requests must return an error through gRPC, and the
        // normal request immediately afterwards must still succeed.
        let prefix = ApiV2::get_txn_keyspace_prefix(keyspace_id);
        for end_len in 0..prefix.len() {
            let mut malformed_req = req.clone();
            malformed_req.mut_ranges()[0].set_end(prefix[..end_len].to_vec());
            let response = client.simple_cop_request(malformed_req);
            assert!(
                response
                    .get_other_error()
                    .contains("columnar scan range end is shorter than the keyspace prefix"),
                "unexpected response: {:?}",
                response
            );
        }

        let cop_resp = client.simple_cop_request(req.clone());
        assert!(!cop_resp.has_range());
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
