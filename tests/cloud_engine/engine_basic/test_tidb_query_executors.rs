// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::{collections::BTreeMap, sync::Arc};

use api_version::ApiV1;
use futures::executor::block_on;
use kvproto::coprocessor::KeyRange;
use tidb_query_common::{storage::test_fixture::FixtureStorage, util::convert_to_prefix_next};
use tidb_query_datatype::{FieldTypeAccessor, FieldTypeTp, codec::table, expr::EvalConfig};
use tidb_query_executors::{
    BatchIndexScanExecutor, BatchTableScanExecutor, interface::BatchExecutor,
};
use tipb::{ColumnInfo, IndexScan, TableScan};

fn commit_ts_column() -> ColumnInfo {
    let mut column = ColumnInfo::default();
    column.as_mut_accessor().set_tp(FieldTypeTp::LongLong);
    column.set_column_id(table::EXTRA_COMMIT_TS_COL_ID);
    column
}

#[test]
fn test_commit_ts_column_for_interval_and_point_ranges() {
    const TABLE_ID: i64 = 7;
    let handles = [1, 3, 4, 5, 6];
    let rows = handles
        .iter()
        .map(|handle| (table::encode_row_key(TABLE_ID, *handle), Vec::new()))
        .collect::<Vec<_>>();
    let commit_ts_by_key = handles
        .iter()
        .map(|handle| {
            (
                table::encode_row_key(TABLE_ID, *handle),
                100 + *handle as u64,
            )
        })
        .collect::<BTreeMap<_, _>>();
    let expected_commit_ts = handles
        .iter()
        .map(|handle| Some(100 + *handle))
        .collect::<Vec<_>>();

    let mut handle_column = ColumnInfo::default();
    handle_column
        .as_mut_accessor()
        .set_tp(FieldTypeTp::LongLong);
    handle_column.set_pk_handle(true);
    handle_column.set_column_id(1);

    let mut interval_range = KeyRange::default();
    interval_range.set_start(table::encode_row_key(TABLE_ID, i64::MIN));
    interval_range.set_end(table::encode_row_key(TABLE_ID, i64::MAX));
    let point_ranges = handles
        .iter()
        .map(|handle| {
            let mut range = KeyRange::default();
            range.set_start(table::encode_row_key(TABLE_ID, *handle));
            range.set_end(range.get_start().to_vec());
            convert_to_prefix_next(range.mut_end());
            range
        })
        .collect::<Vec<_>>();

    for (commit_ts_index, ranges) in [(0, vec![interval_range]), (1, point_ranges)] {
        let mut columns = vec![handle_column.clone()];
        columns.insert(commit_ts_index, commit_ts_column());
        let mut table_scan = TableScan::default();
        table_scan.set_columns(columns.into());
        let store = FixtureStorage::from(rows.clone()).with_commit_ts(commit_ts_by_key.clone());
        let mut executor = BatchTableScanExecutor::<_, ApiV1>::new(
            store,
            Arc::new(EvalConfig::default()),
            table_scan,
            ranges,
            None,
            true,
            0,
        )
        .unwrap();

        let result = block_on(executor.next_batch(10));
        assert!(result.is_drained.as_ref().unwrap().stop());
        assert_eq!(result.physical_columns.rows_len(), handles.len());
        assert_eq!(
            result.physical_columns[commit_ts_index]
                .decoded()
                .to_int_vec(),
            expected_commit_ts
        );
    }
}

#[test]
fn test_reject_commit_ts_column() {
    let commit_ts_column = commit_ts_column();

    let mut descriptor = IndexScan::default();
    descriptor.mut_columns().push(commit_ts_column.clone());
    let err = BatchIndexScanExecutor::check_supported(&descriptor).unwrap_err();
    assert!(
        err.to_string()
            .contains("IndexScan cannot output _tidb_commit_ts")
    );

    let result = BatchIndexScanExecutor::<_, ApiV1>::new(
        FixtureStorage::from(Vec::<(Vec<u8>, Vec<u8>)>::new()),
        Arc::new(EvalConfig::default()),
        vec![commit_ts_column],
        vec![],
        0,
        false,
        false,
        false,
        0,
    );
    let err = match result {
        Err(err) => err,
        Ok(_) => panic!("IndexScan unexpectedly accepted _tidb_commit_ts"),
    };
    assert!(
        err.to_string()
            .contains("IndexScan cannot output _tidb_commit_ts")
    );
}
