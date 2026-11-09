// Copyright 2026 PingCAP, Inc.

use std::sync::{
    Arc, Mutex,
    atomic::{AtomicUsize, Ordering},
};

use api_version::ApiV1;
use futures::executor::block_on;
use kvproto::coprocessor::KeyRange;
use tidb_query_common::storage::{
    ColumnReader, OwnedKvPairEntry, OwnedRowPairEntry, PointRange, Result as StorageResult,
    RowBlock,
};
use tidb_query_datatype::{
    FieldTypeTp,
    codec::{
        Datum, datum,
        row::v2::{
            RowSlice,
            encoder_for_test::{Column, RowEncoder},
        },
    },
};

use super::*;

struct TestRowBlock {
    rows: Vec<Vec<u8>>,
    calls: Mutex<Vec<(usize, i64)>>,
    requested: Mutex<Vec<(usize, RequestedColumns)>>,
    failures: Vec<(usize, i64)>,
}

impl RowBlock for TestRowBlock {
    fn set_requested_columns(&self, row: usize, columns: &RequestedColumns) {
        self.requested.lock().unwrap().push((row, columns.clone()));
    }

    fn cell<'a>(
        &'a self,
        row: usize,
        column_id: i64,
        scratch: &'a mut Vec<u8>,
    ) -> tidb_query_common::storage::Result<RowCell<'a>> {
        assert!(
            self.requested
                .lock()
                .unwrap()
                .iter()
                .any(|(requested_row, columns)| {
                    *requested_row == row && columns.ids().binary_search(&column_id).is_ok()
                })
        );
        self.calls.lock().unwrap().push((row, column_id));
        if self.failures.contains(&(row, column_id)) {
            return Err(
                anyhow::anyhow!("test cell failure at row {row}, column {column_id}").into(),
            );
        }
        let value = RowSlice::from_bytes(&self.rows[row]).unwrap();
        if let Some((start, end)) = value.search_in_non_null_ids(column_id).unwrap() {
            // Exercise the same caller-owned scratch lifetime as byte-plane cells.
            scratch.clear();
            scratch.extend_from_slice(&value.values()[start..end]);
            Ok(RowCell::Value(scratch))
        } else if value.search_in_null_ids(column_id) {
            Ok(RowCell::Null)
        } else {
            Ok(RowCell::Missing)
        }
    }

    fn encode_row(&self, _: usize, _: &mut Vec<u8>) -> tidb_query_common::storage::Result<()> {
        panic!("table scans must not encode column-backed rows")
    }
}

fn encoded_row(cells: &[(i64, Option<i64>)]) -> Vec<u8> {
    let mut value = Vec::new();
    value
        .write_row(
            &mut EvalContext::default(),
            cells
                .iter()
                .map(|(id, value)| Column::new(*id, *value).with_tp(FieldTypeTp::LongLong))
                .collect(),
        )
        .unwrap();
    value
}

fn scan_impl() -> TableScanExecutorImpl {
    TableScanExecutorImpl {
        context: EvalContext::default(),
        schema: vec![FieldTypeTp::LongLong.into(); 4],
        columns_default_value: vec![
            Vec::new(),
            Vec::new(),
            Vec::new(),
            datum::encode_value(&mut EvalContext::default(), &[Datum::I64(9)]).unwrap(),
        ],
        column_id_index: [(2, 1), (3, 2), (4, 3)].iter().copied().collect(),
        column_ids: vec![None, Some(2), Some(3), Some(4)],
        requested_columns: RequestedColumns::new(vec![2, 3, 4]),
        handle_indices: HandleIndicesVec::from_slice(&[0]),
        primary_column_ids: Vec::new(),
        is_column_filled: vec![false; 4],
    }
}

fn indexed_row(key: Vec<u8>, value: RowValue) -> IndexedKvPair {
    IndexedKvPair::from_row_pair_entry::<ApiV1>(OwnedRowPairEntry {
        key,
        value,
        commit_ts: Some(42),
    })
    .unwrap()
}

fn column_rows(block: &Arc<TestRowBlock>) -> Vec<IndexedKvPair> {
    block
        .rows
        .iter()
        .enumerate()
        .map(|(row, value)| {
            indexed_row(
                table::encode_row_key(7, row as i64),
                RowValue::from_columns(block.clone(), row, value.len()),
            )
        })
        .collect()
}

fn assert_columns_equal(actual: &LazyBatchColumnVec, expected: &LazyBatchColumnVec) {
    actual.assert_columns_equal_length();
    assert_eq!(actual.rows_len(), expected.rows_len());
    for index in 0..actual.columns_len() {
        if actual[index].is_decoded() {
            assert_eq!(
                actual[index].decoded().to_int_vec(),
                expected[index].decoded().to_int_vec()
            );
        } else {
            for row in 0..actual.rows_len() {
                assert_eq!(&actual[index].raw()[row], &expected[index].raw()[row]);
            }
        }
    }
}

#[test]
fn test_row_value_projection_counts_only_stored_output_fields() {
    let block = Arc::new(TestRowBlock {
        rows: vec![encoded_row(&[(2, Some(20))])],
        calls: Mutex::new(Vec::new()),
        requested: Mutex::new(Vec::new()),
        failures: Vec::new(),
    });
    let count = Arc::new(Mutex::new(None));
    let storage = ViewStorage {
        block: block.clone(),
        next: 0,
        fail_after: None,
        column_count: count.clone(),
        view_reads: Arc::new(AtomicUsize::new(0)),
    };
    let mut descriptor = TableScan::default();
    for (index, id) in [
        1,
        2,
        2,
        table::EXTRA_PHYSICAL_TABLE_ID_COL_ID,
        EXTRA_COMMIT_TS_COL_ID,
    ]
    .iter()
    .copied()
    .enumerate()
    {
        let mut column = tipb::ColumnInfo::default();
        column.set_column_id(id);
        column.set_pk_handle(index == 0);
        column.as_mut_accessor().set_tp(FieldTypeTp::LongLong);
        column.set_default_val(scan_impl().columns_default_value[3].clone());
        descriptor.mut_columns().push(column);
    }
    let mut range = KeyRange::default();
    range.set_start(table::encode_row_key(7, 0));
    // Keep a scan range: a single-key range intentionally retains byte reads.
    range.set_end(table::encode_row_key(7, 2));
    let mut scan = BatchTableScanExecutor::<_, ApiV1>::new(
        storage,
        Arc::new(EvalConfig::default()),
        descriptor,
        vec![range],
        None,
        false,
        ScanRescheduleOptions::default(),
    )
    .unwrap();
    assert_eq!(*count.lock().unwrap(), Some(1));
    let result = block_on(scan.next_batch(2));
    assert!(result.is_drained.unwrap().stop());
    let requested = block.requested.lock().unwrap();
    assert_eq!(requested.len(), 1);
    assert_eq!(requested[0].0, 0);
    assert_eq!(requested[0].1.ids(), &[2]);
    assert_eq!(*block.calls.lock().unwrap(), vec![(0, 2)]);
}

#[test]
fn test_column_rows_match_bytes_with_nulls_missing_and_mixed_batches() {
    let block = Arc::new(TestRowBlock {
        rows: vec![
            encoded_row(&[(2, Some(10)), (3, None)]),
            encoded_row(&[(3, Some(20)), (4, None)]),
            encoded_row(&[(2, Some(-2)), (3, Some(3)), (4, Some(4))]),
        ],
        calls: Mutex::new(Vec::new()),
        requested: Mutex::new(Vec::new()),
        failures: Vec::new(),
    });
    let mut rows = column_rows(&block);
    rows.insert(
        0,
        indexed_row(
            table::encode_row_key(7, -1),
            encoded_row(&[(2, Some(8))]).into(),
        ),
    );
    rows.push(indexed_row(
        table::encode_row_key(7, 4),
        encoded_row(&[(4, Some(12))]).into(),
    ));
    let mut scan = scan_impl();
    let mut actual = scan.build_column_vec(rows.len());
    scan.process_kv_batch(&rows, &mut actual).unwrap();

    let mut baseline = scan_impl();
    let mut expected = baseline.build_column_vec(rows.len());
    baseline
        .process_kv_pair(rows[0].key(), rows[0].value(), &mut expected, Some(42))
        .unwrap();
    for (index, value) in block.rows.iter().enumerate() {
        baseline
            .process_kv_pair(rows[index + 1].key(), value, &mut expected, Some(42))
            .unwrap();
    }
    baseline
        .process_kv_pair(rows[4].key(), rows[4].value(), &mut expected, Some(42))
        .unwrap();
    assert_columns_equal(&actual, &expected);
    assert_eq!(
        *block.calls.lock().unwrap(),
        vec![
            (0, 2),
            (1, 2),
            (2, 2),
            (0, 3),
            (1, 3),
            (2, 3),
            (0, 4),
            (1, 4),
            (2, 4),
        ]
    );
}

#[test]
fn test_column_error_retains_earliest_successful_prefix() {
    let block = Arc::new(TestRowBlock {
        rows: (0..3)
            .map(|i| encoded_row(&[(2, Some(i)), (3, Some(i)), (4, Some(i))]))
            .collect(),
        calls: Mutex::new(Vec::new()),
        requested: Mutex::new(Vec::new()),
        failures: vec![(2, 3), (1, 4)],
    });
    let rows = column_rows(&block);
    let mut scan = scan_impl();
    let mut actual = scan.build_column_vec(rows.len());
    let err = scan.process_kv_batch(&rows, &mut actual).unwrap_err();
    assert!(err.to_string().contains("row 1, column 4"));
    let mut baseline = scan_impl();
    let mut expected = baseline.build_column_vec(1);
    baseline
        .process_kv_pair(rows[0].key(), &block.rows[0], &mut expected, Some(42))
        .unwrap();
    assert_columns_equal(&actual, &expected);
}

struct BoundTestBlock {
    block: TestRowBlock,
    bindings: Mutex<Vec<i64>>,
}

struct TestColumnReader<'a> {
    block: &'a TestRowBlock,
    column_id: i64,
}

impl ColumnReader for TestColumnReader<'_> {
    fn cell<'a>(
        &'a mut self,
        row: usize,
        scratch: &'a mut Vec<u8>,
    ) -> StorageResult<Option<RowCell<'a>>> {
        self.block.cell(row, self.column_id, scratch).map(Some)
    }
}

impl RowBlock for BoundTestBlock {
    fn set_requested_columns(&self, row: usize, columns: &RequestedColumns) {
        self.block.set_requested_columns(row, columns);
    }

    fn with_column_reader(&self, column_id: i64, read: &mut dyn FnMut(&mut dyn ColumnReader)) {
        self.bindings.lock().unwrap().push(column_id);
        read(&mut TestColumnReader {
            block: &self.block,
            column_id,
        });
    }

    fn cell<'a>(&'a self, _: usize, _: i64, _: &'a mut Vec<u8>) -> StorageResult<RowCell<'a>> {
        panic!("batch reads must use the bound reader")
    }

    fn cell_with_reader<'a>(
        &'a self,
        row: usize,
        _: i64,
        reader: &'a mut dyn ColumnReader,
        scratch: &'a mut Vec<u8>,
    ) -> StorageResult<RowCell<'a>> {
        reader.cell(row, scratch).map(Option::unwrap)
    }

    fn encode_row(&self, _: usize, _: &mut Vec<u8>) -> StorageResult<()> {
        panic!("batch reads must not encode rows")
    }
}

#[test]
fn test_column_bindings_preserve_source_segments_and_error_prefix() {
    for fail in [false, true] {
        let sources: Vec<_> = (0..2)
            .map(|source| {
                Arc::new(BoundTestBlock {
                    block: TestRowBlock {
                        rows: (0..3)
                            .map(|row| {
                                let value = source * 10 + row;
                                encoded_row(&[(2, Some(value)), (3, None), (4, Some(value))])
                            })
                            .collect(),
                        calls: Mutex::new(Vec::new()),
                        requested: Mutex::new(Vec::new()),
                        failures: if fail {
                            if source == 0 {
                                vec![(2, 4)]
                            } else {
                                vec![(1, 3)]
                            }
                        } else {
                            Vec::new()
                        },
                    },
                    bindings: Mutex::new(Vec::new()),
                })
            })
            .collect();
        // The same source reappears after another SST's row. Its binding must
        // be recreated without changing output order or the successful prefix.
        let order = [(0, 0), (0, 1), (1, 0), (0, 2), (1, 1)];
        let rows: Vec<_> = order
            .iter()
            .enumerate()
            .map(|(index, &(source, row))| {
                indexed_row(
                    table::encode_row_key(7, index as i64),
                    RowValue::from_columns(
                        sources[source].clone(),
                        row,
                        sources[source].block.rows[row].len(),
                    ),
                )
            })
            .collect();
        let mut scan = scan_impl();
        let mut actual = scan.build_column_vec(rows.len());
        let result = scan.process_kv_batch(&rows, &mut actual);
        let expected_rows = if fail {
            assert!(result.unwrap_err().to_string().contains("row 2, column 4"));
            3
        } else {
            result.unwrap();
            rows.len()
        };
        let mut baseline = scan_impl();
        let mut expected = baseline.build_column_vec(expected_rows);
        for (index, &(source, row)) in order[..expected_rows].iter().enumerate() {
            baseline
                .process_kv_pair(
                    rows[index].key(),
                    &sources[source].block.rows[row],
                    &mut expected,
                    Some(42),
                )
                .unwrap();
        }
        assert_columns_equal(&actual, &expected);
        assert_eq!(*sources[0].bindings.lock().unwrap(), [2, 2, 3, 3, 4, 4]);
        let second_bindings = if fail {
            &[2, 2, 3, 3, 4][..]
        } else {
            &[2, 2, 3, 3, 4, 4][..]
        };
        assert_eq!(*sources[1].bindings.lock().unwrap(), second_bindings);
    }
}

#[test]
fn test_unordered_duplicate_projection_matches_bytes_and_column_rows() {
    use tidb_query_common::storage::test_fixture::FixtureStorage;

    let block = Arc::new(TestRowBlock {
        rows: vec![
            encoded_row(&[(2, Some(20)), (4, Some(40))]),
            encoded_row(&[(2, Some(21)), (3, None), (4, None)]),
        ],
        calls: Mutex::new(Vec::new()),
        requested: Mutex::new(Vec::new()),
        failures: Vec::new(),
    });
    let bytes = FixtureStorage::from(
        block
            .rows
            .iter()
            .enumerate()
            .map(|(i, value)| (table::encode_row_key(7, i as i64), value.clone()))
            .collect::<Vec<_>>(),
    );
    let views = ViewStorage {
        block: block.clone(),
        next: 0,
        fail_after: None,
        column_count: Arc::new(Mutex::new(None)),
        view_reads: Arc::new(AtomicUsize::new(0)),
    };
    let storages: [Box<dyn Storage<Statistics = ()>>; 2] = [Box::new(bytes), Box::new(views)];
    for storage in storages {
        let mut table_scan = TableScan::default();
        let mut columns = Vec::new();
        for (index, id) in [4, 2, 2, 3].iter().enumerate() {
            let mut column = tipb::ColumnInfo::default();
            column.set_column_id(*id);
            column.as_mut_accessor().set_tp(FieldTypeTp::LongLong);
            if index == 1 || *id == 3 {
                column.set_default_val(scan_impl().columns_default_value[3].clone());
            }
            columns.push(column);
        }
        table_scan.set_columns(columns.into());
        let mut range = KeyRange::default();
        range.set_start(table::encode_row_key(7, 0));
        range.set_end(table::encode_row_key(7, 2));
        let mut scan = BatchTableScanExecutor::<_, ApiV1>::new(
            storage,
            Arc::new(EvalConfig::default()),
            table_scan,
            vec![range],
            None,
            false,
            ScanRescheduleOptions::default(),
        )
        .unwrap();
        let mut result = block_on(scan.next_batch(3));
        assert!(result.is_drained.unwrap().stop());
        result.physical_columns.assert_columns_equal_length();
        for (index, expected) in [
            [Some(40), None],
            [Some(9), Some(9)],
            [Some(20), Some(21)],
            [Some(9), None],
        ]
        .iter()
        .enumerate()
        {
            result.physical_columns[index]
                .ensure_all_decoded_for_test(
                    &mut EvalContext::default(),
                    &FieldTypeTp::LongLong.into(),
                )
                .unwrap();
            assert_eq!(
                result.physical_columns[index].decoded().to_int_vec(),
                expected
            );
        }
    }
    let requested = block.requested.lock().unwrap();
    assert_eq!(requested.len(), block.rows.len());
    for (_, columns) in requested.iter() {
        assert_eq!(columns.ids(), &[2, 3, 4]);
        assert_eq!(columns.ids().as_ptr(), requested[0].1.ids().as_ptr());
    }
}

#[test]
fn test_column_rows_preserve_common_handles_and_virtual_columns() {
    let block = Arc::new(TestRowBlock {
        rows: vec![encoded_row(&[]), encoded_row(&[(2, Some(99))])],
        calls: Mutex::new(Vec::new()),
        requested: Mutex::new(Vec::new()),
        failures: Vec::new(),
    });
    let handle = datum::encode_key(&mut EvalContext::default(), &[Datum::I64(5)]).unwrap();
    let key = table::encode_common_handle_row_key(7, &handle);
    let rows: Vec<_> = block
        .rows
        .iter()
        .enumerate()
        .map(|(row, value)| {
            indexed_row(
                key.clone(),
                RowValue::from_columns(block.clone(), row, value.len()),
            )
        })
        .collect();
    let mut scan = scan_impl();
    scan.schema.truncate(3);
    scan.columns_default_value.truncate(3);
    scan.handle_indices.clear();
    scan.primary_column_ids = vec![2];
    scan.column_ids = vec![
        Some(2),
        Some(table::EXTRA_PHYSICAL_TABLE_ID_COL_ID),
        Some(EXTRA_COMMIT_TS_COL_ID),
    ];
    scan.column_id_index = [
        (2, 0),
        (table::EXTRA_PHYSICAL_TABLE_ID_COL_ID, 1),
        (EXTRA_COMMIT_TS_COL_ID, 2),
    ]
    .iter()
    .copied()
    .collect();
    scan.is_column_filled = vec![false; 3];
    scan.requested_columns = RequestedColumns::new(vec![2]);
    let mut actual = scan.build_column_vec(rows.len());
    scan.process_kv_batch(&rows, &mut actual).unwrap();
    actual[0]
        .ensure_all_decoded_for_test(&mut EvalContext::default(), &FieldTypeTp::LongLong.into())
        .unwrap();
    assert_eq!(actual[0].decoded().to_int_vec(), &[Some(5), Some(99)]);
    assert_eq!(actual[1].decoded().to_int_vec(), &[Some(7), Some(7)]);
    assert_eq!(actual[2].decoded().to_int_vec(), &[Some(42), Some(42)]);
}

struct ViewStorage {
    block: Arc<TestRowBlock>,
    next: usize,
    fail_after: Option<usize>,
    column_count: Arc<Mutex<Option<usize>>>,
    view_reads: Arc<AtomicUsize>,
}

#[async_trait::async_trait]
impl Storage for ViewStorage {
    type Statistics = ();

    fn begin_scan(&mut self, _: bool, _: bool, _: bool, _: IntervalRange) -> StorageResult<()> {
        self.next = 0;
        Ok(())
    }

    async fn begin_scan_async(
        &mut self,
        is_backward_scan: bool,
        is_key_only: bool,
        load_commit_ts: bool,
        range: IntervalRange,
    ) -> StorageResult<()> {
        self.begin_scan(is_backward_scan, is_key_only, load_commit_ts, range)
    }

    fn scan_next_entry(&mut self) -> StorageResult<Option<OwnedKvPairEntry>> {
        let index = self.next;
        let Some(value) = self.block.rows.get(index) else {
            return Ok(None);
        };
        self.next += 1;
        Ok(Some(OwnedKvPairEntry {
            key: table::encode_row_key(7, index as i64),
            value: value.clone(),
            commit_ts: Some(42),
        }))
    }

    async fn scan_next_entry_async(&mut self) -> StorageResult<Option<OwnedKvPairEntry>> {
        self.scan_next_entry()
    }

    fn set_row_value_column_count(&mut self, projected_column_count: Option<usize>) {
        *self.column_count.lock().unwrap() = projected_column_count;
    }

    fn scan_next_row_entry(&mut self) -> StorageResult<Option<OwnedRowPairEntry>> {
        assert!(self.column_count.lock().unwrap().is_some());
        if self.fail_after == Some(self.next) {
            return Err(anyhow::anyhow!("test storage error").into());
        }
        let index = self.next;
        let Some(value) = self.block.rows.get(index) else {
            return Ok(None);
        };
        self.next += 1;
        self.view_reads.fetch_add(1, Ordering::Relaxed);
        Ok(Some(OwnedRowPairEntry {
            key: table::encode_row_key(7, index as i64),
            value: RowValue::from_columns(self.block.clone(), index, value.len()),
            commit_ts: Some(42),
        }))
    }

    async fn scan_next_row_entry_async(&mut self) -> StorageResult<Option<OwnedRowPairEntry>> {
        self.scan_next_row_entry()
    }

    fn get_entry(
        &mut self,
        _: bool,
        _: bool,
        range: PointRange,
    ) -> StorageResult<Option<OwnedKvPairEntry>> {
        Ok(Some(OwnedKvPairEntry {
            key: range.0,
            value: self.block.rows[0].clone(),
            commit_ts: Some(42),
        }))
    }

    async fn get_entry_async(
        &mut self,
        is_key_only: bool,
        load_commit_ts: bool,
        range: PointRange,
    ) -> StorageResult<Option<OwnedKvPairEntry>> {
        self.get_entry(is_key_only, load_commit_ts, range)
    }

    fn met_uncacheable_data(&self) -> Option<bool> {
        Some(false)
    }
    fn collect_statistics(&mut self, _: &mut ()) {}
    fn scanned_bytes(&self) -> usize {
        0
    }
}

fn test_executor(
    storage: ViewStorage,
) -> ScanExecutor<Box<dyn Storage<Statistics = ()>>, TableScanExecutorImpl, ApiV1> {
    test_executor_with_reschedule(storage, ScanRescheduleOptions::default())
}

fn test_executor_with_reschedule(
    storage: impl Storage<Statistics = ()> + 'static,
    reschedule: ScanRescheduleOptions,
) -> ScanExecutor<Box<dyn Storage<Statistics = ()>>, TableScanExecutorImpl, ApiV1> {
    let mut range = KeyRange::default();
    range.set_start(table::encode_row_key(7, -1));
    range.set_end(table::encode_row_key(7, 100));
    ScanExecutor::new(
        ScanExecutorOptions {
            imp: scan_impl(),
            storage: Box::new(storage) as Box<dyn Storage<Statistics = ()>>,
            key_ranges: vec![range],
            is_backward: false,
            is_key_only: false,
            accept_prefix_next_point: true,
            load_commit_ts: false,
            reschedule,
        },
        None,
    )
    .unwrap()
}

#[test]
fn test_column_decode_yields_at_scan_cadence_and_after_final_partial_batch() {
    use std::{
        task::{Context, Poll},
        time::{Duration, Instant},
    };

    use tikv_util::task_reschedule::PollRescheduleContextGuard;

    // Cover repeated decode batches, a final short batch, and disabled checks.
    for (check_keys, row_count) in [(2, 5), (8, 3), (0, 3)] {
        let block = Arc::new(TestRowBlock {
            rows: (0..row_count)
                .map(|i| encoded_row(&[(2, Some(i as i64))]))
                .collect(),
            calls: Mutex::new(Vec::new()),
            requested: Mutex::new(Vec::new()),
            failures: Vec::new(),
        });
        let reads = Arc::new(AtomicUsize::new(0));
        let mut executor = test_executor_with_reschedule(
            ViewStorage {
                block: block.clone(),
                next: 0,
                fail_after: None,
                column_count: Arc::new(Mutex::new(None)),
                view_reads: reads.clone(),
            },
            ScanRescheduleOptions {
                check_keys,
                ..Default::default()
            },
        );
        let waker = futures::task::noop_waker();
        let mut context = Context::from_waker(&waker);
        let mut future = executor.next_batch(row_count);
        let mut yielded_after = Vec::new();
        let result = loop {
            // An expired poll makes budget checks observable without sleeping.
            let _guard = PollRescheduleContextGuard::new(
                Instant::now() - Duration::from_secs(1),
                Duration::ZERO,
            );
            match std::future::Future::poll(future.as_mut(), &mut context) {
                Poll::Ready(result) => break result,
                Poll::Pending => {
                    yielded_after.push((
                        reads.load(Ordering::Relaxed),
                        block.calls.lock().unwrap().len(),
                    ));
                    assert!(yielded_after.len() < 20);
                }
            }
        };
        assert!(!result.is_drained.unwrap().stop());
        if check_keys == 0 {
            assert!(yielded_after.is_empty());
        } else {
            for decoded_rows in 1..=row_count {
                if decoded_rows % check_keys == 0 || decoded_rows == row_count {
                    assert!(
                        yielded_after.contains(&(decoded_rows, decoded_rows * 3)),
                        "missing yield after {} decoded rows: {:?}",
                        decoded_rows,
                        yielded_after
                    );
                }
            }
        }

        let mut baseline = scan_impl();
        let mut expected = baseline.build_column_vec(row_count);
        for (index, value) in block.rows.iter().enumerate() {
            baseline
                .process_kv_pair(
                    &table::encode_row_key(7, index as i64),
                    value,
                    &mut expected,
                    Some(42),
                )
                .unwrap();
        }
        assert_columns_equal(&result.physical_columns, &expected);
    }
}

#[test]
fn test_byte_rows_keep_existing_scan_checkpoint_cadence() {
    use std::{
        task::{Context, Poll},
        time::{Duration, Instant},
    };

    use tidb_query_common::storage::test_fixture::FixtureStorage;
    use tikv_util::task_reschedule::PollRescheduleContextGuard;

    let storage = FixtureStorage::from(
        (0..3)
            .map(|i| (table::encode_row_key(7, i), encoded_row(&[(2, Some(i))])))
            .collect::<Vec<_>>(),
    );
    let mut executor = test_executor_with_reschedule(
        storage,
        ScanRescheduleOptions {
            check_keys: 8,
            ..Default::default()
        },
    );
    let waker = futures::task::noop_waker();
    let mut context = Context::from_waker(&waker);
    let mut future = executor.next_batch(3);
    let _guard =
        PollRescheduleContextGuard::new(Instant::now() - Duration::from_secs(1), Duration::ZERO);
    let Poll::Ready(result) = std::future::Future::poll(future.as_mut(), &mut context) else {
        panic!("byte rows must not add a decode-batch checkpoint");
    };
    assert!(!result.is_drained.unwrap().stop());
    assert_eq!(result.physical_columns.rows_len(), 3);
    result.physical_columns.assert_columns_equal_length();
}

#[test]
fn test_row_scan_forwards_opt_in_and_keeps_rows_before_storage_error() {
    let block = Arc::new(TestRowBlock {
        rows: (0..3).map(|i| encoded_row(&[(2, Some(i))])).collect(),
        calls: Mutex::new(Vec::new()),
        requested: Mutex::new(Vec::new()),
        failures: Vec::new(),
    });
    let column_count = Arc::new(Mutex::new(None));
    let reads = Arc::new(AtomicUsize::new(0));
    let mut executor = test_executor(ViewStorage {
        block: block.clone(),
        next: 0,
        fail_after: Some(2),
        column_count: column_count.clone(),
        view_reads: reads.clone(),
    });
    assert_eq!(*column_count.lock().unwrap(), Some(3));
    let result = block_on(executor.next_batch(10));
    assert!(
        result
            .is_drained
            .unwrap_err()
            .to_string()
            .contains("test storage error")
    );
    assert_eq!(reads.load(Ordering::Relaxed), 2);
    let mut baseline = scan_impl();
    let mut expected = baseline.build_column_vec(2);
    for index in 0..2 {
        baseline
            .process_kv_pair(
                &table::encode_row_key(7, index as i64),
                &block.rows[index],
                &mut expected,
                Some(42),
            )
            .unwrap();
    }
    assert_columns_equal(&result.physical_columns, &expected);
}

#[test]
fn test_row_sampling_counts_scanned_rows_without_materializing_values() {
    let block = Arc::new(TestRowBlock {
        rows: (0..3).map(|i| encoded_row(&[(2, Some(i))])).collect(),
        calls: Mutex::new(Vec::new()),
        requested: Mutex::new(Vec::new()),
        failures: Vec::new(),
    });
    let reads = Arc::new(AtomicUsize::new(0));
    let mut executor = test_executor(ViewStorage {
        block: block.clone(),
        next: 0,
        fail_after: None,
        column_count: Arc::new(Mutex::new(None)),
        view_reads: reads.clone(),
    });
    executor.sample_rows(0.0);
    let first = block_on(executor.next_batch(2));
    assert!(!first.is_drained.unwrap().stop());
    assert_eq!(first.physical_columns.rows_len(), 0);
    assert_eq!(reads.load(Ordering::Relaxed), 2);
    let second = block_on(executor.next_batch(2));
    assert!(second.is_drained.unwrap().stop());
    assert_eq!(reads.load(Ordering::Relaxed), 3);
    assert!(block.calls.lock().unwrap().is_empty());
}

#[test]
fn test_row_views_require_opt_in_and_point_ranges_keep_bytes() {
    use tidb_query_common::storage::{
        Range,
        scanner::{RangesScanner, RangesScannerOptions},
    };

    for (enabled, point) in [(false, false), (true, false), (true, true)] {
        let block = Arc::new(TestRowBlock {
            rows: vec![encoded_row(&[(2, Some(1))])],
            calls: Mutex::new(Vec::new()),
            requested: Mutex::new(Vec::new()),
            failures: Vec::new(),
        });
        let view_reads = Arc::new(AtomicUsize::new(0));
        let storage = ViewStorage {
            block,
            next: 0,
            fail_after: None,
            column_count: Arc::new(Mutex::new(None)),
            view_reads: view_reads.clone(),
        };
        let range = if point {
            Range::Point(PointRange(table::encode_row_key(7, 0)))
        } else {
            Range::Interval(IntervalRange {
                lower_inclusive: table::encode_row_key(7, 0),
                upper_exclusive: table::encode_row_key(7, 5),
            })
        };
        let mut scanner = RangesScanner::<_, ApiV1>::new(RangesScannerOptions {
            storage,
            ranges: vec![range],
            scan_backward_in_range: false,
            is_key_only: false,
            load_commit_ts: false,
            reschedule: ScanRescheduleOptions::default(),
        });
        if enabled {
            scanner.set_row_value_column_count(Some(0));
        }
        let row = block_on(scanner.next()).unwrap().unwrap();
        assert_eq!(
            matches!(row.row_val(), RowValue::Columns(_)),
            enabled && !point
        );
        assert_eq!(
            view_reads.load(Ordering::Relaxed),
            usize::from(enabled && !point)
        );
    }
}
