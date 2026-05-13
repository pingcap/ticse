// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::sync::Arc;

use api_version::{ApiV1, ApiV2, KvFormat};
use async_trait::async_trait;
use futures::executor::block_on;
use kvengine::SnapAccess;
use kvproto::coprocessor::KeyRange;
use rfstore::store::RegionSnapshot;
use schema::schema::{ColumnInfo, TableInfo, convert_column_infos_to_tipb};
use tidb_query_common::{
    storage::{IntervalRange, PointRange, Storage},
    util::convert_to_prefix_next,
};
use tidb_query_datatype::{
    codec::{Datum, table},
    expr::{EvalConfig, EvalContext},
};
use tidb_query_executors::{
    BatchTableScanExecutor,
    interface::{BatchExecuteResult, BatchExecutor},
};
use tikv::{coprocessor::dag::TikvStorage, storage::txn::CloudStore};
use txn_types::{TimeStamp, TsSet};

use crate::{ErrorKind, Result, export::ExportColumns};

const TABLE_SCAN_DECODE_BATCH_ROWS: usize = 8192;
const UNSPECIFIED_INDEX_COLUMN_LENGTH: isize = -1;

/// Async sink for decoded row batches emitted by the table-scan decoder.
#[async_trait]
pub(crate) trait DecodedColumnBatchVisitor {
    /// Return the next decoder batch size.
    fn next_decode_batch_rows(&mut self) -> usize;

    /// Handle one decoded batch; return `false` to stop the scan early.
    async fn visit_decoded_column_batch(&mut self, batch: ExportColumns) -> Result<bool>;
}

struct AppendDecodedColumnsVisitor<'a, F> {
    columns: &'a mut ExportColumns,
    next_decode_batch_rows: F,
}

#[async_trait]
impl<F> DecodedColumnBatchVisitor for AppendDecodedColumnsVisitor<'_, F>
where
    F: FnMut() -> usize + Send,
{
    fn next_decode_batch_rows(&mut self) -> usize {
        (self.next_decode_batch_rows)()
    }

    async fn visit_decoded_column_batch(&mut self, batch: ExportColumns) -> Result<bool> {
        self.columns.append_decoded_batch(batch).map(|_| true)
    }
}

/// Decode TiDB record KV pairs into ordered column values for export.
#[derive(Clone)]
pub struct ExportRowSchema {
    pub(crate) columns: Vec<ColumnInfo>,
    tipb_columns: Vec<tipb::ColumnInfo>,
    primary_column_ids: Vec<i64>,
    primary_prefix_column_ids: Vec<i64>,
}

impl ExportRowSchema {
    pub fn new(table_info: &TableInfo) -> Result<Self> {
        let all_columns = table_info.cols.clone().ok_or_else(|| {
            ErrorKind::RawMessage(
                format_args!("table {} has no column metadata", table_info.name.o).to_string(),
            )
        })?;
        let mut columns = all_columns.clone();
        columns.retain(|col| !col.hidden);
        columns.sort_by_key(|col| col.offset);

        let tipb_columns = convert_column_infos_to_tipb(&columns, table_info.pk_is_handle)
            .map_err(|e| {
                ErrorKind::RawMessage(
                    format_args!(
                        "failed to convert table {} columns to tipb: {e}",
                        table_info.name.o
                    )
                    .to_string(),
                )
            })?;

        let (primary_column_ids, primary_prefix_column_ids) = if table_info.is_common_handle {
            let primary_columns = table_info.primary_index_column_refs(&all_columns)?;
            (
                primary_columns
                    .iter()
                    .map(|column| column.id)
                    .collect::<Vec<_>>(),
                primary_columns
                    .iter()
                    .filter_map(|column| column.is_prefix.then_some(column.id))
                    .collect::<Vec<_>>(),
            )
        } else {
            (Vec::new(), Vec::new())
        };

        Ok(Self {
            columns,
            tipb_columns,
            primary_column_ids,
            primary_prefix_column_ids,
        })
    }

    pub fn decode_api_v1_record_key_value(&self, key: &[u8], value: &[u8]) -> Result<Vec<Datum>> {
        let mut columns = ExportColumns::from_schema_with_capacity(self, 1);
        self.append_in_memory_key_values_to_columns::<ApiV1>(
            vec![(key.to_vec(), value.to_vec())],
            &mut columns,
        )?;
        Ok(columns
            .columns
            .into_iter()
            .map(|mut column| column.values.pop().unwrap_or(Datum::Null))
            .collect())
    }

    pub(crate) fn decode_visible_key_values(
        &self,
        pairs: Vec<(Vec<u8>, Vec<u8>)>,
    ) -> Result<ExportColumns> {
        let mut columns = ExportColumns::from_schema_with_capacity(self, pairs.len());
        self.append_visible_key_values_to_columns(pairs, &mut columns)?;
        Ok(columns)
    }

    pub(crate) fn append_visible_key_values_to_columns(
        &self,
        pairs: Vec<(Vec<u8>, Vec<u8>)>,
        columns: &mut ExportColumns,
    ) -> Result<usize> {
        self.append_in_memory_key_values_to_columns::<ApiV2>(pairs, columns)
    }

    pub(crate) async fn append_snapshot_range_to_columns(
        &self,
        read_ts: TimeStamp,
        snap: SnapAccess,
        start: &[u8],
        end: &[u8],
        columns: &mut ExportColumns,
    ) -> Result<usize> {
        tikv_util::init_task_local(async {
            let storage = new_snapshot_tikv_storage(read_ts, snap);
            let range = key_range_from_bounds(start, end);
            self.append_storage_range_to_columns::<ApiV2, _>(storage, range, columns, None, || {
                TABLE_SCAN_DECODE_BATCH_ROWS
            })
            .await
        })
        .await
    }

    pub(crate) async fn visit_snapshot_range_decoded_batches(
        &self,
        read_ts: TimeStamp,
        snap: SnapAccess,
        start: &[u8],
        end: &[u8],
        visitor: &mut impl DecodedColumnBatchVisitor,
    ) -> Result<usize> {
        tikv_util::init_task_local(async {
            let storage = new_snapshot_tikv_storage(read_ts, snap);
            let range = key_range_from_bounds(start, end);
            self.visit_storage_range_decoded_batches::<ApiV2, _>(storage, range, None, visitor)
                .await
        })
        .await
    }

    fn append_in_memory_key_values_to_columns<F: KvFormat>(
        &self,
        pairs: Vec<(Vec<u8>, Vec<u8>)>,
        columns: &mut ExportColumns,
    ) -> Result<usize> {
        if pairs.is_empty() {
            self.validate_export_columns_shape(columns)?;
            return Ok(0);
        }

        let expected_rows = pairs.len();
        let range = covering_key_range(&pairs);
        let storage = KeyValuePairStorage::new(pairs);
        block_on(self.append_storage_range_to_columns::<F, _>(
            storage,
            range,
            columns,
            Some(expected_rows),
            || TABLE_SCAN_DECODE_BATCH_ROWS,
        ))
    }

    async fn append_storage_range_to_columns<F: KvFormat, S: Storage>(
        &self,
        storage: S,
        range: KeyRange,
        columns: &mut ExportColumns,
        expected_rows: Option<usize>,
        next_decode_batch_rows: impl FnMut() -> usize + Send,
    ) -> Result<usize> {
        self.validate_export_columns_shape(columns)?;
        let mut visitor = AppendDecodedColumnsVisitor {
            columns,
            next_decode_batch_rows,
        };
        self.visit_storage_range_decoded_batches::<F, S>(
            storage,
            range,
            expected_rows,
            &mut visitor,
        )
        .await
    }

    async fn visit_storage_range_decoded_batches<F: KvFormat, S: Storage>(
        &self,
        storage: S,
        range: KeyRange,
        expected_rows: Option<usize>,
        visitor: &mut impl DecodedColumnBatchVisitor,
    ) -> Result<usize> {
        let table_scan_request = self.build_table_scan();
        let mut executor = BatchTableScanExecutor::<_, F>::new(
            storage,
            Arc::new(EvalConfig::default()),
            table_scan_request,
            vec![range],
            None,
            None,
        )
        .map_err(|e| {
            ErrorKind::RawMessage(
                format_args!("failed to build table scan decoder: {e}").to_string(),
            )
        })?;

        let mut appended_rows = 0;
        loop {
            let batch_rows = visitor.next_decode_batch_rows();
            if batch_rows == 0 {
                return Err(ErrorKind::RawMessage(
                    "table scan decode batch size must be positive".to_string(),
                )
                .into());
            }
            let result = executor.next_batch(batch_rows).await;
            let mut batch_columns =
                ExportColumns::from_schema_with_capacity(self, result.logical_rows.len());
            let batch_appended_rows =
                match self.append_decoded_batch_result(&result, &mut batch_columns) {
                    Ok(rows) => rows,
                    Err(err) => {
                        let partial_rows = batch_columns.row_count();
                        if partial_rows > 0 {
                            visitor.visit_decoded_column_batch(batch_columns).await?;
                        }
                        return Err(err);
                    }
                };
            appended_rows += batch_appended_rows;
            if batch_appended_rows > 0 && !visitor.visit_decoded_column_batch(batch_columns).await?
            {
                return Ok(appended_rows);
            }
            match result.is_drained {
                Ok(status) if status.stop() => {
                    if let Some(expected_rows) = expected_rows {
                        if appended_rows != expected_rows {
                            return Err(ErrorKind::RawMessage(
                                format_args!(
                                    "decoded {appended_rows} row(s) from {expected_rows} KV pair(s)"
                                )
                                .to_string(),
                            )
                            .into());
                        }
                    }
                    return Ok(appended_rows);
                }
                Ok(_) => {}
                Err(e) => {
                    return Err(ErrorKind::RawMessage(
                        format_args!("failed to decode table scan rows: {e}").to_string(),
                    )
                    .into());
                }
            }
        }
    }

    fn build_table_scan(&self) -> tipb::TableScan {
        let mut table_scan = tipb::TableScan::default();
        table_scan.set_columns(self.tipb_columns.clone().into());
        table_scan.set_primary_column_ids(self.primary_column_ids.clone());
        table_scan.set_primary_prefix_column_ids(self.primary_prefix_column_ids.clone());
        table_scan
    }

    fn append_decoded_batch_result(
        &self,
        result: &BatchExecuteResult,
        columns: &mut ExportColumns,
    ) -> Result<usize> {
        let physical_columns = result.physical_columns.as_slice();
        if physical_columns.len() != self.tipb_columns.len() {
            return Err(ErrorKind::RawMessage(
                format_args!(
                    "decoded batch has {} physical columns but export schema has {} columns",
                    physical_columns.len(),
                    self.tipb_columns.len()
                )
                .to_string(),
            )
            .into());
        }

        let mut eval_ctx = EvalContext::default();
        let mut value_buf = Vec::new();
        let mut appended_rows = 0;
        for row_index in &result.logical_rows {
            let mut appended_columns = 0;
            let row_result: Result<()> = (|| {
                for (column_index, column_info) in self.tipb_columns.iter().enumerate() {
                    value_buf.clear();
                    physical_columns[column_index]
                        .encode(*row_index, column_info, &mut eval_ctx, &mut value_buf)
                        .map_err(|e| self.decode_column_error(column_index, e))?;
                    let mut raw = value_buf.as_slice();
                    let datum = table::decode_col_value(&mut raw, &mut eval_ctx, column_info)
                        .map_err(|e| self.decode_column_error(column_index, e))?;
                    columns.columns[column_index].values.push(datum);
                    appended_columns += 1;
                }
                Ok(())
            })();
            if row_result.is_err() {
                rollback_appended_columns(columns, appended_columns);
            }
            row_result?;
            appended_rows += 1;
        }
        Ok(appended_rows)
    }

    fn validate_export_columns_shape(&self, columns: &ExportColumns) -> Result<()> {
        if columns.columns.len() != self.tipb_columns.len() {
            return Err(ErrorKind::RawMessage(
                format_args!(
                    "decoded row has {} values but export batch has {} columns",
                    self.tipb_columns.len(),
                    columns.columns.len()
                )
                .to_string(),
            )
            .into());
        }
        Ok(())
    }

    fn decode_column_error(
        &self,
        output_index: usize,
        error: impl std::fmt::Display,
    ) -> crate::Error {
        ErrorKind::RawMessage(
            format_args!(
                "failed to decode column {}: {error}",
                self.columns[output_index].name.o
            )
            .to_string(),
        )
        .into()
    }

    pub(crate) fn column_names(&self) -> Vec<String> {
        self.columns
            .iter()
            .map(|column| column.name.o.clone())
            .collect()
    }
}

fn new_snapshot_tikv_storage(
    read_ts: TimeStamp,
    snap: SnapAccess,
) -> TikvStorage<CloudStore<RegionSnapshot>> {
    let snapshot = RegionSnapshot::from_snapshot(snap, None, None);
    let store = CloudStore::new(snapshot, read_ts.into_inner(), TsSet::All, false);
    TikvStorage::new(store, false)
}

fn key_range_from_bounds(start: &[u8], end: &[u8]) -> KeyRange {
    let mut range = KeyRange::default();
    range.set_start(start.to_vec());
    range.set_end(end.to_vec());
    range
}

fn covering_key_range(pairs: &[(Vec<u8>, Vec<u8>)]) -> KeyRange {
    let start = pairs
        .iter()
        .map(|(key, _)| key.as_slice())
        .min()
        .expect("non-empty pairs must have a start key")
        .to_vec();
    let mut end = pairs
        .iter()
        .map(|(key, _)| key.as_slice())
        .max()
        .expect("non-empty pairs must have an end key")
        .to_vec();
    convert_to_prefix_next(&mut end);

    let mut range = KeyRange::default();
    range.set_start(start);
    range.set_end(end);
    range
}

fn rollback_appended_columns(columns: &mut ExportColumns, appended_columns: usize) {
    for column in columns.columns.iter_mut().take(appended_columns) {
        column.values.pop();
    }
}

struct KeyValuePairStorage {
    pairs: Vec<Option<(Vec<u8>, Vec<u8>)>>,
    cursor: usize,
    range: IntervalRange,
    is_key_only: bool,
}

impl KeyValuePairStorage {
    fn new(pairs: Vec<(Vec<u8>, Vec<u8>)>) -> Self {
        Self {
            pairs: pairs.into_iter().map(Some).collect(),
            cursor: 0,
            range: IntervalRange::default(),
            is_key_only: false,
        }
    }

    fn key_in_range(&self, key: &[u8]) -> bool {
        key >= self.range.lower_inclusive.as_slice() && key < self.range.upper_exclusive.as_slice()
    }
}

impl Storage for KeyValuePairStorage {
    type Statistics = ();

    fn begin_scan(
        &mut self,
        _is_backward_scan: bool,
        is_key_only: bool,
        range: IntervalRange,
    ) -> tidb_query_common::storage::Result<()> {
        self.cursor = 0;
        self.range = range;
        self.is_key_only = is_key_only;
        Ok(())
    }

    fn scan_next(&mut self) -> tidb_query_common::storage::Result<Option<(Vec<u8>, Vec<u8>)>> {
        while self.cursor < self.pairs.len() {
            let index = self.cursor;
            self.cursor += 1;
            let Some((key, value)) = self.pairs[index].take() else {
                continue;
            };
            if !self.key_in_range(&key) {
                continue;
            }
            if self.is_key_only {
                return Ok(Some((key, Vec::new())));
            }
            return Ok(Some((key, value)));
        }
        Ok(None)
    }

    fn get(
        &mut self,
        is_key_only: bool,
        range: PointRange,
    ) -> tidb_query_common::storage::Result<Option<(Vec<u8>, Vec<u8>)>> {
        let key = range.0;
        Ok(self
            .pairs
            .iter()
            .filter_map(|pair| pair.as_ref())
            .find(|(candidate_key, _)| candidate_key == &key)
            .map(|(key, value)| {
                if is_key_only {
                    (key.clone(), Vec::new())
                } else {
                    (key.clone(), value.clone())
                }
            }))
    }

    fn met_uncacheable_data(&self) -> Option<bool> {
        Some(false)
    }

    fn collect_statistics(&mut self, _dest: &mut Self::Statistics) {}
}

struct PrimaryIndexColumnRef {
    id: i64,
    is_prefix: bool,
}

trait TableInfoExportExt {
    fn primary_index_column_refs(
        &self,
        columns: &[ColumnInfo],
    ) -> Result<Vec<PrimaryIndexColumnRef>>;
}

impl TableInfoExportExt for TableInfo {
    fn primary_index_column_refs(
        &self,
        columns: &[ColumnInfo],
    ) -> Result<Vec<PrimaryIndexColumnRef>> {
        let primary = self
            .index_info
            .as_ref()
            .and_then(|indexes| indexes.iter().find(|idx| idx.is_primary))
            .ok_or_else(|| {
                ErrorKind::RawMessage(
                    format_args!(
                        "table {} is common handle but has no primary index",
                        self.name.o
                    )
                    .to_string(),
                )
            })?;

        primary
            .idx_cols
            .iter()
            .map(|idx_col| {
                let offset = usize::try_from(idx_col.offset).map_err(|_| {
                    ErrorKind::RawMessage(
                        format_args!("invalid primary index offset {}", idx_col.offset).to_string(),
                    )
                })?;
                let id = columns.get(offset).map(|column| column.id).ok_or_else(|| {
                    ErrorKind::RawMessage(
                        format_args!("primary index offset {} out of range", offset).to_string(),
                    )
                })?;
                Ok(PrimaryIndexColumnRef {
                    id,
                    is_prefix: idx_col.length != UNSPECIFIED_INDEX_COLUMN_LENGTH,
                })
            })
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use tidb_query_datatype::{
        FieldTypeFlag, FieldTypeTp,
        codec::{
            Datum,
            data_type::ScalarValue,
            datum,
            row::v2::encoder_for_test::Column as RowV2Column,
            table::{append_common_handle_row_key, append_row_key, encode_row},
        },
        expr::EvalContext,
    };

    use super::*;
    use crate::{ExportColumns, test_util::*};

    #[test]
    fn decode_row_reconstructs_pk_handle_column() {
        let table = TableInfo {
            pk_is_handle: true,
            ..test_table(vec![
                test_column(
                    1,
                    0,
                    "id",
                    FieldTypeTp::LongLong,
                    (FieldTypeFlag::PRIMARY_KEY | FieldTypeFlag::NOT_NULL).bits(),
                ),
                test_column(2, 1, "name", FieldTypeTp::VarChar, 0),
            ])
        };
        let schema = ExportRowSchema::new(&table).unwrap();
        let value = encode_row(
            &mut EvalContext::default(),
            vec![Datum::Bytes(b"alice".to_vec())],
            &[2],
        )
        .unwrap();
        let mut key = Vec::new();
        append_row_key(&mut key, 42, 7).unwrap();

        assert_eq!(
            schema.decode_api_v1_record_key_value(&key, &value).unwrap(),
            vec![Datum::I64(7), Datum::Bytes(b"alice".to_vec())]
        );
    }

    #[test]
    fn decode_row_reconstructs_row_format_v2_values() {
        let pk_flag = FieldTypeFlag::PRIMARY_KEY.bits();
        let table = TableInfo {
            pk_is_handle: true,
            ..test_table(vec![
                test_column(1, 0, "id", FieldTypeTp::LongLong, pk_flag),
                test_column(2, 1, "name", FieldTypeTp::VarChar, 0),
                test_column(3, 2, "quantity", FieldTypeTp::LongLong, 0),
                test_column(4, 3, "note", FieldTypeTp::VarChar, 0),
                test_column(5, 4, "missing", FieldTypeTp::VarChar, 0),
            ])
        };
        let schema = ExportRowSchema::new(&table).unwrap();
        let value = encode_row_v2_for_test(vec![
            RowV2Column::new(2, "alice").with_tp(FieldTypeTp::VarChar),
            RowV2Column::new(3, 17).with_tp(FieldTypeTp::LongLong),
            RowV2Column::new(4, ScalarValue::Bytes(None)).with_tp(FieldTypeTp::VarChar),
        ]);
        let mut key = Vec::new();
        append_row_key(&mut key, 42, 7).unwrap();

        assert_eq!(
            schema.decode_api_v1_record_key_value(&key, &value).unwrap(),
            vec![
                Datum::I64(7),
                Datum::Bytes(b"alice".to_vec()),
                Datum::I64(17),
                Datum::Null,
                Datum::Null,
            ]
        );
    }

    fn row_append_rollback_test_table() -> TableInfo {
        TableInfo {
            pk_is_handle: true,
            ..test_table(vec![
                test_column(
                    1,
                    0,
                    "id",
                    FieldTypeTp::LongLong,
                    FieldTypeFlag::PRIMARY_KEY.bits(),
                ),
                test_column(2, 1, "name", FieldTypeTp::VarChar, 0),
                test_column(3, 2, "unsupported", FieldTypeTp::Enum, 0),
            ])
        }
    }

    #[test]
    fn direct_row_append_rolls_back_partial_values_on_decode_error() {
        let table = row_append_rollback_test_table();
        let row_schema = ExportRowSchema::new(&table).unwrap();
        let mut columns = ExportColumns::from_schema_with_capacity(&row_schema, 2);

        row_schema
            .append_visible_key_values_to_columns(
                vec![
                    (
                        visible_test_row_key(1),
                        encode_row_v1_for_test(vec![Datum::Bytes(b"ok".to_vec())], &[2]),
                    ),
                    (
                        visible_test_row_key(2),
                        encode_row_v1_for_test(
                            vec![Datum::Bytes(b"bad".to_vec()), Datum::I64(1)],
                            &[2, 3],
                        ),
                    ),
                ],
                &mut columns,
            )
            .unwrap_err();

        assert_eq!(columns.columns[0].values, vec![Datum::I64(1)]);
        assert_eq!(
            columns.columns[1].values,
            vec![Datum::Bytes(b"ok".to_vec())]
        );
        assert_eq!(columns.columns[2].values, vec![Datum::Null]);
    }

    #[test]
    fn decode_row_reconstructs_common_handle_columns() {
        let table = TableInfo {
            is_common_handle: true,
            index_info: Some(vec![test_primary_index(vec![
                test_index_column(0, "tenant"),
                test_index_column(1, "id"),
            ])]),
            ..test_table(vec![
                test_column(1, 0, "tenant", FieldTypeTp::VarChar, 0),
                test_column(2, 1, "id", FieldTypeTp::LongLong, 0),
                test_column(3, 2, "name", FieldTypeTp::VarChar, 0),
            ])
        };
        let schema = ExportRowSchema::new(&table).unwrap();
        let handle = datum::encode_key(
            &mut EvalContext::default(),
            &[Datum::Bytes(b"acme".to_vec()), Datum::I64(9)],
        )
        .unwrap();
        let value = encode_row(
            &mut EvalContext::default(),
            vec![Datum::Bytes(b"bob".to_vec())],
            &[3],
        )
        .unwrap();
        let mut key = Vec::new();
        append_common_handle_row_key(&mut key, 42, &handle).unwrap();

        assert_eq!(
            schema.decode_api_v1_record_key_value(&key, &value).unwrap(),
            vec![
                Datum::Bytes(b"acme".to_vec()),
                Datum::I64(9),
                Datum::Bytes(b"bob".to_vec())
            ]
        );
    }
}
