// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::sync::Arc;

use api_version::{ApiV2, KvFormat};
use async_trait::async_trait;
use kvengine::SnapAccess;
use kvproto::coprocessor::KeyRange;
use rfstore::store::RegionSnapshot;
use schema::schema::{ColumnInfo, TableInfo, convert_column_infos_to_tipb};
use tidb_query_common::storage::Storage;
use tidb_query_datatype::{
    codec::table,
    expr::{EvalConfig, EvalContext},
};
use tidb_query_executors::{
    BatchTableScanExecutor,
    interface::{BatchExecuteResult, BatchExecutor},
};
use tikv::{coprocessor::dag::TikvStorage, storage::txn::CloudStore};
use txn_types::{TimeStamp, TsSet};

use crate::{
    ErrorKind, Result,
    export::{ExportColumnFilter, ExportColumns},
};

const UNSPECIFIED_INDEX_COLUMN_LENGTH: isize = -1;

/// Async sink for decoded row batches emitted by the table-scan decoder.
#[async_trait]
pub(crate) trait DecodedColumnBatchVisitor {
    /// Return the next decoder batch size.
    fn next_decode_batch_rows(&mut self) -> usize;

    /// Handle one decoded batch; return `false` to stop the scan early.
    async fn visit_decoded_column_batch(&mut self, batch: ExportColumns) -> Result<bool>;
}

/// Decode TiDB record KV pairs into ordered column values for export.
#[derive(Clone)]
pub struct TiDbSchema {
    pub(crate) columns: Vec<ColumnInfo>,
    tipb_columns: Vec<tipb::ColumnInfo>,
    primary_column_ids: Vec<i64>,
    primary_prefix_column_ids: Vec<i64>,
}

impl TiDbSchema {
    pub fn new(table_info: &TableInfo) -> Result<Self> {
        Self::new_with_column_filter(table_info, &ExportColumnFilter::all())
    }

    pub(crate) fn new_with_column_filter(
        table_info: &TableInfo,
        column_filter: &ExportColumnFilter,
    ) -> Result<Self> {
        let all_columns = table_info.cols.clone().ok_or_else(|| {
            ErrorKind::RawMessage(
                format_args!("table {} has no column metadata", table_info.name.o).to_string(),
            )
        })?;
        let mut columns = all_columns.clone();
        columns.retain(|col| !col.hidden);
        columns.sort_by_key(|col| col.offset);
        let columns = column_filter.apply_to_visible_columns(table_info, columns)?;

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

fn rollback_appended_columns(columns: &mut ExportColumns, appended_columns: usize) {
    for column in columns.columns.iter_mut().take(appended_columns) {
        column.values.pop();
    }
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
