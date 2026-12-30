// Copyright 2019 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2022 PingCAP, Inc.

use std::{
    collections::HashSet,
    sync::{Arc, atomic::AtomicBool},
};

use api_version::KvFormat;
use async_trait::async_trait;
use collections::HashMap;
use kvengine::SnapAccess;
use kvproto::coprocessor::KeyRange;
use smallvec::SmallVec;
use tidb_query_common::{
    Result,
    storage::{
        IntervalRange, RequestedColumns, RowCell, RowValue, Storage,
        scanner::{IndexedKvPair, ScanRescheduleOptions},
    },
};
use tidb_query_datatype::{
    EvalType, FieldTypeAccessor,
    codec::{
        batch::{LazyBatchColumn, LazyBatchColumnVec},
        row,
        table::{self, EXTRA_COMMIT_TS_COL_ID},
    },
    expr::{EvalConfig, EvalContext},
};
use tikv_util::{buffer_vec::BufferVec, error};
use tipb::{FieldType, TableScan};

use super::util::scan_executor::*;
use crate::{
    interface::*,
    util::columnar_scanner::{build_columnar_scanner, table_scan_uses_cse_columnar_features},
};

pub struct BatchTableScanExecutor<S: Storage, F>(ScanExecutor<S, TableScanExecutorImpl, F>);

type HandleIndicesVec = SmallVec<[usize; 2]>;

#[cfg(test)]
mod row_value_tests;

// We assign a dummy type `Box<dyn Storage<Statistics = ()>>` so that we can
// omit the type when calling `check_supported`.
impl BatchTableScanExecutor<Box<dyn Storage<Statistics = ()>>, ()> {
    /// Checks whether this executor can be used.
    #[inline]
    pub fn check_supported(descriptor: &TableScan) -> Result<()> {
        check_columns_info_supported(descriptor.get_columns())?;
        check_commit_ts_with_columnar_features(descriptor)?;
        Ok(())
    }
}

fn check_commit_ts_with_columnar_features(table_scan: &TableScan) -> Result<bool> {
    let load_commit_ts = table_scan
        .get_columns()
        .iter()
        .any(|column| column.get_column_id() == EXTRA_COMMIT_TS_COL_ID);
    if load_commit_ts && table_scan_uses_cse_columnar_features(table_scan) {
        return Err(other_err!(
            "TableScan cannot output _tidb_commit_ts with CSE columnar-only features"
        ));
    }
    Ok(load_commit_ts)
}

impl<S: Storage, F: KvFormat> BatchTableScanExecutor<S, F> {
    pub(super) fn with_paging_drain(mut self, paging_drain: Option<Arc<AtomicBool>>) -> Self {
        self.0.attach_paging_drain(paging_drain);
        self
    }

    /// Keeps each visible row with probability `keep_rate`, after MVCC
    /// visibility is resolved and before column vectors are filled. The
    /// scanner still counts every visible row.
    pub fn sample_rows(&mut self, keep_rate: f64) -> Result<()> {
        self.0.sample_rows(keep_rate)
    }

    #[allow(clippy::too_many_arguments)]
    pub fn new(
        storage: S,
        config: Arc<EvalConfig>,
        mut table_scan: TableScan,
        key_ranges: Vec<KeyRange>,
        snap: Option<SnapAccess>,
        allow_columnar_scanner: bool,
        reschedule: ScanRescheduleOptions,
    ) -> Result<Self> {
        let load_commit_ts = check_commit_ts_with_columnar_features(&table_scan)?;
        let skip_scan = if table_scan.has_skip_scan() {
            if table_scan_uses_cse_columnar_features(&table_scan) {
                return Err(other_err!("Skip scan requires a row-store TableScan"));
            }
            let primary_columns = table_scan.get_primary_column_ids();
            let descriptor = table_scan.get_skip_scan();
            let skip_scan =
                SkipScan::new(descriptor, table::PREFIX_LEN, primary_columns.len(), false)?;
            if primary_columns[..descriptor.get_prefix_column_count() as usize]
                .iter()
                .any(|id| table_scan.get_primary_prefix_column_ids().contains(id))
            {
                return Err(other_err!("Skip scan requires full grouping columns"));
            }
            Some(skip_scan)
        } else {
            None
        };
        // Byte-budget paging relies on row-store scanned range and byte
        // accounting. CSE columnar scans use different batch boundaries.
        // The row-store scanner is also required when the virtual commit-ts
        // column is projected because columnar files don't expose it here.
        let columnar_scanner = if allow_columnar_scanner && !load_commit_ts && skip_scan.is_none() {
            build_columnar_scanner(
                snap.as_ref(),
                &key_ranges,
                &table_scan,
                storage.get_read_ts(),
            )?
        } else {
            None
        };

        let columns_info = table_scan.take_columns();
        let primary_column_ids = table_scan.get_primary_column_ids().to_vec();
        let primary_prefix_column_ids = table_scan.get_primary_prefix_column_ids().to_vec();
        let is_backward = table_scan.get_desc();
        let is_column_filled = vec![false; columns_info.len()];
        let mut is_key_only = true;
        let mut handle_indices = HandleIndicesVec::new();
        let mut schema = Vec::with_capacity(columns_info.len());
        let mut columns_default_value = Vec::with_capacity(columns_info.len());
        let mut column_id_index = HashMap::default();
        let mut column_ids = vec![None; columns_info.len()];

        let primary_column_ids_set = primary_column_ids.iter().collect::<HashSet<_>>();
        let primary_prefix_column_ids_set =
            primary_prefix_column_ids.iter().collect::<HashSet<_>>();
        for (index, mut ci) in columns_info.into_iter().enumerate() {
            // For each column info, we need to extract the following info:
            // - Corresponding field type (push into `schema`).
            schema.push(field_type_from_column_info(&ci));

            // - Prepare column default value (will be used to fill missing column later).
            columns_default_value.push(ci.take_default_val());

            // - Store the index of the PK handles.
            // - Check whether or not we don't need KV values (iff PK handle is given).
            if ci.get_pk_handle() {
                handle_indices.push(index);
            } else {
                if !primary_column_ids_set.contains(&ci.get_column_id())
                    || primary_prefix_column_ids_set.contains(&ci.get_column_id())
                    || ci.need_restored_data()
                {
                    is_key_only = false;
                }
                if let Some(previous) = column_id_index.insert(ci.get_column_id(), index) {
                    column_ids[previous] = None;
                }
                column_ids[index] = Some(ci.get_column_id());
            }

            // Note: if two PK handles are given, we will only preserve the
            // *last* one. Also if two columns with the same column
            // id are given, we will only preserve the *last* one.
        }

        let no_common_handle = primary_column_ids.is_empty();
        let requested_columns = RequestedColumns::new(
            column_ids
                .iter()
                .flatten()
                .copied()
                .filter(|&id| {
                    id != table::EXTRA_PHYSICAL_TABLE_ID_COL_ID && id != EXTRA_COMMIT_TS_COL_ID
                })
                .collect(),
        );
        let imp = TableScanExecutorImpl {
            context: EvalContext::new(config),
            schema,
            columns_default_value,
            column_id_index,
            column_ids,
            requested_columns,
            handle_indices,
            primary_column_ids,
            is_column_filled,
        };
        let wrapper = ScanExecutor::new(
            ScanExecutorOptions {
                imp,
                storage,
                key_ranges,
                is_backward,
                is_key_only,
                accept_prefix_next_point: no_common_handle,
                load_commit_ts,
                reschedule,
                skip_scan,
            },
            columnar_scanner,
        )?;
        Ok(Self(wrapper))
    }
}

#[async_trait]
impl<S: Storage, F: KvFormat> BatchExecutor for BatchTableScanExecutor<S, F> {
    type StorageStats = S::Statistics;

    #[inline]
    fn schema(&self) -> &[FieldType] {
        self.0.schema()
    }

    #[inline]
    fn intermediate_schema(&self, index: usize) -> Result<&[FieldType]> {
        self.0.intermediate_schema(index)
    }

    #[inline]
    fn consume_and_fill_intermediate_results(
        &mut self,
        results: &mut [Vec<BatchExecuteResult>],
    ) -> Result<()> {
        self.0.consume_and_fill_intermediate_results(results)
    }

    #[inline]
    async fn next_batch(&mut self, scan_rows: usize) -> BatchExecuteResult {
        self.0.next_batch(scan_rows).await
    }

    #[inline]
    fn collect_exec_stats(&mut self, dest: &mut ExecuteStats) {
        self.0.collect_exec_stats(dest);
    }

    #[inline]
    fn peek_scanned_bytes_sum(&self) -> usize {
        self.0.peek_scanned_bytes_sum()
    }

    #[inline]
    fn collect_storage_stats(&mut self, dest: &mut Self::StorageStats) {
        self.0.collect_storage_stats(dest);
    }

    #[inline]
    fn take_scanned_range(&mut self) -> IntervalRange {
        self.0.take_scanned_range()
    }

    #[inline]
    fn can_be_cached(&self) -> bool {
        self.0.can_be_cached()
    }
}

#[derive(Debug)]
struct TableScanExecutorImpl {
    /// Note: Although called `EvalContext`, it is some kind of execution
    /// context instead.
    // TODO: Rename EvalContext to ExecContext.
    context: EvalContext,

    /// The schema of the output. All of the output come from specific columns
    /// in the underlying storage.
    schema: Vec<FieldType>,

    /// The default value of corresponding columns in the schema. When column
    /// data is missing, the default value will be used to fill the output.
    columns_default_value: Vec<Vec<u8>>,

    /// The output position in the schema giving the column id.
    column_id_index: HashMap<i64, usize>,

    /// Column IDs in output order, excluding integer handles and overwritten
    /// duplicate IDs. This avoids per-batch directory construction.
    column_ids: Vec<Option<i64>>,

    /// Stored field IDs shared with row readers; output order remains in
    /// `column_ids`. Integer handles and virtual metadata columns are excluded.
    requested_columns: RequestedColumns,

    /// Vec of indices in output row to put the handle. The indices must be
    /// sorted in the vec.
    handle_indices: HandleIndicesVec,

    /// Vec of Primary key column's IDs.
    primary_column_ids: Vec<i64>,

    /// A vector of flags indicating whether corresponding column is filled in
    /// `next_batch`. It is a struct level field in order to prevent repeated
    /// memory allocations since its length is fixed for each `next_batch` call.
    is_column_filled: Vec<bool>,
}

impl TableScanExecutorImpl {
    #[inline(always)]
    fn push_default(
        &self,
        index: usize,
        key: &[u8],
        value: Option<&[u8]>,
        output: &mut BufferVec,
    ) -> Result<()> {
        use tidb_query_datatype::codec::datum;

        if !self.columns_default_value[index].is_empty() {
            output.push(self.columns_default_value[index].as_slice());
        } else if !self.schema[index]
            .as_accessor()
            .flag()
            .contains(tidb_query_datatype::FieldTypeFlag::NOT_NULL)
        {
            // Preserve the fixed one-byte length instead of merging NULL
            // with the variable-length default-value copy.
            output.push(datum::DATUM_DATA_NULL);
        } else {
            return Err(self.missing_required_column_error(index, key, value));
        }
        Ok(())
    }

    // Keep error logging out of the default-value loop: sparse rows can fill
    // hundreds of missing fields through push_default.
    #[cold]
    fn missing_required_column_error(
        &self,
        index: usize,
        key: &[u8],
        value: Option<&[u8]>,
    ) -> tidb_query_common::Error {
        // Column-backed rows need not be encoded merely for error logging.
        let value = value.unwrap_or_default();
        let logging_value = value.get(..10000).unwrap_or(value);
        error!("Value required for NOT NULL column with no default";
            "column_offset" => index,
            "table_scan_executor" => ?self,
            "id_handle" => ?table::decode_int_handle(key).ok(),
            "common_handle" => ?table::decode_common_handle(key).ok(),
            "key" => log_wrappers::Value::key(key),
            "value" => log_wrappers::Value::value(logging_value),
        );
        other_err!(
            "Value required for NOT NULL column with no default (column offset = {})",
            index
        )
    }

    fn check_row_key(&self, key: &[u8]) -> Result<()> {
        if !self.handle_indices.is_empty() {
            table::decode_int_handle(key)?;
        } else if !self.primary_column_ids.is_empty() {
            let mut handle = table::decode_common_handle(key)?;
            for _ in &self.primary_column_ids {
                handle = tidb_query_datatype::codec::datum::split_datum(handle, false)?.1;
            }
        } else {
            table::check_record_key(key)?;
        }
        Ok(())
    }

    fn process_missing_column_field(
        &self,
        index: usize,
        column_id: i64,
        key: &[u8],
        output: &mut BufferVec,
    ) -> Result<()> {
        use tidb_query_datatype::codec::datum;

        // Common-handle values are used only when the stored row omits the
        // field; restored data and explicit NULL retain their precedence.
        if let Some(position) = self
            .primary_column_ids
            .iter()
            .position(|id| self.handle_indices.is_empty() && *id == column_id)
        {
            let mut handle = table::decode_common_handle(key)?;
            for ordinal in 0..=position {
                let (value, remaining) = datum::split_datum(handle, false)?;
                if ordinal == position {
                    output.push(value);
                    return Ok(());
                }
                handle = remaining;
            }
        }
        self.push_default(index, key, None, output)
    }

    /// Fills one output column and reports the first row that failed. Column
    /// metadata and output representation are resolved once for the batch.
    fn process_column(
        &self,
        rows: &[IndexedKvPair],
        index: usize,
        column: &mut LazyBatchColumn,
        scratch: &mut Vec<u8>,
    ) -> std::result::Result<(), (usize, tidb_query_common::Error)> {
        use tidb_query_datatype::codec::{datum, row::v2::V1CompatibleEncoder};

        if self.handle_indices.binary_search(&index).is_ok() {
            let output = column.mut_decoded();
            for (row_index, row) in rows.iter().enumerate() {
                let handle =
                    table::decode_int_handle(row.key()).map_err(|err| (row_index, err.into()))?;
                output.push_int(Some(handle));
            }
            return Ok(());
        }
        match self.column_ids[index] {
            Some(table::EXTRA_PHYSICAL_TABLE_ID_COL_ID) => {
                let output = column.mut_decoded();
                for (row_index, row) in rows.iter().enumerate() {
                    let table_id =
                        table::decode_table_id(row.key()).map_err(|err| (row_index, err.into()))?;
                    output.push_int(Some(table_id));
                }
            }
            Some(EXTRA_COMMIT_TS_COL_ID) => {
                let output = column.mut_decoded();
                for (row_index, row) in rows.iter().enumerate() {
                    let commit_ts = row.commit_ts().ok_or_else(|| {
                        (
                            row_index,
                            other_err!("Query asks for _tidb_commit_ts, but the data is missing"),
                        )
                    })?;
                    output.push_int(Some(commit_ts as i64));
                }
            }
            Some(column_id) => {
                let output = column.mut_raw();
                let field_type = &self.schema[index];
                for (row_index, row) in rows.iter().enumerate() {
                    let RowValue::Columns(value) = row.row_val() else {
                        unreachable!()
                    };
                    match value
                        .cell(column_id, scratch)
                        .map_err(|err| (row_index, err.into()))?
                    {
                        RowCell::Value(value) => output
                            .begin_concat_extend()
                            .write_v2_as_datum(value, field_type)
                            .map_err(|err| (row_index, err.into()))?,
                        RowCell::Null => output.push(datum::DATUM_DATA_NULL),
                        RowCell::Missing => self
                            .process_missing_column_field(index, column_id, row.key(), output)
                            .map_err(|err| (row_index, err))?,
                    }
                }
            }
            None => {
                let output = column.mut_raw();
                for (row_index, row) in rows.iter().enumerate() {
                    self.push_default(index, row.key(), None, output)
                        .map_err(|err| (row_index, err))?;
                }
            }
        }
        Ok(())
    }

    fn process_column_rows(
        &self,
        rows: &[IndexedKvPair],
        columns: &mut LazyBatchColumnVec,
        scratch: &mut Vec<u8>,
    ) -> Result<()> {
        let initial_len = columns.rows_len();
        let mut successful_rows = rows.len();
        let mut error = None;
        for (index, row) in rows.iter().enumerate() {
            if let Err(err) = self.check_row_key(row.key()) {
                successful_rows = index;
                error = Some(err);
                break;
            }
            if let RowValue::Columns(value) = row.row_val() {
                value.set_requested_columns(&self.requested_columns);
            }
        }
        for (index, column) in columns.as_mut_slice().iter_mut().enumerate() {
            if let Err((row_index, err)) =
                self.process_column(&rows[..successful_rows], index, column, scratch)
            {
                successful_rows = row_index;
                error = Some(err);
            }
        }

        if let Some(err) = error {
            // Later columns still fill the successful prefix after one column
            // fails. Earlier columns may already contain additional rows.
            for column in columns.as_mut_slice() {
                column.truncate(initial_len + successful_rows);
            }
            return Err(err);
        }
        Ok(())
    }

    fn process_v1(
        &mut self,
        key: &[u8],
        value: &[u8],
        columns: &mut LazyBatchColumnVec,
        decoded_columns: &mut usize,
    ) -> Result<()> {
        use codec::prelude::NumberDecoder;
        use tidb_query_datatype::codec::datum;
        // The layout of value is: [col_id_1, value_1, col_id_2, value_2, ...]
        // where each element is datum encoded.
        // The column id datum must be in var i64 type.
        let columns_len = columns.columns_len();
        let mut remaining = value;
        while !remaining.is_empty() && *decoded_columns < columns_len {
            if remaining[0] != datum::VAR_INT_FLAG {
                return Err(other_err!(
                    "Unable to decode row: column id must be VAR_INT"
                ));
            }
            remaining = &remaining[1..];
            let column_id = box_try!(remaining.read_var_i64());
            let (val, new_remaining) = datum::split_datum(remaining, false)?;
            // Note: The produced columns may be not in the same length if there is error
            // due to corrupted data. It will be handled in `ScanExecutor`.
            let some_index = self.column_id_index.get(&column_id);
            if let Some(index) = some_index {
                let index = *index;
                if !self.is_column_filled[index] {
                    columns[index].mut_raw().push(val);
                    *decoded_columns += 1;
                    self.is_column_filled[index] = true;
                } else {
                    // This indicates that there are duplicated elements in the row, which is
                    // unexpected. We won't abort the request or overwrite the previous element,
                    // but will output a log anyway.
                    warn!(
                        "Ignored duplicated row datum in table scan";
                        "key" => log_wrappers::Value::key(key),
                        "value" => log_wrappers::Value::value(value),
                        "dup_column_id" => column_id,
                    );
                }
            }
            remaining = new_remaining;
        }
        Ok(())
    }

    fn process_v2(
        &mut self,
        value: &[u8],
        columns: &mut LazyBatchColumnVec,
        decoded_columns: &mut usize,
    ) -> Result<()> {
        use tidb_query_datatype::codec::{
            datum,
            row::v2::{RowSlice, V1CompatibleEncoder},
        };

        let row = RowSlice::from_bytes(value)?;
        for (idx, col_id) in self.column_ids.iter().enumerate() {
            let Some(col_id) = col_id else {
                continue;
            };
            if self.is_column_filled[idx] {
                continue;
            }
            if let Some((start, offset)) = row.search_in_non_null_ids(*col_id)? {
                let mut buffer_to_write = columns[idx].mut_raw().begin_concat_extend();
                buffer_to_write
                    .write_v2_as_datum(&row.values()[start..offset], &self.schema[idx])?;
                *decoded_columns += 1;
                self.is_column_filled[idx] = true;
            } else if row.search_in_null_ids(*col_id) {
                columns[idx].mut_raw().push(datum::DATUM_DATA_NULL);
                *decoded_columns += 1;
                self.is_column_filled[idx] = true;
            } else {
                // This column is missing. It will be filled with default values
                // later.
            }
        }
        Ok(())
    }
}

impl ScanExecutorImpl for TableScanExecutorImpl {
    fn row_value_column_count(&self) -> Option<usize> {
        // Common-handle fields count because stored cells take precedence over
        // values restored from the key.
        Some(self.requested_columns.ids().len())
    }

    fn process_kv_batch(
        &mut self,
        rows: &[IndexedKvPair],
        columns: &mut LazyBatchColumnVec,
    ) -> Result<()> {
        let mut remaining = rows;
        let mut scratch = Vec::new();
        while let Some(row) = remaining.first() {
            if let RowValue::Columns(first) = row.row_val() {
                // Find each source run once for all output columns. A later run
                // can revisit the same block, so keep scan order for direct
                // writes and for the successful prefix on a row error.
                let end = 1 + remaining[1..]
                    .iter()
                    .take_while(|row| match row.row_val() {
                        RowValue::Columns(value) => first.shares_source(value),
                        RowValue::Bytes(_) => false,
                    })
                    .count();
                self.process_column_rows(&remaining[..end], columns, &mut scratch)?;
                remaining = &remaining[end..];
            } else {
                if let Err(err) = self.process_kv_pair(
                    row.key(),
                    row.row_val().try_as_bytes()?,
                    columns,
                    row.commit_ts(),
                ) {
                    columns.truncate_into_equal_length();
                    return Err(err);
                }
                remaining = &remaining[1..];
            }
        }
        Ok(())
    }

    #[inline]
    fn schema(&self) -> &[FieldType] {
        &self.schema
    }

    #[inline]
    fn mut_context(&mut self) -> &mut EvalContext {
        &mut self.context
    }

    /// Constructs empty columns, with PK in decoded format and the rest in raw
    /// format.
    fn build_column_vec(&self, scan_rows: usize) -> LazyBatchColumnVec {
        let columns_len = self.schema.len();
        let mut columns = Vec::with_capacity(columns_len);

        // If there are any PK columns, for each of them, fill non-PK columns before it
        // and push the PK column.
        // For example, consider:
        //                  non-pk non-pk non-pk pk non-pk non-pk pk pk non-pk non-pk
        // handle_indices:                       ^3               ^6 ^7
        // Each turn of the following loop will push this to `columns`:
        // 1st turn: [non-pk, non-pk, non-pk, pk]
        // 2nd turn: [non-pk, non-pk, pk]
        // 3rd turn: [pk]
        let physical_table_id_column_idx = self
            .column_id_index
            .get(&table::EXTRA_PHYSICAL_TABLE_ID_COL_ID)
            .copied();
        let commit_ts_column_idx = self.column_id_index.get(&EXTRA_COMMIT_TS_COL_ID).copied();
        let mut last_index = 0usize;
        for handle_index in &self.handle_indices {
            // `handle_indices` is expected to be sorted.
            assert!(*handle_index >= last_index);

            // Fill last `handle_index - 1` columns.
            for i in last_index..*handle_index {
                if Some(i) == physical_table_id_column_idx || Some(i) == commit_ts_column_idx {
                    columns.push(LazyBatchColumn::decoded_with_capacity_and_tp(
                        scan_rows,
                        EvalType::Int,
                    ));
                } else {
                    columns.push(LazyBatchColumn::raw_with_capacity(scan_rows));
                }
            }

            // For PK handles, we construct a decoded `VectorValue` because it is directly
            // stored as i64, without a datum flag, at the end of key.
            columns.push(LazyBatchColumn::decoded_with_capacity_and_tp(
                scan_rows,
                EvalType::Int,
            ));

            last_index = *handle_index + 1;
        }

        // Then fill remaining columns after the last handle column. If there are no PK
        // columns, the previous loop will be skipped and this loop will be run
        // on 0..columns_len. For the example above, this loop will push:
        // [non-pk, non-pk]
        for i in last_index..columns_len {
            if Some(i) == physical_table_id_column_idx || Some(i) == commit_ts_column_idx {
                columns.push(LazyBatchColumn::decoded_with_capacity_and_tp(
                    scan_rows,
                    EvalType::Int,
                ));
            } else {
                columns.push(LazyBatchColumn::raw_with_capacity(scan_rows));
            }
        }

        assert_eq!(columns.len(), columns_len);
        LazyBatchColumnVec::from(columns)
    }

    fn process_kv_pair(
        &mut self,
        key: &[u8],
        value: &[u8],
        columns: &mut LazyBatchColumnVec,
        commit_ts: Option<u64>,
    ) -> Result<()> {
        use tidb_query_datatype::codec::datum;

        let columns_len = self.schema.len();
        let mut decoded_columns = 0;

        if value.is_empty() || (value.len() == 1 && value[0] == datum::NIL_FLAG) {
            // Do nothing
        } else {
            match value[0] {
                row::v2::CODEC_VERSION => self.process_v2(value, columns, &mut decoded_columns)?,
                _ => self.process_v1(key, value, columns, &mut decoded_columns)?,
            }
        }

        if !self.handle_indices.is_empty() {
            // In this case, An int handle is expected.
            let handle = table::decode_int_handle(key)?;

            for handle_index in &self.handle_indices {
                // TODO: We should avoid calling `push_int` repeatedly. Instead we should
                // specialize a `&mut Vec` first. However it is hard to program
                // due to lifetime restriction.
                if !self.is_column_filled[*handle_index] {
                    columns[*handle_index].mut_decoded().push_int(Some(handle));
                    self.is_column_filled[*handle_index] = true;
                }
            }
        } else if !self.primary_column_ids.is_empty() {
            // Otherwise, if `primary_column_ids` is not empty, we try to extract the values
            // of the columns from the common handle.
            let mut handle = table::decode_common_handle(key)?;
            for primary_id in self.primary_column_ids.iter() {
                let index = self.column_id_index.get(primary_id);
                let (datum, remain) = datum::split_datum(handle, false)?;
                handle = remain;

                // If the column info of the corresponding primary column id is missing, we
                // ignore this slice of the datum.
                if let Some(&index) = index {
                    if !self.is_column_filled[index] {
                        columns[index].mut_raw().push(datum);
                        self.is_column_filled[index] = true;
                    }
                }
            }
        } else {
            table::check_record_key(key)?;
        }

        let some_physical_table_id_column_index = self
            .column_id_index
            .get(&table::EXTRA_PHYSICAL_TABLE_ID_COL_ID);
        if let Some(idx) = some_physical_table_id_column_index {
            let table_id = table::decode_table_id(key)?;
            columns[*idx].mut_decoded().push_int(Some(table_id));
            self.is_column_filled[*idx] = true;
        }

        if let Some(idx) = self.column_id_index.get(&EXTRA_COMMIT_TS_COL_ID) {
            let commit_ts = commit_ts.ok_or_else(|| {
                other_err!("Query asks for _tidb_commit_ts, but the data is missing")
            })?;
            columns[*idx].mut_decoded().push_int(Some(commit_ts as i64));
            self.is_column_filled[*idx] = true;
        }

        // Some fields may be missing in the row, we push corresponding default value to
        // make all columns in same length.
        for i in 0..columns_len {
            if !self.is_column_filled[i] {
                // Missing fields must not be a primary key, so it must be
                // `LazyBatchColumn::raw`.

                self.push_default(i, key, Some(value), columns[i].mut_raw())?;
            } else {
                // Reset to not-filled, prepare for next function call.
                self.is_column_filled[i] = false;
            }
        }

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::{iter, sync::Arc};

    use api_version::ApiV1;
    use futures::executor::block_on;
    use kvproto::coprocessor::KeyRange;
    use tidb_query_common::{
        execute_stats::*, storage::test_fixture::FixtureStorage, util::convert_to_prefix_next,
    };
    use tidb_query_datatype::{
        Collation, EvalType, FieldTypeAccessor, FieldTypeTp,
        codec::{Datum, batch::LazyBatchColumnVec, data_type::*, datum, table},
        expr::EvalConfig,
    };
    use tipb::{ColumnInfo, FieldType};

    use super::*;

    /// Test Helper for normal test with fixed schema and data.
    /// Table Schema:  ID (INT, PK),   Foo (INT),     Bar (FLOAT, Default 4.5)
    /// Column id:     1,              2,             4
    /// Column offset: 0,              1,             2
    /// Table Data:    1,              10,            5.2
    ///                3,              -5,            NULL
    ///                4,              NULL,          4.5 (DEFAULT)
    ///                5,              NULL,          0.1
    ///                6,              NULL,          4.5 (DEFAULT)
    struct TableScanTestHelper {
        // ID(INT,PK), Foo(INT), Bar(Float,Default 4.5)
        pub data: Vec<(i64, Option<i64>, Option<Real>)>,
        pub table_id: i64,
        pub columns_info: Vec<ColumnInfo>,
        pub field_types: Vec<FieldType>,
        pub store: FixtureStorage,
    }

    impl TableScanTestHelper {
        /// create the TableScanTestHelper with fixed schema and data.
        fn new() -> TableScanTestHelper {
            const TABLE_ID: i64 = 7;
            // [(row_id, columns)] where each column: (column id, datum)
            let data = [
                (
                    1,
                    vec![
                        // A full row.
                        (2, Datum::I64(10)),
                        (4, Datum::F64(5.2)),
                    ],
                ),
                (
                    3,
                    vec![
                        (4, Datum::Null),
                        // Bar column is null, even if default value is provided the final result
                        // should be null.
                        (2, Datum::I64(-5)),
                        // Orders should not matter.
                    ],
                ),
                (
                    4,
                    vec![
                        (2, Datum::Null),
                        // Bar column is missing, default value should be used.
                    ],
                ),
                (
                    5,
                    vec![
                        // Foo column is missing, NULL should be used.
                        (4, Datum::F64(0.1)),
                    ],
                ),
                (
                    6,
                    vec![
                        // Empty row
                    ],
                ),
            ];

            let expect_rows = vec![
                (1, Some(10), Real::new(5.2).ok()),
                (3, Some(-5), None),
                (4, None, Real::new(4.5).ok()),
                (5, None, Real::new(0.1).ok()),
                (6, None, Real::new(4.5).ok()),
            ];

            let mut ctx = EvalContext::default();

            // The column info for each column in `data`.
            let columns_info = vec![
                {
                    let mut ci = ColumnInfo::default();
                    ci.as_mut_accessor().set_tp(FieldTypeTp::LongLong);
                    ci.set_pk_handle(true);
                    ci.set_column_id(1);
                    ci
                },
                {
                    let mut ci = ColumnInfo::default();
                    ci.as_mut_accessor().set_tp(FieldTypeTp::LongLong);
                    ci.set_column_id(2);
                    ci
                },
                {
                    let mut ci = ColumnInfo::default();
                    ci.as_mut_accessor().set_tp(FieldTypeTp::Double);
                    ci.set_column_id(4);
                    ci.set_default_val(datum::encode_value(&mut ctx, &[Datum::F64(4.5)]).unwrap());
                    ci
                },
            ];

            let field_types = vec![
                FieldTypeTp::LongLong.into(),
                FieldTypeTp::LongLong.into(),
                FieldTypeTp::Double.into(),
            ];

            let store = {
                let kv: Vec<_> = data
                    .iter()
                    .map(|(row_id, columns)| {
                        let key = table::encode_row_key(TABLE_ID, *row_id);
                        let value = {
                            let row = columns.iter().map(|(_, datum)| datum.clone()).collect();
                            let col_ids: Vec<_> = columns.iter().map(|(id, _)| *id).collect();
                            table::encode_row(&mut ctx, row, &col_ids).unwrap()
                        };
                        (key, value)
                    })
                    .collect();
                FixtureStorage::from(kv)
            };

            TableScanTestHelper {
                data: expect_rows,
                table_id: TABLE_ID,
                columns_info,
                field_types,
                store,
            }
        }

        /// The point range representation for each row in `data`.
        fn point_ranges(&self) -> Vec<KeyRange> {
            self.data
                .iter()
                .map(|(row_id, ..)| {
                    let mut r = KeyRange::default();
                    r.set_start(table::encode_row_key(self.table_id, *row_id));
                    r.set_end(r.get_start().to_vec());
                    convert_to_prefix_next(r.mut_end());
                    r
                })
                .collect()
        }

        /// Returns whole table's ranges which include point range and non-point
        /// range.
        fn mixed_ranges_for_whole_table(&self) -> Vec<KeyRange> {
            vec![
                self.table_range(i64::MIN, 3),
                {
                    let mut r = KeyRange::default();
                    r.set_start(table::encode_row_key(self.table_id, 3));
                    r.set_end(r.get_start().to_vec());
                    convert_to_prefix_next(r.mut_end());
                    r
                },
                self.table_range(4, i64::MAX),
            ]
        }

        fn store(&self) -> FixtureStorage {
            self.store.clone()
        }

        /// index of pk in self.columns_info.
        fn idx_pk(&self) -> usize {
            0
        }

        fn columns_info_by_idx(&self, col_index: &[usize]) -> Vec<ColumnInfo> {
            col_index
                .iter()
                .map(|id| self.columns_info[*id].clone())
                .collect()
        }

        /// Get column's field type by the index in self.columns_info.
        fn get_field_type(&self, col_idx: usize) -> &FieldType {
            &self.field_types[col_idx]
        }

        /// Returns the range for handle in [start_id,end_id)
        fn table_range(&self, start_id: i64, end_id: i64) -> KeyRange {
            let mut range = KeyRange::default();
            range.set_start(table::encode_row_key(self.table_id, start_id));
            range.set_end(table::encode_row_key(self.table_id, end_id));
            range
        }

        /// Returns the range for the whole table.
        fn whole_table_range(&self) -> KeyRange {
            self.table_range(i64::MIN, i64::MAX)
        }

        /// Returns the values start from `start_row` limit `rows`.
        fn get_expect_values_by_range(&self, start_row: usize, rows: usize) -> Vec<VectorValue> {
            let mut pks = VectorValue::with_capacity(self.data.len(), EvalType::Int);
            let mut foos = VectorValue::with_capacity(self.data.len(), EvalType::Int);
            let mut bars = VectorValue::with_capacity(self.data.len(), EvalType::Real);
            assert!(start_row + rows <= self.data.len());
            for id in start_row..start_row + rows {
                let (handle, foo, bar) = self.data[id];
                pks.push_int(Some(handle));
                foos.push_int(foo);
                bars.push_real(bar);
            }
            vec![pks, foos, bars]
        }

        /// check whether the data of columns in `col_idxs` are as expected.
        /// col_idxs: the idx of column which the `columns` included.
        fn expect_table_values(
            &self,
            col_idxs: &[usize],
            start_row: usize,
            expect_rows: usize,
            mut columns: LazyBatchColumnVec,
        ) {
            let values = self.get_expect_values_by_range(start_row, expect_rows);
            assert_eq!(columns.columns_len(), col_idxs.len());
            assert_eq!(columns.rows_len(), expect_rows);
            for id in 0..col_idxs.len() {
                let col_idx = col_idxs[id];
                if col_idx == self.idx_pk() {
                    assert!(columns[id].is_decoded());
                } else {
                    assert!(columns[id].is_raw());
                    columns[id]
                        .ensure_all_decoded_for_test(
                            &mut EvalContext::default(),
                            self.get_field_type(col_idx),
                        )
                        .unwrap();
                }
                assert_eq!(columns[id].decoded(), &values[col_idx]);
            }
        }
    }

    fn new_table_scan(columns_info: Vec<ColumnInfo>) -> TableScan {
        let mut table_scan = TableScan::default();
        table_scan.set_columns(columns_info.into());
        table_scan
    }

    #[test]
    fn test_skip_scan_over_common_handle_uses_primary_key_order() {
        let columns = [2, 1].map(|id| {
            let mut column = ColumnInfo::default();
            column.set_column_id(id);
            column.as_mut_accessor().set_tp(FieldTypeTp::LongLong);
            column
        });
        let mut scan = new_table_scan(columns.to_vec());
        scan.set_primary_column_ids(vec![1, 2]);
        scan.set_desc(true);
        scan.mut_skip_scan().set_prefix_column_count(1);

        let mut ctx = EvalContext::default();
        let rows = [[1, 10], [1, 20], [2, 30]].map(|[a, b]| {
            let handle = datum::encode_key(&mut ctx, &[Datum::I64(a), Datum::I64(b)]).unwrap();
            (table::encode_common_handle_row_key(42, &handle), vec![])
        });
        let mut range = KeyRange::default();
        range.set_start(table::encode_common_handle_row_key(42, &[]));
        range.set_end(table::encode_common_handle_row_key(43, &[]));
        let mut executor = BatchTableScanExecutor::<_, ApiV1>::new(
            FixtureStorage::from(rows.to_vec()),
            Arc::new(EvalConfig::default()),
            scan,
            vec![range],
            None,
            true,
            ScanRescheduleOptions::default(),
        )
        .unwrap();
        assert!(executor.sample_rows(0.5).is_err());
        let mut batch = block_on(executor.next_batch(3));
        assert_eq!(batch.is_drained.unwrap(), BatchExecIsDrain::Drain);
        for column in &mut batch.physical_columns[..2] {
            column
                .ensure_all_decoded_for_test(&mut ctx, &FieldTypeTp::LongLong.into())
                .unwrap();
        }
        assert_eq!(
            batch.physical_columns[0].decoded().to_int_vec(),
            &[Some(30), Some(20)]
        );
        assert_eq!(
            batch.physical_columns[1].decoded().to_int_vec(),
            &[Some(2), Some(1)]
        );
    }

    /// test basic `tablescan` with ranges,
    /// `col_idxs`: idxs of columns used in scan.
    /// `batch_expect_rows`: `expect_rows` used in `next_batch`.
    fn test_basic_scan(
        helper: &TableScanTestHelper,
        ranges: Vec<KeyRange>,
        col_idxs: &[usize],
        batch_expect_rows: &[usize],
    ) {
        let columns_info = helper.columns_info_by_idx(col_idxs);
        let table_scan = new_table_scan(columns_info);
        let mut executor = BatchTableScanExecutor::<_, ApiV1>::new(
            helper.store(),
            Arc::new(EvalConfig::default()),
            table_scan,
            ranges,
            None,
            true,
            ScanRescheduleOptions::default(),
        )
        .unwrap();

        let total_rows = helper.data.len();
        let mut start_row = 0;
        for expect_rows in batch_expect_rows {
            let expect_rows = *expect_rows;
            let expect_drained = start_row + expect_rows > total_rows;
            let result = block_on(executor.next_batch(expect_rows));
            assert_eq!(result.is_drained.as_ref().unwrap().stop(), expect_drained);
            if expect_drained {
                // all remaining rows are fetched
                helper.expect_table_values(
                    col_idxs,
                    start_row,
                    total_rows - start_row,
                    result.physical_columns,
                );
                return;
            }
            // we should get expect_rows in this case.
            helper.expect_table_values(col_idxs, start_row, expect_rows, result.physical_columns);
            start_row += expect_rows;
        }
    }

    #[test]
    fn test_basic() {
        let helper = TableScanTestHelper::new();
        // ranges to scan in each test case
        let test_ranges = vec![
            helper.point_ranges(),                 // point scan
            vec![helper.whole_table_range()],      // range scan
            helper.mixed_ranges_for_whole_table(), // mixed range scan and point scan
        ];
        // cols to scan in each test case.
        let test_cols = vec![
            // scan single column
            vec![0],
            vec![1],
            vec![2],
            // scan multiple columns
            vec![0, 1],
            vec![0, 2],
            vec![1, 2],
            // PK is the last column in schema
            vec![2, 1, 0],
            // PK is the first column in schema
            vec![0, 1, 2],
            // PK is in the middle of the schema
            vec![1, 0, 2],
        ];
        // expect_rows used in next_batch for each test case.
        let test_batch_rows = vec![
            // Fetched multiple times but totally it fetched exactly the same number of rows
            // (so that it will be drained next time and at that time no row will be get).
            vec![1, 1, 1, 1, 1, 1],
            vec![1, 2, 2, 2],
            // Fetch a lot of rows once.
            vec![10, 10],
        ];

        for ranges in test_ranges {
            for cols in &test_cols {
                for batch_expect_rows in &test_batch_rows {
                    test_basic_scan(&helper, ranges.clone(), cols, batch_expect_rows);
                }
            }
        }
    }

    #[test]
    fn test_analyze_row_sampling() {
        let helper = TableScanTestHelper::new();
        for selected in [false, true] {
            let mut executor = BatchTableScanExecutor::<_, ApiV1>::new(
                helper.store(),
                Arc::new(EvalConfig::default()),
                new_table_scan(helper.columns_info.clone()),
                helper.mixed_ranges_for_whole_table(),
                None,
                true,
                ScanRescheduleOptions::default(),
            )
            .unwrap();
            executor.sample_rows(u8::from(selected) as f64).unwrap();
            let mut count = 0;
            loop {
                let result = block_on(executor.next_batch(2));
                let mut stats = ExecuteStats::new(0);
                executor.collect_exec_stats(&mut stats);
                let visible_rows: usize = stats.scanned_rows_per_range.iter().sum();
                // Even a batch with no selected rows must make bounded progress.
                assert!(visible_rows <= 2);
                if selected {
                    helper.expect_table_values(
                        &[0, 1, 2],
                        count,
                        visible_rows,
                        result.physical_columns,
                    );
                } else {
                    assert!(result.logical_rows.is_empty());
                }
                count += visible_rows;
                if result.is_drained.unwrap().stop() {
                    break;
                }
            }
            assert_eq!(count, helper.data.len());
        }
    }

    #[test]
    fn test_execution_summary() {
        let helper = TableScanTestHelper::new();
        let table_scan = new_table_scan(helper.columns_info.clone());
        let mut executor = BatchTableScanExecutor::<_, ApiV1>::new(
            helper.store(),
            Arc::new(EvalConfig::default()),
            table_scan,
            vec![helper.whole_table_range()],
            None,
            true,
            ScanRescheduleOptions::default(),
        )
        .unwrap()
        .collect_summary(1);

        block_on(executor.next_batch(1));
        block_on(executor.next_batch(2));

        let mut s = ExecuteStats::new(2);
        executor.collect_exec_stats(&mut s);

        assert_eq!(s.scanned_rows_per_range.len(), 1);
        assert_eq!(s.scanned_rows_per_range[0], 3);
        // 0 remains Default because our output index is 1
        assert_eq!(s.summary_per_executor[0], ExecSummary::default());
        let exec_summary = s.summary_per_executor[1];
        assert_eq!(3, exec_summary.num_produced_rows);
        assert_eq!(2, exec_summary.num_iterations);

        executor.collect_exec_stats(&mut s);

        // Collected statistics remain unchanged because of no newly generated delta
        // statistics.
        assert_eq!(s.scanned_rows_per_range.len(), 2);
        assert_eq!(s.scanned_rows_per_range[0], 3);
        assert_eq!(s.scanned_rows_per_range[1], 0);
        assert_eq!(s.summary_per_executor[0], ExecSummary::default());
        let exec_summary = s.summary_per_executor[1];
        assert_eq!(3, exec_summary.num_produced_rows);
        assert_eq!(2, exec_summary.num_iterations);

        // Reset collected statistics so that now we will only collect statistics in
        // this round.
        s.clear();
        block_on(executor.next_batch(10));
        executor.collect_exec_stats(&mut s);

        assert_eq!(s.scanned_rows_per_range.len(), 1);
        assert_eq!(s.scanned_rows_per_range[0], 2);
        assert_eq!(s.summary_per_executor[0], ExecSummary::default());
        let exec_summary = s.summary_per_executor[1];
        assert_eq!(2, exec_summary.num_produced_rows);
        assert_eq!(1, exec_summary.num_iterations);
    }

    #[test]
    fn test_corrupted_data() {
        const TABLE_ID: i64 = 5;

        let columns_info = vec![
            {
                let mut ci = ColumnInfo::default();
                ci.as_mut_accessor().set_tp(FieldTypeTp::LongLong);
                ci.set_pk_handle(true);
                ci.set_column_id(1);
                ci
            },
            {
                let mut ci = ColumnInfo::default();
                ci.as_mut_accessor().set_tp(FieldTypeTp::LongLong);
                ci.set_column_id(2);
                ci
            },
            {
                let mut ci = ColumnInfo::default();
                ci.as_mut_accessor().set_tp(FieldTypeTp::LongLong);
                ci.set_column_id(3);
                ci
            },
        ];
        let schema = [
            FieldTypeTp::LongLong.into(),
            FieldTypeTp::LongLong.into(),
            FieldTypeTp::LongLong.into(),
        ];

        let mut ctx = EvalContext::default();
        let mut kv = vec![];
        {
            // row 0, which is not corrupted
            let key = table::encode_row_key(TABLE_ID, 0);
            let value =
                table::encode_row(&mut ctx, vec![Datum::I64(5), Datum::I64(7)], &[2, 3]).unwrap();
            kv.push((key, value));
        }
        {
            // row 1, which is not corrupted
            let key = table::encode_row_key(TABLE_ID, 1);
            let value = vec![];
            kv.push((key, value));
        }
        {
            // row 2, which is partially corrupted
            let key = table::encode_row_key(TABLE_ID, 2);
            let mut value =
                table::encode_row(&mut ctx, vec![Datum::I64(5), Datum::I64(7)], &[2, 3]).unwrap();
            // resize the value to make it partially corrupted
            value.truncate(value.len() - 3);
            kv.push((key, value));
        }
        {
            // row 3, which is totally corrupted due to invalid datum flag for column id
            let key = table::encode_row_key(TABLE_ID, 3);
            // this datum flag does not exist
            let value = vec![255];
            kv.push((key, value));
        }
        {
            // row 4, which is totally corrupted due to missing datum for column value
            let key = table::encode_row_key(TABLE_ID, 4);
            let value = datum::encode_value(&mut ctx, &[Datum::I64(2)]).unwrap(); // col_id = 2
            kv.push((key, value));
        }

        let key_range_point: Vec<_> = kv
            .iter()
            .enumerate()
            .map(|(index, _)| {
                let mut r = KeyRange::default();
                r.set_start(table::encode_row_key(TABLE_ID, index as i64));
                r.set_end(r.get_start().to_vec());
                convert_to_prefix_next(r.mut_end());
                r
            })
            .collect();

        let store = FixtureStorage::from(kv);

        // For row 0 + row 1 + (row 2 ~ row 4), we should only get row 0, row 1 and an
        // error.
        for corrupted_row_index in 2..=4 {
            let table_scan = new_table_scan(columns_info.clone());
            let mut executor = BatchTableScanExecutor::<_, ApiV1>::new(
                store.clone(),
                Arc::new(EvalConfig::default()),
                table_scan,
                vec![
                    key_range_point[0].clone(),
                    key_range_point[1].clone(),
                    key_range_point[corrupted_row_index].clone(),
                ],
                None,
                true,
                ScanRescheduleOptions::default(),
            )
            .unwrap();

            let mut result = block_on(executor.next_batch(10));
            result.is_drained.unwrap_err();
            assert_eq!(result.physical_columns.columns_len(), 3);
            assert_eq!(result.physical_columns.rows_len(), 2);
            assert!(result.physical_columns[0].is_decoded());
            assert_eq!(
                result.physical_columns[0].decoded().to_int_vec(),
                &[Some(0), Some(1)]
            );
            assert!(result.physical_columns[1].is_raw());
            result.physical_columns[1]
                .ensure_all_decoded_for_test(&mut ctx, &schema[1])
                .unwrap();
            assert_eq!(
                result.physical_columns[1].decoded().to_int_vec(),
                &[Some(5), None]
            );
            assert!(result.physical_columns[2].is_raw());
            result.physical_columns[2]
                .ensure_all_decoded_for_test(&mut ctx, &schema[2])
                .unwrap();
            assert_eq!(
                result.physical_columns[2].decoded().to_int_vec(),
                &[Some(7), None]
            );
        }
    }

    #[test]
    fn test_locked_data() {
        const TABLE_ID: i64 = 42;

        let columns_info = vec![
            {
                let mut ci = ColumnInfo::default();
                ci.as_mut_accessor().set_tp(FieldTypeTp::LongLong);
                ci.set_pk_handle(true);
                ci.set_column_id(1);
                ci
            },
            {
                let mut ci = ColumnInfo::default();
                ci.as_mut_accessor().set_tp(FieldTypeTp::LongLong);
                ci.set_column_id(2);
                ci
            },
        ];
        let schema = vec![FieldTypeTp::LongLong.into(), FieldTypeTp::LongLong.into()];

        let mut ctx = EvalContext::default();
        let mut kv = vec![];
        {
            // row 0: ok
            let key = table::encode_row_key(TABLE_ID, 0);
            let value = table::encode_row(&mut ctx, vec![Datum::I64(7)], &[2]).unwrap();
            kv.push((key, Ok(value)));
        }
        {
            // row 1: storage error
            let key = table::encode_row_key(TABLE_ID, 1);
            let value: std::result::Result<
                _,
                Box<dyn Send + Sync + Fn() -> tidb_query_common::error::StorageError>,
            > = Err(Box::new(|| anyhow::Error::msg("locked").into()));
            kv.push((key, value));
        }
        {
            // row 2: not locked
            let key = table::encode_row_key(TABLE_ID, 2);
            let value = table::encode_row(&mut ctx, vec![Datum::I64(5)], &[2]).unwrap();
            kv.push((key, Ok(value)));
        }

        let key_range_point: Vec<_> = kv
            .iter()
            .enumerate()
            .map(|(index, _)| {
                let mut r = KeyRange::default();
                r.set_start(table::encode_row_key(TABLE_ID, index as i64));
                r.set_end(r.get_start().to_vec());
                convert_to_prefix_next(r.mut_end());
                r
            })
            .collect();

        let store = FixtureStorage::new(kv.into_iter().collect());

        // Case 1: row 0 + row 1 + row 2
        // We should get row 0 and error because no further rows should be scanned when
        // there is an error.
        {
            let table_scan = new_table_scan(columns_info.clone());
            let mut executor = BatchTableScanExecutor::<_, ApiV1>::new(
                store.clone(),
                Arc::new(EvalConfig::default()),
                table_scan,
                vec![
                    key_range_point[0].clone(),
                    key_range_point[1].clone(),
                    key_range_point[2].clone(),
                ],
                None,
                true,
                ScanRescheduleOptions::default(),
            )
            .unwrap();

            let mut result = block_on(executor.next_batch(10));
            result.is_drained.unwrap_err();
            assert_eq!(result.physical_columns.columns_len(), 2);
            assert_eq!(result.physical_columns.rows_len(), 1);
            assert!(result.physical_columns[0].is_decoded());
            assert_eq!(
                result.physical_columns[0].decoded().to_int_vec(),
                &[Some(0)]
            );
            assert!(result.physical_columns[1].is_raw());
            result.physical_columns[1]
                .ensure_all_decoded_for_test(&mut ctx, &schema[1])
                .unwrap();
            assert_eq!(
                result.physical_columns[1].decoded().to_int_vec(),
                &[Some(7)]
            );
        }

        // Case 1b: row 0 + row 1 + row 2
        // We should get row 0 and error because no further rows should be scanned when
        // there is an error. With EXTRA_PHYSICAL_TABLE_ID_COL
        {
            let mut columns_info = columns_info.clone();
            columns_info.push({
                let mut ci = ColumnInfo::default();
                ci.as_mut_accessor().set_tp(FieldTypeTp::LongLong);
                ci.set_column_id(table::EXTRA_PHYSICAL_TABLE_ID_COL_ID);
                ci
            });
            let mut schema = schema.clone();
            schema.push(FieldTypeTp::LongLong.into());
            let table_scan = new_table_scan(columns_info);
            let mut executor = BatchTableScanExecutor::<_, ApiV1>::new(
                store.clone(),
                Arc::new(EvalConfig::default()),
                table_scan,
                vec![
                    key_range_point[0].clone(),
                    key_range_point[1].clone(),
                    key_range_point[2].clone(),
                ],
                None,
                true,
                ScanRescheduleOptions::default(),
            )
            .unwrap();

            let mut result = block_on(executor.next_batch(10));
            result.is_drained.unwrap_err();
            assert_eq!(result.physical_columns.columns_len(), 3);
            assert_eq!(result.physical_columns.rows_len(), 1);
            assert!(result.physical_columns[0].is_decoded());
            assert_eq!(
                result.physical_columns[0].decoded().to_int_vec(),
                &[Some(0)]
            );
            assert!(result.physical_columns[1].is_raw());
            result.physical_columns[1]
                .ensure_all_decoded_for_test(&mut ctx, &schema[1])
                .unwrap();
            assert_eq!(
                result.physical_columns[1].decoded().to_int_vec(),
                &[Some(7)]
            );
            assert!(result.physical_columns[2].is_decoded());
            assert_eq!(
                result.physical_columns[2].decoded().to_int_vec(),
                &[Some(TABLE_ID)]
            );
        }

        // Let's also repeat case 1 for smaller batch size
        {
            let table_scan = new_table_scan(columns_info.clone());
            let mut executor = BatchTableScanExecutor::<_, ApiV1>::new(
                store.clone(),
                Arc::new(EvalConfig::default()),
                table_scan,
                vec![
                    key_range_point[0].clone(),
                    key_range_point[1].clone(),
                    key_range_point[2].clone(),
                ],
                None,
                true,
                ScanRescheduleOptions::default(),
            )
            .unwrap();

            let mut result = block_on(executor.next_batch(1));
            result.is_drained.unwrap();
            assert_eq!(result.physical_columns.columns_len(), 2);
            assert_eq!(result.physical_columns.rows_len(), 1);
            assert!(result.physical_columns[0].is_decoded());
            assert_eq!(
                result.physical_columns[0].decoded().to_int_vec(),
                &[Some(0)]
            );
            assert!(result.physical_columns[1].is_raw());
            result.physical_columns[1]
                .ensure_all_decoded_for_test(&mut ctx, &schema[1])
                .unwrap();
            assert_eq!(
                result.physical_columns[1].decoded().to_int_vec(),
                &[Some(7)]
            );

            let result = block_on(executor.next_batch(1));
            result.is_drained.unwrap_err();
            assert_eq!(result.physical_columns.columns_len(), 2);
            assert_eq!(result.physical_columns.rows_len(), 0);
        }

        // Case 2: row 1 + row 2
        // We should get error and no row, for the same reason as above.
        {
            let table_scan = new_table_scan(columns_info.clone());
            let mut executor = BatchTableScanExecutor::<_, ApiV1>::new(
                store.clone(),
                Arc::new(EvalConfig::default()),
                table_scan,
                vec![key_range_point[1].clone(), key_range_point[2].clone()],
                None,
                true,
                ScanRescheduleOptions::default(),
            )
            .unwrap();

            let result = block_on(executor.next_batch(10));
            result.is_drained.unwrap_err();
            assert_eq!(result.physical_columns.columns_len(), 2);
            assert_eq!(result.physical_columns.rows_len(), 0);
        }

        // Case 3: row 2 + row 0
        // We should get row 2 and row 0. There is no error.
        {
            let table_scan = new_table_scan(columns_info.clone());
            let mut executor = BatchTableScanExecutor::<_, ApiV1>::new(
                store.clone(),
                Arc::new(EvalConfig::default()),
                table_scan,
                vec![key_range_point[2].clone(), key_range_point[0].clone()],
                None,
                true,
                ScanRescheduleOptions::default(),
            )
            .unwrap();

            let mut result = block_on(executor.next_batch(10));
            result.is_drained.unwrap();
            assert_eq!(result.physical_columns.columns_len(), 2);
            assert_eq!(result.physical_columns.rows_len(), 2);
            assert!(result.physical_columns[0].is_decoded());
            assert_eq!(
                result.physical_columns[0].decoded().to_int_vec(),
                &[Some(2), Some(0)]
            );
            assert!(result.physical_columns[1].is_raw());
            result.physical_columns[1]
                .ensure_all_decoded_for_test(&mut ctx, &schema[1])
                .unwrap();
            assert_eq!(
                result.physical_columns[1].decoded().to_int_vec(),
                &[Some(5), Some(7)]
            );
        }

        // Case 4: row 1
        // We should get error.
        {
            let table_scan = new_table_scan(columns_info.clone());
            let mut executor = BatchTableScanExecutor::<_, ApiV1>::new(
                store,
                Arc::new(EvalConfig::default()),
                table_scan,
                vec![key_range_point[1].clone()],
                None,
                true,
                ScanRescheduleOptions::default(),
            )
            .unwrap();

            let result = block_on(executor.next_batch(10));
            result.is_drained.unwrap_err();
            assert_eq!(result.physical_columns.columns_len(), 2);
            assert_eq!(result.physical_columns.rows_len(), 0);
        }
    }

    fn test_multi_handle_column_impl(columns_is_pk: &[bool]) {
        const TABLE_ID: i64 = 42;

        // This test makes a pk column with id = 1 and non-pk columns with id
        // in 10 to 10 + columns_is_pk.len().
        // PK columns will be set to column 1 and others will be set to column 10 + i,
        // where i is the index of each column.

        let mut columns_info = Vec::new();
        for (i, is_pk) in columns_is_pk.iter().enumerate() {
            let mut ci = ColumnInfo::default();
            ci.as_mut_accessor().set_tp(FieldTypeTp::LongLong);
            ci.set_pk_handle(*is_pk);
            ci.set_column_id(if *is_pk { 1 } else { i as i64 + 10 });
            columns_info.push(ci);
        }

        let mut schema = Vec::new();
        schema.resize(columns_is_pk.len(), FieldTypeTp::LongLong.into());

        let key = table::encode_row_key(TABLE_ID, 1);
        let col_ids = (10..10 + schema.len() as i64).collect::<Vec<_>>();
        let row = col_ids.iter().map(|i| Datum::I64(*i)).collect();
        let value = table::encode_row(&mut EvalContext::default(), row, &col_ids).unwrap();

        let mut key_range = KeyRange::default();
        key_range.set_start(table::encode_row_key(TABLE_ID, i64::MIN));
        key_range.set_end(table::encode_row_key(TABLE_ID, i64::MAX));

        let store = FixtureStorage::new(iter::once((key, (Ok(value)))).collect());

        let table_scan = new_table_scan(columns_info);
        let mut executor = BatchTableScanExecutor::<_, ApiV1>::new(
            store,
            Arc::new(EvalConfig::default()),
            table_scan,
            vec![key_range],
            None,
            true,
            ScanRescheduleOptions::default(),
        )
        .unwrap();

        let mut result = block_on(executor.next_batch(10));
        assert!(result.is_drained.unwrap().stop());
        assert_eq!(result.logical_rows.len(), 1);
        assert_eq!(result.physical_columns.columns_len(), columns_is_pk.len());
        for i in 0..columns_is_pk.len() {
            result.physical_columns[i]
                .ensure_all_decoded_for_test(&mut EvalContext::default(), &schema[i])
                .unwrap();
            if columns_is_pk[i] {
                assert_eq!(
                    result.physical_columns[i].decoded().to_int_vec(),
                    &[Some(1)]
                );
            } else {
                assert_eq!(
                    result.physical_columns[i].decoded().to_int_vec(),
                    &[Some(i as i64 + 10)]
                );
            }
        }
    }

    #[test]
    fn test_multi_handle_column() {
        test_multi_handle_column_impl(&[true]);
        test_multi_handle_column_impl(&[false]);
        test_multi_handle_column_impl(&[true, false]);
        test_multi_handle_column_impl(&[false, true]);
        test_multi_handle_column_impl(&[true, true]);
        test_multi_handle_column_impl(&[true, false, true]);
        test_multi_handle_column_impl(&[
            false, false, false, true, false, false, true, true, false, false,
        ]);
    }

    #[derive(Copy, Clone)]
    struct VarcharColumn {
        is_primary: bool,
        prefix_len: usize,
    }

    fn test_prefix_column_handle_impl(columns: &[VarcharColumn]) {
        const TABLE_ID: i64 = 2333;
        let mut columns_info = vec![];
        let mut schema = vec![];
        let mut handle = vec![];
        let mut primary_column_ids = vec![];
        let mut primary_prefix_column_ids = vec![];
        let column_ids = (0..columns.len() as i64).collect::<Vec<_>>();
        let mut row = vec![];
        let mut column_bytes_val = vec![];

        for (i, &column) in columns.iter().enumerate() {
            let VarcharColumn {
                is_primary,
                prefix_len,
            } = column;

            let mut ci = ColumnInfo::default();
            ci.set_column_id(i as i64);
            ci.as_mut_accessor().set_tp(FieldTypeTp::VarChar);
            columns_info.push(ci);
            schema.push(FieldTypeTp::VarChar.into());

            if is_primary {
                let str_val = i.to_string() + "0000";
                let row_val = str_val.as_bytes();
                let idx_val = if prefix_len > 0 {
                    primary_prefix_column_ids.push(i as i64);
                    &row_val[..prefix_len]
                } else {
                    row_val
                };
                handle.push(Datum::Bytes(idx_val.to_vec()));
                primary_column_ids.push(i as i64);
                row.push(Datum::Bytes(row_val.to_vec()));
                column_bytes_val.push(str_val);
            } else {
                row.push(Datum::Bytes(i.to_string().as_bytes().to_vec()));
                column_bytes_val.push(i.to_string());
            }
        }

        let handle = datum::encode_key(&mut EvalContext::default(), &handle).unwrap();
        let key = table::encode_common_handle_row_key(TABLE_ID, &handle);
        let value = table::encode_row(&mut EvalContext::default(), row, &column_ids).unwrap();

        // Constructs a range that includes the constructed key.
        let mut key_range = KeyRange::default();
        let begin = table::encode_common_handle_row_key(TABLE_ID - 1, &handle);
        let end = table::encode_common_handle_row_key(TABLE_ID + 1, &handle);
        key_range.set_start(begin);
        key_range.set_end(end);

        let store = FixtureStorage::new(iter::once((key, (Ok(value)))).collect());
        let mut table_scan = new_table_scan(columns_info);
        table_scan.set_primary_column_ids(primary_column_ids);
        table_scan.set_primary_prefix_column_ids(primary_prefix_column_ids);
        let mut executor = BatchTableScanExecutor::<_, ApiV1>::new(
            store,
            Arc::new(EvalConfig::default()),
            table_scan,
            vec![key_range],
            None,
            true,
            ScanRescheduleOptions::default(),
        )
        .unwrap();

        let mut result = block_on(executor.next_batch(10));
        assert!(result.is_drained.unwrap().stop());
        assert_eq!(result.logical_rows.len(), 1);

        // We expect we fill the primary column with the value embedded in the common
        // handle.
        for i in 0..result.physical_columns.columns_len() {
            result.physical_columns[i]
                .ensure_all_decoded_for_test(&mut EvalContext::default(), &schema[i])
                .unwrap();

            assert_eq!(
                result.physical_columns[i].decoded().to_bytes_vec(),
                &[Some(column_bytes_val[i].as_bytes().to_vec())],
            );
        }
    }

    #[test]
    fn test_prefix_column_handle() {
        test_prefix_column_handle_impl(&[
            VarcharColumn {
                is_primary: true,
                prefix_len: 0,
            },
            VarcharColumn {
                is_primary: false,
                prefix_len: 0,
            },
        ]);

        test_prefix_column_handle_impl(&[
            VarcharColumn {
                is_primary: true,
                prefix_len: 1,
            },
            VarcharColumn {
                is_primary: false,
                prefix_len: 0,
            },
        ]);

        test_prefix_column_handle_impl(&[
            VarcharColumn {
                is_primary: true,
                prefix_len: 1,
            },
            VarcharColumn {
                is_primary: true,
                prefix_len: 1,
            },
            VarcharColumn {
                is_primary: false,
                prefix_len: 0,
            },
        ]);

        test_prefix_column_handle_impl(&[
            VarcharColumn {
                is_primary: true,
                prefix_len: 1,
            },
            VarcharColumn {
                is_primary: true,
                prefix_len: 0,
            },
            VarcharColumn {
                is_primary: false,
                prefix_len: 0,
            },
        ]);

        test_prefix_column_handle_impl(&[
            VarcharColumn {
                is_primary: true,
                prefix_len: 1,
            },
            VarcharColumn {
                is_primary: true,
                prefix_len: 0,
            },
            VarcharColumn {
                is_primary: true,
                prefix_len: 1,
            },
        ]);
    }

    #[derive(Copy, Clone, Default, Debug)]
    struct Column {
        // Indicate if this column is a primary column.
        is_primary_column: bool,
        // Indicate if this column has column information.
        has_column_info: bool,
        // Indicate if this column need to fetch restore data.
        need_restore_data: bool,
        // Indicate if column ID should be used
        column_id: i64,
    }

    fn test_common_handle_impl(columns: &[Column]) {
        const TABLE_ID: i64 = 2333;

        // Prepare some table meta data
        let mut columns_info = vec![];
        let mut schema = vec![];
        let mut handle = vec![];
        let mut primary_column_ids = vec![];
        let mut missed_columns_info = vec![];
        let column_ids = (0..columns.len() as i64).collect::<Vec<_>>();
        let mut row = vec![];

        for (i, &column) in columns.iter().enumerate() {
            let Column {
                is_primary_column,
                has_column_info,
                need_restore_data,
                column_id,
            } = column;

            if has_column_info {
                let mut ci = ColumnInfo::default();

                if column_id != 0 {
                    ci.set_column_id(column_id);
                } else {
                    ci.set_column_id(i as i64);
                }
                if need_restore_data {
                    ci.as_mut_accessor()
                        .set_tp(FieldTypeTp::VarString)
                        .set_collation(Collation::Utf8Mb4GeneralCi);
                    schema.push(field_type_from_column_info(&ci))
                } else {
                    ci.as_mut_accessor().set_tp(FieldTypeTp::LongLong);
                    schema.push(FieldTypeTp::LongLong.into());
                }

                columns_info.push(ci);
            } else {
                missed_columns_info.push(i as i64);
            }

            if is_primary_column {
                handle.push(Datum::I64(i as i64));
                primary_column_ids.push(i as i64);
            }

            if need_restore_data {
                row.push(Datum::Bytes(format!("{}", i).into_bytes()));
            } else {
                row.push(Datum::I64(i as i64));
            }
        }

        let handle = datum::encode_key(&mut EvalContext::default(), &handle).unwrap();

        let key = table::encode_common_handle_row_key(TABLE_ID, &handle);
        let value = table::encode_row(&mut EvalContext::default(), row, &column_ids).unwrap();

        // Constructs a range that includes the constructed key.
        let mut key_range = KeyRange::default();
        let begin = table::encode_common_handle_row_key(TABLE_ID - 1, &handle);
        let end = table::encode_common_handle_row_key(TABLE_ID + 1, &handle);
        key_range.set_start(begin);
        key_range.set_end(end);

        let store = FixtureStorage::new(iter::once((key, (Ok(value)))).collect());
        let mut table_scan = new_table_scan(columns_info.clone());
        table_scan.set_primary_column_ids(primary_column_ids);
        let mut executor = BatchTableScanExecutor::<_, ApiV1>::new(
            store,
            Arc::new(EvalConfig::default()),
            table_scan,
            vec![key_range],
            None,
            true,
            ScanRescheduleOptions::default(),
        )
        .unwrap();

        let mut result = block_on(executor.next_batch(10));
        assert!(result.is_drained.unwrap().stop());
        if !columns_info.is_empty() {
            assert_eq!(result.logical_rows.len(), 1);
        }
        assert_eq!(
            result.physical_columns.columns_len(),
            columns.len() - missed_columns_info.len()
        );
        // We expect we fill the primary column with the value embedded in the common
        // handle.
        for i in 0..result.physical_columns.columns_len() {
            result.physical_columns[i]
                .ensure_all_decoded_for_test(&mut EvalContext::default(), &schema[i])
                .unwrap();

            if columns[i].need_restore_data {
                assert_eq!(
                    result.physical_columns[i].decoded().to_bytes_vec(),
                    &[Some(
                        format!("{}", columns_info[i].get_column_id()).into_bytes()
                    )]
                );
            } else if columns_info[i].get_column_id() == table::EXTRA_PHYSICAL_TABLE_ID_COL_ID {
                assert_eq!(
                    result.physical_columns[i].decoded().to_int_vec(),
                    &[Some(TABLE_ID)]
                );
            } else {
                assert_eq!(
                    result.physical_columns[i].decoded().to_int_vec(),
                    &[Some(columns_info[i].get_column_id())]
                );
            }
        }
    }

    #[test]
    fn test_common_handle() {
        test_common_handle_impl(&[Column {
            is_primary_column: true,
            has_column_info: true,
            ..Default::default()
        }]);

        test_common_handle_impl(&[
            Column {
                is_primary_column: true,
                has_column_info: false,
                ..Default::default()
            },
            Column {
                is_primary_column: true,
                has_column_info: true,
                ..Default::default()
            },
        ]);

        test_common_handle_impl(&[
            Column {
                is_primary_column: true,
                has_column_info: false,
                ..Default::default()
            },
            Column {
                is_primary_column: true,
                has_column_info: false,
                ..Default::default()
            },
            Column {
                is_primary_column: true,
                has_column_info: true,
                ..Default::default()
            },
        ]);

        test_common_handle_impl(&[
            Column {
                is_primary_column: false,
                has_column_info: false,
                ..Default::default()
            },
            Column {
                is_primary_column: true,
                has_column_info: true,
                ..Default::default()
            },
            Column {
                is_primary_column: true,
                has_column_info: false,
                ..Default::default()
            },
        ]);

        test_common_handle_impl(&[
            Column {
                is_primary_column: true,
                has_column_info: false,
                ..Default::default()
            },
            Column {
                is_primary_column: false,
                has_column_info: true,
                ..Default::default()
            },
            Column {
                is_primary_column: true,
                has_column_info: false,
                ..Default::default()
            },
        ]);

        test_common_handle_impl(&[
            Column {
                is_primary_column: true,
                has_column_info: false,
                ..Default::default()
            },
            Column {
                is_primary_column: true,
                has_column_info: true,
                ..Default::default()
            },
            Column {
                is_primary_column: false,
                has_column_info: true,
                ..Default::default()
            },
            Column {
                is_primary_column: true,
                has_column_info: false,
                ..Default::default()
            },
            Column {
                is_primary_column: true,
                has_column_info: true,
                ..Default::default()
            },
            Column {
                is_primary_column: true,
                has_column_info: false,
                ..Default::default()
            },
        ]);

        test_common_handle_impl(&[
            Column {
                is_primary_column: true,
                has_column_info: true,
                ..Default::default()
            },
            Column {
                is_primary_column: false,
                has_column_info: true,
                ..Default::default()
            },
            Column {
                is_primary_column: true,
                has_column_info: false,
                need_restore_data: true,
                ..Default::default()
            },
            Column {
                is_primary_column: true,
                has_column_info: false,
                ..Default::default()
            },
            Column {
                is_primary_column: true,
                has_column_info: true,
                need_restore_data: true,
                ..Default::default()
            },
        ]);

        test_common_handle_impl(&[
            Column {
                is_primary_column: true,
                has_column_info: true,
                ..Default::default()
            },
            Column {
                is_primary_column: false,
                has_column_info: true,
                ..Default::default()
            },
            Column {
                is_primary_column: true,
                has_column_info: false,
                need_restore_data: true,
                ..Default::default()
            },
            Column {
                is_primary_column: true,
                has_column_info: false,
                ..Default::default()
            },
            Column {
                is_primary_column: true,
                has_column_info: true,
                need_restore_data: true,
                ..Default::default()
            },
            Column {
                is_primary_column: false,
                has_column_info: true,
                need_restore_data: false,
                column_id: table::EXTRA_PHYSICAL_TABLE_ID_COL_ID,
            },
        ]);

        test_common_handle_impl(&[
            Column {
                is_primary_column: false,
                has_column_info: true,
                need_restore_data: false,
                column_id: table::EXTRA_PHYSICAL_TABLE_ID_COL_ID,
            },
            Column {
                is_primary_column: true,
                has_column_info: true,
                ..Default::default()
            },
            Column {
                is_primary_column: false,
                has_column_info: true,
                ..Default::default()
            },
            Column {
                is_primary_column: true,
                has_column_info: false,
                need_restore_data: true,
                ..Default::default()
            },
            Column {
                is_primary_column: true,
                has_column_info: false,
                ..Default::default()
            },
            Column {
                is_primary_column: true,
                has_column_info: true,
                need_restore_data: true,
                ..Default::default()
            },
        ]);

        test_common_handle_impl(&[
            Column {
                is_primary_column: true,
                has_column_info: true,
                ..Default::default()
            },
            Column {
                is_primary_column: false,
                has_column_info: true,
                ..Default::default()
            },
            Column {
                is_primary_column: false,
                has_column_info: true,
                need_restore_data: false,
                column_id: table::EXTRA_PHYSICAL_TABLE_ID_COL_ID,
            },
            Column {
                is_primary_column: true,
                has_column_info: false,
                need_restore_data: true,
                ..Default::default()
            },
            Column {
                is_primary_column: true,
                has_column_info: false,
                ..Default::default()
            },
            Column {
                is_primary_column: true,
                has_column_info: true,
                need_restore_data: true,
                ..Default::default()
            },
        ])
    }
}
