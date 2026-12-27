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
    convert::{TryFrom, TryInto},
    sync::Arc,
};

use anyhow::anyhow;
use api_version::{ApiV2, KeyMode, KvFormat, api_v2::KEYSPACE_PREFIX_LEN};
use bytes::{Bytes, buf::Buf};
use kvengine::{
    LOCK_CF, TableHandleRange,
    read::Iterator,
    shard_table_handle_range,
    table::columnar::{
        Block, ColumnarFilterReader, HANDLE_COL_ID, filter::TableScanCtx, is_version_column,
    },
};
use kvproto::{coprocessor::KeyRange, kvrpcpb::IsolationLevel};
use tidb_query_common::{
    Result,
    error::{ErrorInner, EvaluateError, StorageError},
    storage::IntervalRange,
    util::convert_to_prefix_next,
};
use tidb_query_datatype::{
    EvalType, FieldTypeTp,
    codec::{
        batch::{LazyBatchColumn, LazyBatchColumnVec},
        data_type::{ChunkedVec, Enum, Real, VectorValue},
        mysql::{DecimalDecoder, Duration, JsonDecoder, Set, Time, VectorFloat32Decoder},
        table::{PREFIX_LEN, encode_common_handle_row_key, encode_row_key},
    },
    expr::EvalContext,
};
use tikv_util::{buffer_vec::BufferVec, info};
use tipb::{AnnQueryInfo, FtsQueryInfo, TableScan};
use txn_types::{Key, TsSet};

// Dedicated buffers do not occupy offsets in Schema::columns.
const HANDLE_OUTPUT_OFFSET: i32 = -1;
const VERSION_OUTPUT_OFFSET: i32 = -2;

pub struct ColumnarScanner {
    // The current scan position.
    reader: Box<dyn ColumnarFilterReader>,
    keyspace_id: u32,
    output_offsets: Vec<i32>,
    eval_types: Vec<EvalType>,
    block: Block,
    start_range: Vec<u8>,
    working_end_handle: Option<Vec<u8>>,
    // TODO: support backward scan
    _scan_backward_in_range: bool,
    handle_range: Option<(Vec<u8>, Option<Vec<u8>>)>,
}

impl ColumnarScanner {
    pub fn new(
        reader: Box<dyn ColumnarFilterReader>,
        output_offsets: Vec<i32>,
        keyspace_id: u32,
        start_range: Vec<u8>,
        handle_range: (Vec<u8>, Option<Vec<u8>>),
    ) -> Self {
        let schema = reader.get_schema();
        let mut eval_types = vec![];
        for &offset in &output_offsets {
            let col_tp = match offset {
                HANDLE_OUTPUT_OFFSET => schema.handle_column.get_tp(),
                VERSION_OUTPUT_OFFSET => schema.version_column.get_tp(),
                _ => schema.columns[offset as usize].get_tp(),
            };
            let tp = FieldTypeTp::from_i32(col_tp).unwrap();
            let eval_type = EvalType::try_from(tp).unwrap();
            eval_types.push(eval_type);
        }
        let block = Block::new(schema);
        Self {
            reader,
            keyspace_id,
            output_offsets,
            eval_types,
            block,
            start_range,
            working_end_handle: None,
            _scan_backward_in_range: false,
            handle_range: Some(handle_range),
        }
    }
}

impl ColumnarScanner {
    pub fn take_scanned_range(&mut self) -> IntervalRange {
        let mut range = IntervalRange::default();
        range.lower_inclusive = self.start_range.clone();
        let schema = self.reader.get_schema();
        let keyspace_prefix = api_version::ApiV2::get_txn_keyspace_prefix(self.keyspace_id);
        let table_id = schema.table_id;
        let mut upper = if schema.is_common_handle() {
            let end = encode_common_handle_row_key(
                table_id,
                self.working_end_handle.as_ref().unwrap_or(&vec![]),
            );
            [keyspace_prefix.as_slice(), end.as_slice()].concat()
        } else {
            let end_handle = if let Some(working_end_handle) = self.working_end_handle.as_ref() {
                i64::from_le_bytes(working_end_handle[..8].try_into().unwrap())
            } else {
                i64::MIN
            };
            let end = encode_row_key(table_id, end_handle);
            [keyspace_prefix.as_slice(), end.as_slice()].concat()
        };
        convert_to_prefix_next(&mut upper);
        range.upper_exclusive = upper;
        range
    }

    async fn read_block(&mut self, scan_rows: usize) -> kvengine::table::Result<usize> {
        if let Some((start_handle, end_handle)) = self.handle_range.take() {
            if self.reader.get_schema().is_common_handle() {
                let end_handle = end_handle.ok_or_else(|| {
                    kvengine::table::Error::Other("missing common handle end".to_owned())
                })?;
                self.reader
                    .set_handle_range(&start_handle, &end_handle)
                    .await?;
            } else {
                let end_handle = end_handle.as_ref().map(|h| h.as_slice().get_i64_le());
                self.reader
                    .set_int_handle_range(start_handle.as_slice().get_i64_le(), end_handle)
                    .await?;
            }
        }
        self.reader.read_block(&mut self.block, scan_rows).await
    }

    pub async fn scan(&mut self, scan_rows: usize) -> (LazyBatchColumnVec, Result<bool>) {
        let mut column_vec =
            new_lazy_batch_columns(&self.output_offsets, &self.eval_types, scan_rows);
        // A failed read may have filled part of the block. Only project a
        // successfully completed block into the executor's output columns.
        let read_size = match self.read_block(scan_rows).await {
            Ok(size) => size,
            Err(err) => return (column_vec.into(), Err(StorageError(err.into()).into())),
        };
        if read_size > 0 {
            let schema = self.reader.get_schema();
            let mut eval_ctx = EvalContext::default();
            let col_buf = self.block.get_handle_buf();
            let end = col_buf.get_value(read_size - 1);
            self.working_end_handle = end.map(|v| v.to_vec());
            for (i, &output_off) in self.output_offsets.iter().enumerate() {
                let (column_buf, column_info) = match output_off {
                    HANDLE_OUTPUT_OFFSET => (self.block.get_handle_buf(), &schema.handle_column),
                    VERSION_OUTPUT_OFFSET => (self.block.get_version_buf(), &schema.version_column),
                    _ => (
                        &self.block.get_columns()[output_off as usize],
                        &schema.columns[output_off as usize],
                    ),
                };
                match column_vec[i].mut_decoded() {
                    VectorValue::Int(cv) => {
                        for row_idx in 0..read_size {
                            cv.push(
                                column_buf
                                    .get_value(row_idx)
                                    .map(|mut v| v.get_u64_le() as i64),
                            );
                        }
                    }
                    VectorValue::Real(cv) => {
                        for row_idx in 0..read_size {
                            let real_val = column_buf
                                .get_value(row_idx)
                                .map(|mut v| Real::new(v.get_f64_le()));
                            if let Some(Ok(real)) = real_val {
                                cv.push_data(real);
                            } else {
                                cv.push_null();
                            }
                        }
                    }
                    VectorValue::Decimal(cv) => {
                        for row_idx in 0..read_size {
                            cv.push(
                                column_buf
                                    .get_value(row_idx)
                                    .map(|mut v| v.read_decimal().unwrap()),
                            );
                        }
                    }
                    VectorValue::Bytes(cv) => {
                        for row_idx in 0..read_size {
                            cv.push_ref(column_buf.get_value(row_idx));
                        }
                    }
                    VectorValue::DateTime(cv) => {
                        let fsp = column_info.get_decimal() as i8;
                        let time_type = FieldTypeTp::from_i32(column_info.get_tp())
                            .unwrap()
                            .try_into()
                            .unwrap();
                        for row_idx in 0..read_size {
                            cv.push(column_buf.get_value(row_idx).map(|mut v| {
                                let u64_val = v.get_u64_le();
                                Time::from_packed_u64(&mut eval_ctx, u64_val, time_type, fsp)
                                    .unwrap()
                            }));
                        }
                    }
                    VectorValue::Duration(cv) => {
                        let fsp = column_info.get_decimal() as i8;
                        for row_idx in 0..read_size {
                            cv.push(column_buf.get_value(row_idx).map(|mut v| {
                                let i64_val = v.get_i64_le();
                                Duration::from_nanos(i64_val, fsp).unwrap()
                            }));
                        }
                    }
                    VectorValue::Json(cv) => {
                        for row_idx in 0..read_size {
                            cv.push(
                                column_buf
                                    .get_value(row_idx)
                                    .map(|mut v| v.read_json().unwrap()),
                            );
                        }
                    }
                    VectorValue::Enum(cv) => {
                        let elems = column_info.get_elems();
                        for row_idx in 0..read_size {
                            cv.push(column_buf.get_value(row_idx).map(|mut v| {
                                let value = v.get_u64_le();
                                let name = Enum::get_value_name(value, elems);
                                Enum::new(name.to_vec(), value)
                            }));
                        }
                    }
                    VectorValue::Set(cv) => {
                        let data_buf = Arc::new(BufferVec::new());
                        for row_idx in 0..read_size {
                            cv.push(column_buf.get_value(row_idx).map(|mut v| {
                                let value = v.get_u64_le();
                                Set::new(data_buf.clone(), value)
                            }));
                        }
                    }
                    VectorValue::VectorFloat32(v) => {
                        for row_idx in 0..read_size {
                            v.push(
                                column_buf
                                    .get_value(row_idx)
                                    .map(|mut v| v.read_vector_float32().unwrap()),
                            );
                        }
                    }
                }
            }
        }
        // Update scanned keys end.
        (LazyBatchColumnVec::from(column_vec), Ok(read_size == 0))
    }
}

fn new_lazy_batch_columns(
    output_offsets: &[i32],
    eval_types: &[EvalType],
    scan_rows: usize,
) -> Vec<LazyBatchColumn> {
    let mut columns: Vec<LazyBatchColumn> = Vec::with_capacity(output_offsets.len());
    for &eval_type in eval_types {
        let vec_val = LazyBatchColumn::decoded_with_capacity_and_tp(scan_rows, eval_type);
        columns.push(vec_val);
    }
    columns
}

fn get_output_offsets(table_scan: &TableScan) -> Vec<i32> {
    let mut output_offsets = vec![];
    let mut col_offset = 0;
    for col in table_scan.get_columns() {
        if is_version_column(col.get_column_id()) {
            output_offsets.push(VERSION_OUTPUT_OFFSET);
        } else if col.get_column_id() == HANDLE_COL_ID as i64 || col.get_pk_handle() {
            output_offsets.push(HANDLE_OUTPUT_OFFSET);
        } else {
            output_offsets.push(col_offset);
            col_offset += 1;
        }
    }
    output_offsets
}

// Due to the discarding of column_id in the vector index, the value assigned to
// ann_query_info may be different in different versions of tidb. For
// compatibility, use this function to get column_id.
// For field changes, see: https://github.com/pingcap/tipb/pull/358
fn get_ann_vec_col_id(ann_query: &AnnQueryInfo) -> Result<i64> {
    // Check `has_deprecated_column_id` first, because `column` is marked as
    // not null in TiDB side so that it will be always populated with some value.
    if ann_query.has_deprecated_column_id() {
        Ok(ann_query.get_deprecated_column_id())
    } else if ann_query.has_column() {
        Ok(ann_query.get_column().get_column_id())
    } else {
        Err(StorageError(anyhow!("unexpected empty vector column id in ANNQueryInfo")).into())
    }
}

fn build_columnar_scanner_internal(
    snap: Option<&kvengine::SnapAccess>,
    key_ranges: &[KeyRange],
    table_scan: &TableScan,
    start_ts: u64,
    ann_query: Option<&AnnQueryInfo>,
    fts_query: Option<&FtsQueryInfo>,
) -> Result<Option<ColumnarScanner>> {
    let snap = match snap {
        Some(s) => s,
        None => return Ok(None),
    };
    if key_ranges.len() != 1 {
        return Ok(None);
    }
    let key_range = &key_ranges[0];
    if ApiV2::parse_key_mode(&key_range.start) != KeyMode::Txn {
        return Ok(None);
    }
    let table_id = table_scan.get_table_id();
    let schema = match snap.new_schema_from_columns(table_id, table_scan.get_columns()) {
        Some(s) => s,
        None => return Ok(None),
    };

    // Decimal encoding in columnar is for TiFlash only. It is not supported TiKV
    // yet.
    if table_scan
        .get_columns()
        .iter()
        .any(|col_info| col_info.get_tp() == FieldTypeTp::NewDecimal.to_u8().unwrap() as i32)
    {
        info!("build_columnar_scanner, decimal is not supported yet");
        return Ok(None);
    }

    let keyspace_id = ApiV2::get_u32_keyspace_id_by_key(&key_range.start).unwrap();
    let start_table_key = &key_range.start[KEYSPACE_PREFIX_LEN..];
    // Only the start key's API V2 prefix was validated above. Reject a short
    // end key instead of panicking or treating it as an unbounded handle range.
    let end_table_key = key_range.end.get(KEYSPACE_PREFIX_LEN..).ok_or_else(|| {
        StorageError(anyhow!(
            "columnar scan range end is shorter than the keyspace prefix"
        ))
    })?;
    let (start_handle, end_handle) = match shard_table_handle_range(
        table_id,
        key_range.get_start().max(snap.get_start_key()),
        key_range.get_end().min(snap.get_end_key()),
        schema.is_common_handle(),
    ) {
        Some(TableHandleRange::Common { start, end }) => (start, Some(end)),
        Some(TableHandleRange::Int { start, end }) => (
            start.to_le_bytes().to_vec(),
            end.map(|handle| handle.to_le_bytes().to_vec()),
        ),
        None => return Ok(None),
    };
    // Check locks before create columnar reader. Or the locks may be committed
    // after the reader created. It will result to data loss.
    let mut lock_iter = snap.new_iterator(LOCK_CF, false, false, None, true);
    lock_iter
        .set_range(
            Bytes::copy_from_slice(key_range.get_start()),
            Bytes::copy_from_slice(key_range.get_end()),
        )
        .map_err(kvengine::Error::from)?;
    check_locks(&mut lock_iter, start_ts)?;

    if let Some(fts_query) = fts_query {
        // `SnapAccessCore::new_fts_reader` blocks on a small async stub (to cooperate
        // with `maybe_async`), so we must have a Tokio runtime handle here. If
        // there is no runtime in the current context, fall back to row-based
        // scan by returning `None`.
        let runtime = match tokio::runtime::Handle::try_current() {
            Ok(rt) => rt,
            Err(_) => return Ok(None),
        };
        // For `SnapAccessCore::new_fts_reader` bounds:
        // - int handles are taken from the *row key* bytes (memcomparable i64)
        // - common handles are taken from the *row key* bytes (raw handle)
        let fts_start_handle = start_table_key
            .get(PREFIX_LEN..)
            .filter(|pk| !pk.is_empty())
            .map(Bytes::copy_from_slice);
        let fts_end_handle = end_table_key
            .get(PREFIX_LEN..)
            .filter(|pk| !pk.is_empty())
            .map(Bytes::copy_from_slice);
        let reader = snap.new_fts_reader(
            &runtime,
            table_id,
            fts_query,
            schema.clone(),
            start_ts,
            fts_start_handle,
            fts_end_handle,
        )?;
        return Ok(Some(ColumnarScanner::new(
            reader,
            get_output_offsets(table_scan),
            keyspace_id,
            key_range.start.clone(),
            (start_handle, end_handle),
        )));
    }

    if ann_query.is_none() {
        // Not a vector search at all
        let mut executor = tipb::Executor::default();
        executor.set_tbl_scan(table_scan.clone());
        let scan_ctx = TableScanCtx::new(executor, vec![]);

        return Ok(snap
            .new_columnar_mvcc_reader_without_pack_clean_read(
                table_id,
                table_scan.get_columns(),
                Some(&scan_ctx),
                start_ts,
                None,
            )?
            .map(|r| {
                ColumnarScanner::new(
                    r,
                    get_output_offsets(table_scan),
                    keyspace_id,
                    key_range.start.clone(),
                    (start_handle, end_handle),
                )
            }));
    }

    // Below is for vector search.
    let ann_query = Arc::new(ann_query.unwrap().clone());
    let index_id = ann_query.get_index_id();
    let col_id = get_ann_vec_col_id(&ann_query)?;
    let target = ann_query.get_ref_vec_f32().read_vector_float32()?;

    // First try to use vector index reader.
    if let Some(r) = snap.new_vector_index_reader(
        table_id,
        index_id,
        col_id,
        target.as_ref().data(),
        ann_query.get_top_k() as usize,
        schema.clone(),
        start_ts,
        Some(&start_handle),
        end_handle.as_deref(),
        Arc::clone(&ann_query),
    )? {
        return Ok(Some(ColumnarScanner::new(
            Box::new(r),
            get_output_offsets(table_scan),
            keyspace_id,
            key_range.start.clone(),
            (start_handle, end_handle),
        )));
    }

    // If vector index reader is not available, use columnar MVCC reader.
    match snap.new_columnar_mvcc_reader_without_pack_clean_read(
        table_id,
        table_scan.get_columns(),
        None,
        start_ts,
        Some(Arc::clone(&ann_query)),
    )? {
        Some(r) => Ok(Some(ColumnarScanner::new(
            r,
            get_output_offsets(table_scan),
            keyspace_id,
            key_range.start.clone(),
            (start_handle, end_handle),
        ))),
        None => Ok(None),
    }
}

pub fn build_columnar_scanner(
    snap: Option<&kvengine::SnapAccess>,
    key_ranges: &[KeyRange],
    table_scan: &TableScan,
    start_ts: u64,
) -> Result<Option<ColumnarScanner>> {
    // For compatibility: deprecated_ann_query may be assigned from old TiDB
    // version.
    let ann_query = if table_scan.has_deprecated_ann_query() {
        Some(table_scan.get_deprecated_ann_query())
    } else {
        table_scan
            .get_used_columnar_indexes()
            .iter()
            .find(|idx| idx.has_ann_query_info())
            .map(|idx| idx.get_ann_query_info())
    };

    let is_distance_proj = ann_query
        .map(|q| q.get_enable_distance_proj())
        .unwrap_or(false);

    let fts_query = table_scan
        .get_used_columnar_indexes()
        .iter()
        .find(|idx| idx.has_fts_query_info())
        .map(|idx| idx.get_fts_query_info());

    let scanner = build_columnar_scanner_internal(
        snap, key_ranges, table_scan, start_ts, ann_query, fts_query,
    )?;

    // under `distance proj`, an error will be returned if build columnar reader
    // fails, since reading distance does not yet support normal read by rows.
    if scanner.is_none() && is_distance_proj {
        return Err(StorageError(anyhow!(
            "failed to build columnar scanner with distance projection"
        ))
        .into());
    }

    Ok(scanner)
}

/// Returns whether a table scan contains query semantics that are only
/// interpreted by the CSE columnar execution path.
pub(crate) fn table_scan_uses_cse_columnar_features(table_scan: &TableScan) -> bool {
    table_scan.has_deprecated_ann_query()
        || !table_scan.get_used_columnar_indexes().is_empty()
        || !table_scan.get_pushed_down_filter_conditions().is_empty()
}

fn check_locks(lock_iter: &mut Iterator, read_ts: u64) -> Result<()> {
    while lock_iter.valid() {
        let raw_key = lock_iter.key();
        let key = Key::from_raw(raw_key);
        let val = lock_iter.val().map_err(kvengine::Error::from)?;
        let lock = txn_types::LockWithValueRef::parse(val)
            .map_err(|e| ErrorInner::Evaluate(EvaluateError::Other(e.to_string())))?;
        txn_types::check_lock_for_read(
            lock,
            &key,
            read_ts.into(),
            &TsSet::default(),
            &TsSet::default(),
            false,
            IsolationLevel::Si,
        )
        .map_err(|e| match *e.0 {
            txn_types::ErrorInner::KeyIsLocked(info) => {
                ErrorInner::Evaluate(EvaluateError::KeyIsLocked(info))
            }
            _ => ErrorInner::Evaluate(EvaluateError::Other(e.to_string())),
        })?;
        lock_iter.next().map_err(kvengine::Error::from)?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use futures::executor::block_on;
    use kvengine::{
        WRITE_CF,
        table::{
            InnerKey,
            columnar::{
                ColumnarMvccReader, ColumnarRowTableReader, is_version_column,
                new_int_handle_column_info, new_version_column_info,
            },
            memtable::{CfTable, WriteBatch},
            schema_file::{Schema, SchemaBufBuilder},
        },
    };
    use tidb_query_datatype::{
        FieldTypeAccessor,
        codec::{Datum, data_type::ScalarValue, datum},
    };
    use tipb::ColumnInfo;

    use super::*;

    #[test]
    fn test_missing_blob_discards_partial_columnar_batch() {
        let mut column = ColumnInfo::default();
        column.set_column_id(1);
        column.as_mut_accessor().set_tp(FieldTypeTp::LongLong);
        let mut builder = SchemaBufBuilder::new(30);
        builder.columns(
            new_int_handle_column_info(),
            new_version_column_info(),
            vec![column],
            vec![],
            1,
            vec![],
            vec![],
        );
        let schema = Schema::new(builder.build());
        // Put a valid row before a missing BlobRef in the same block.
        let table = CfTable::new();
        let mut writes = WriteBatch::new();
        let first = encode_row_key(30, 0);
        let row = datum::encode_value(
            &mut EvalContext::default(),
            &[Datum::I64(1), Datum::I64(10)],
        )
        .unwrap();
        writes.put(InnerKey::from_inner_buf(&first), 0, &[], 100, &row);
        let key = encode_row_key(30, 1);
        let blob = [0; std::mem::size_of::<kvengine::table::blobtable::BlobRef>()];
        writes.put(
            InnerKey::from_inner_buf(&key),
            kvengine::table::BIT_BLOB_REF,
            &[],
            100,
            &blob,
        );
        table
            .get_cf(WRITE_CF)
            .put_batch(&mut writes, None, WRITE_CF);
        let row_reader = ColumnarRowTableReader::new(
            schema.clone(),
            table.get_cf(WRITE_CF).new_iterator(false),
            None,
            false,
            None,
        )
        .unwrap();
        let reader = ColumnarMvccReader::new(Box::new(row_reader), &schema, 150);
        let mut scanner = ColumnarScanner::new(
            Box::new(reader),
            vec![0],
            0,
            vec![],
            (0i64.to_le_bytes().to_vec(), None),
        );
        let (batch, result) = block_on(scanner.scan(10));
        assert_eq!(batch.rows_len(), 0);
        assert!(
            matches!(*result.unwrap_err().0, ErrorInner::Storage(err) if err.to_string().contains("blob table not found"))
        );
    }

    #[test]
    fn test_version_projection_uses_dedicated_buffer_and_preserves_column_offsets() {
        let versions = [100, i64::MAX as u64 + 1, u64::MAX];
        for ids in [
            vec![-1024],
            vec![-5],
            vec![-1024, 1],
            vec![2, -1024, 1],
            vec![-1024, 2, -5, 1],
            vec![-5, -1024],
            vec![HANDLE_COL_ID as i64, -5, 1],
            vec![-1024, 3, 1, -5],
        ] {
            let mut scan = TableScan::default();
            let columns = ids
                .iter()
                .map(|&id| {
                    let mut column = if is_version_column(id) {
                        new_version_column_info()
                    } else if id == HANDLE_COL_ID as i64 {
                        new_int_handle_column_info()
                    } else {
                        let mut column = ColumnInfo::default();
                        column.as_mut_accessor().set_tp(match id {
                            1 => FieldTypeTp::LongLong,
                            2 => FieldTypeTp::VarChar,
                            _ => FieldTypeTp::Enum,
                        });
                        if id == 3 {
                            column.set_elems(vec!["first".to_string()].into());
                        }
                        column
                    };
                    column.set_column_id(id);
                    column
                })
                .collect::<Vec<_>>();
            scan.set_columns(columns.clone().into());
            let ordinary_columns = columns
                .into_iter()
                .filter(|column| {
                    !is_version_column(column.get_column_id())
                        && column.get_column_id() != HANDLE_COL_ID as i64
                })
                .collect();
            let mut builder = SchemaBufBuilder::new(42);
            builder.columns(
                new_int_handle_column_info(),
                new_version_column_info(),
                ordinary_columns,
                vec![],
                3,
                vec![],
                vec![],
            );
            let schema = Schema::new(builder.build());
            // Read actual row data through MVCC so no test-only buffer API can
            // disguise a mismatch between schema columns and dedicated slots.
            let table = CfTable::new();
            let mut writes = WriteBatch::new();
            for (row, &version) in versions.iter().enumerate() {
                let key = encode_row_key(schema.table_id, row as i64);
                let value = datum::encode_value(
                    &mut EvalContext::default(),
                    &[
                        Datum::I64(1),
                        Datum::I64(row as i64 + 10),
                        Datum::I64(2),
                        Datum::Bytes(b"value".to_vec()),
                        Datum::I64(3),
                        Datum::U64(1),
                    ],
                )
                .unwrap();
                writes.put(InnerKey::from_inner_buf(&key), 0, &[], version, &value);
            }
            table
                .get_cf(WRITE_CF)
                .put_batch(&mut writes, None, WRITE_CF);
            let row_reader = ColumnarRowTableReader::new(
                schema.clone(),
                table.get_cf(WRITE_CF).new_iterator(false),
                None,
                false,
                None,
            )
            .unwrap();
            let reader = ColumnarMvccReader::new(Box::new(row_reader), &schema, u64::MAX);
            let mut scanner = ColumnarScanner::new(
                Box::new(reader),
                get_output_offsets(&scan),
                0,
                vec![],
                (i64::MIN.to_le_bytes().to_vec(), None),
            );
            let (batch, drained) = block_on(scanner.scan(8));
            assert!(!drained.unwrap());
            assert_eq!(batch.rows_len(), versions.len());
            assert_eq!(batch.columns_len(), ids.len());
            for (index, &id) in ids.iter().enumerate() {
                for (row, &version) in versions.iter().enumerate() {
                    let expected = if is_version_column(id) {
                        ScalarValue::Int(Some(version as i64))
                    } else if id == HANDLE_COL_ID as i64 {
                        ScalarValue::Int(Some(row as i64))
                    } else if id == 1 {
                        ScalarValue::Int(Some(row as i64 + 10))
                    } else if id == 3 {
                        ScalarValue::Enum(Some(Enum::new(b"first".to_vec(), 1)))
                    } else {
                        ScalarValue::Bytes(Some(b"value".to_vec()))
                    };
                    assert_eq!(
                        batch[index].decoded().get_scalar_ref(row).to_owned(),
                        expected
                    );
                }
            }
            let (batch, drained) = block_on(scanner.scan(8));
            assert!(drained.unwrap());
            assert_eq!(batch.rows_len(), 0);
        }
    }
}
