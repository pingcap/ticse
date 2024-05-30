use api_version::{api_v2::KEYSPACE_PREFIX_LEN, KeyMode, KvFormat};
use kvengine::table::columnar::{
    columnar::{
        Schema, UnionIterator, COLUMN_TYPE_BYTE, COLUMN_TYPE_BYTES, COLUMN_TYPE_I64,
        EXTRA_HANDLE_COL_ID, TAG_COL_ID, VERSION_COL_ID,
    },
    row_decoder::RowDecoder,
};
use kvproto::coprocessor::KeyRange;
use schema::schema::{ColumnInfo, FieldType};
use tidb_query_common::{storage::IntervalRange, Result};
use tidb_query_datatype::{
    codec::{
        batch::{LazyBatchColumn, LazyBatchColumnVec},
        data_type::VectorValue,
        mysql::{Duration, Time, TimeType},
        table,
    },
    expr::EvalContext,
    EvalType, FieldTypeAccessor, FieldTypeTp,
};
use tikv_util::info;
use tipb::ColumnInfo as ColumnInfoPB;

pub struct ColumnarScanner {
    // The current scan position.
    schema: Schema,
    iter: UnionIterator,
    output_offsets: Vec<usize>,
    start_ts: u64,
    working_range_begin_handle: i64,
    working_range_end_handle: i64,
    pub is_scanned_range_aware: bool,
    // TODO: support backward scan
    _scan_backward_in_range: bool,
}

impl ColumnarScanner {
    pub fn new(
        schema: Schema,
        mut iter: UnionIterator,
        output_offsets: Vec<usize>,
        start_ts: u64,
        is_scanned_range_aware: bool,
    ) -> Self {
        if let Some(lower_handle) = iter.lower_handle {
            iter.seek(lower_handle);
        } else {
            iter.rewind();
        }
        Self {
            schema,
            iter,
            output_offsets,
            start_ts,
            working_range_begin_handle: i64::MIN,
            working_range_end_handle: i64::MIN,
            is_scanned_range_aware,
            _scan_backward_in_range: false,
        }
    }

    pub async fn scan(&mut self, scan_rows: usize) -> (LazyBatchColumnVec, Result<bool>) {
        let mut column_vec: Vec<LazyBatchColumn> = Vec::with_capacity(self.output_offsets.len());
        for &offset in &self.output_offsets {
            let vec_val = if self.schema.columns[offset].1 == COLUMN_TYPE_I64 {
                LazyBatchColumn::decoded_with_capacity_and_tp(scan_rows, EvalType::Int)
            } else {
                LazyBatchColumn::decoded_with_capacity_and_tp(scan_rows, EvalType::Bytes)
            };
            column_vec.push(vec_val);
        }

        let mut row_count = 0;
        let mut last_handle = i64::MIN;
        while self.iter.valid() && row_count < scan_rows {
            let handle = self.iter.get_int(0);
            let version = self.iter.get_int(1) as u64;
            let deleted = self.iter.is_deleted();
            let user_deleted = self.iter.is_user_deleted();
            if handle == last_handle || version > self.start_ts || deleted || user_deleted {
                self.iter.next();
                continue;
            }
            if self.working_range_begin_handle == i64::MIN {
                self.working_range_begin_handle = handle;
            }
            for (i, &offset) in self.output_offsets.iter().enumerate() {
                let (_, col_tp, ci) = &self.schema.columns[offset];
                if self.iter.is_null(offset) {
                    if *col_tp == COLUMN_TYPE_I64 {
                        column_vec[i].mut_decoded().push_int(None);
                    } else {
                        column_vec[i].mut_decoded().push_bytes(None);
                    }
                    continue;
                }
                if *col_tp == COLUMN_TYPE_I64 {
                    if ci.is_some() {
                        let val =
                            unflatten(self.iter.get_int(offset), &ci.as_ref().unwrap().field_type);
                        column_vec[i].mut_decoded().push_int(Some(val));
                    } else {
                        column_vec[i]
                            .mut_decoded()
                            .push_int(Some(self.iter.get_int(offset)));
                    }
                } else {
                    match column_vec[i].mut_decoded() {
                        VectorValue::Bytes(ref mut vec) => {
                            vec.push_data_ref(self.iter.get_bytes(offset))
                        }
                        _ => unreachable!(),
                    }
                }
            }
            row_count += 1;
            last_handle = handle;
            self.iter.next();
        }
        // Update scanned keys end.
        self.working_range_end_handle = last_handle + 1;
        (LazyBatchColumnVec::from(column_vec), Ok(!self.iter.valid()))
    }

    pub fn take_scanned_range(&mut self) -> IntervalRange {
        let mut range = IntervalRange::default();
        let row_decoder = RowDecoder {};
        let keyspace_prefix = api_version::ApiV2::get_txn_keyspace_prefix(self.schema.keyspace_id);
        let start =
            row_decoder.encode_row_key(self.schema.table_id, self.working_range_begin_handle);
        let end = row_decoder.encode_row_key(self.schema.table_id, self.working_range_end_handle);
        range.lower_inclusive = [keyspace_prefix.as_slice(), start.as_slice()].concat();
        range.upper_exclusive = [keyspace_prefix.as_slice(), end.as_slice()].concat();
        info!("take_scanned_range {:?}", range);
        range
    }
}

fn unflatten(val: i64, field_tp: &FieldType) -> i64 {
    let fsp = field_tp.decimal as i8;

    match FieldTypeTp::from_u8(field_tp.tp as u8).unwrap() {
        FieldTypeTp::Date => {
            let t =
                Time::from_packed_u64(&mut EvalContext::default(), val as u64, TimeType::Date, fsp)
                    .unwrap();
            t.0 as i64
        }
        FieldTypeTp::DateTime => {
            let t = Time::from_packed_u64(
                &mut EvalContext::default(),
                val as u64,
                TimeType::DateTime,
                fsp,
            )
            .unwrap();
            t.0 as i64
        }
        FieldTypeTp::Timestamp => {
            let t = Time::from_packed_u64(
                &mut EvalContext::default(),
                val as u64,
                TimeType::Timestamp,
                fsp,
            )
            .unwrap();
            t.0 as i64
        }
        FieldTypeTp::Duration => Duration::from_nanos(val, fsp).unwrap().to_nanos(),
        _ => val,
    }
}

pub fn build_columnar_scanner(
    snap: Option<&kvengine::SnapAccess>,
    key_ranges: &[KeyRange],
    column_info: &[ColumnInfoPB],
    start_ts: u64,
) -> Option<ColumnarScanner> {
    let snap = snap?;
    if key_ranges.len() != 1 {
        warn!(
            "build_columnar_scanner, key_ranges len is {}, key_ranges: {:?}",
            key_ranges.len(),
            key_ranges
        );
        return None;
    }
    let key_range = &key_ranges[0];
    if api_version::ApiV2::parse_key_mode(&key_range.start) != KeyMode::Txn {
        return None;
    }
    let keyspace_id = match api_version::ApiV2::get_u32_keyspace_id_by_key(&key_range.start) {
        Some(id) => id,
        None => {
            warn!(
                "build_columnar_scanner, get keyspace id from key range {:?} failed",
                key_range
            );
            return None;
        }
    };

    let table_id = match table::decode_table_id(&key_range.start[KEYSPACE_PREFIX_LEN..]) {
        Ok(id) => id,
        Err(e) => {
            warn!(
                "build_columnar_scanner, get table id from key range {:?} failed, err: {:?}",
                key_range, e
            );
            return None;
        }
    };
    let mut schema = Schema::default();
    schema.keyspace_id = keyspace_id;
    schema.table_id = table_id;
    schema
        .columns
        .push((EXTRA_HANDLE_COL_ID, COLUMN_TYPE_I64, None));
    schema.columns.push((VERSION_COL_ID, COLUMN_TYPE_I64, None));
    schema.columns.push((TAG_COL_ID, COLUMN_TYPE_BYTE, None));
    let mut output_offsets = vec![];
    for col in column_info {
        if col.get_column_id() == EXTRA_HANDLE_COL_ID as i64 || col.get_pk_handle() {
            output_offsets.push(0);
        } else {
            let col_type = if col.is_string_like() || col.is_new_decimal() || col.is_json() {
                COLUMN_TYPE_BYTES
            } else {
                COLUMN_TYPE_I64
            };
            output_offsets.push(schema.columns.len());
            // Convert ColumnarInfo to TiDB ColumnarInfo
            let tidb_column_info = ColumnInfo::from(col);
            schema
                .columns
                .push((col.get_column_id() as i32, col_type, Some(tidb_column_info)));
        }
    }
    let union_iter =
        snap.new_columnar_iterator(key_range.get_start(), key_range.get_end(), &schema)?;
    info!(
        "build_columnar_scanner, key_ranges: {:?}, column_info: {:?}, start_ts: {}",
        key_ranges, column_info, start_ts
    );
    Some(ColumnarScanner::new(
        schema,
        union_iter,
        output_offsets,
        start_ts,
        true,
    ))
}
