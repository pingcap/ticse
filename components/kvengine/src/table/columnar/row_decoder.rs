use bytes::Buf;
use codec::prelude::*;
use tidb_query_datatype::codec::row::v2::{decode_v2_u64, RowSlice};

use crate::table::columnar::{
    builder::TableDataBuilder,
    columnar::{RowBuf, Schema, COLUMN_TYPE_BYTES},
};

#[derive(Default)]
pub(crate) struct RowDecoder {}

impl RowDecoder {
    pub(crate) fn parse_row_key(&self, key: &[u8]) -> Option<(i64, i64)> {
        if key.len() != 19 {
            return None;
        }
        if key[0] != 't' as u8 || key[9] != '_' as u8 || key[10] != 'r' as u8 {
            return None;
        }
        let table_id = decode_comparable_u64_to_i64((&key[1..9]).get_u64());
        let handle = decode_comparable_u64_to_i64((&key[11..]).get_u64());
        Some((table_id, handle))
    }

    pub(crate) fn encode_row_key(&self, table_id: i64, handle: i64) -> Vec<u8> {
        let mut key_buf = vec![];
        key_buf.push('t' as u8);
        key_buf.extend_from_slice(&encode_i64_to_comparable_u64(table_id).to_be_bytes());
        key_buf.extend_from_slice("_r".as_bytes());
        key_buf.extend_from_slice(&encode_i64_to_comparable_u64(handle).to_be_bytes());
        key_buf
    }

    pub(crate) fn decode_row(
        &self,
        builder: &mut TableDataBuilder,
        handle: i64,
        version: u64,
        value: &[u8],
        first_try: bool,
    ) -> bool {
        builder.columns[0].append_int(handle);
        builder.columns[1].append_int(version as i64);
        // If the the row is not deleted, builder.column[2] is no need to append.
        let mut origin_value = value;
        let row_slice = RowSlice::from_bytes(value).unwrap();
        // Skip the first u16 values.
        codec::buffer::BufferReader::advance(&mut origin_value, 2);
        let non_null_cnt = origin_value.read_u16_le().unwrap() as usize;
        let null_cnt = origin_value.read_u16_le().unwrap() as usize;
        let values = row_slice.values();
        for (offset, (col_id, col_tp, default_value)) in
            builder.schema.columns.iter().cloned().enumerate()
        {
            if offset <= 2 {
                continue;
            }
            if row_slice.search_in_null_ids(col_id as i64) {
                builder.columns[offset].append_null();
                continue;
            }
            if let Some((start, end)) = row_slice.search_in_non_null_ids(col_id as i64).unwrap() {
                let col_val = &values[start..end];
                if col_tp == COLUMN_TYPE_BYTES {
                    builder.columns[offset].append_bytes(col_val);
                } else {
                    let col_val_u64 = decode_v2_u64(col_val).unwrap();
                    builder.columns[offset].append_int(col_val_u64 as i64);
                }
            } else {
                warn!("missing column {} in row", col_id);
                // Missing column. The column exists in schema but not in row value.
                // 1. The schema is stale and the column data is propagated with extra column
                // which should be dropped. -> Update schema and retry.
                // 2. The schema is updated but the row value is propagated by raft log before
                // adding the new column. -> Fill the column with default value and retry.
                // If this is the first try, we return false. Otherwise, we fill this column
                // with default value.
                if first_try {
                    return false;
                }
                //
                builder.columns[offset]
                    .append_default(default_value.as_ref().map(|v| v.as_slice()));
                return true;
            }
        }
        // Unknown column. The column exists in row value but not in schema.
        // 1. The schema is stale and the column data is propagated with new column. ->
        // Update schema and retry.
        // 2. The schema is updated but the row value is propagated with additional
        // column. -> Ignore the column.
        if non_null_cnt + null_cnt > builder.schema.columns.len() - 2 {
            warn!("unknown column in row");
            if first_try {
                return false;
            }
            return true;
        }

        true
    }

    pub(crate) fn decode_row_to_row_buf(
        &self,
        schema: &Schema,
        row_buf: &mut RowBuf,
        handle: i64,
        version: u64,
        value: &[u8],
    ) {
        row_buf.append_int(handle);
        row_buf.append_int(version as i64);
        let row_slice = RowSlice::from_bytes(value).unwrap();
        let values = row_slice.values();
        for (offset, &(col_id, col_tp, _)) in schema.columns.iter().enumerate() {
            if offset <= 1 {
                continue;
            }
            if row_slice.search_in_null_ids(col_id as i64) {
                row_buf.append_null();
                continue;
            }
            if let Some((start, end)) = row_slice.search_in_non_null_ids(col_id as i64).unwrap() {
                let col_val = &values[start..end];
                if col_tp == COLUMN_TYPE_BYTES {
                    row_buf.append_bytes(col_val);
                } else {
                    let col_val_u64 = decode_v2_u64(col_val).unwrap();
                    row_buf.append_int(col_val_u64 as i64);
                }
            } else {
                warn!("missing column {} in row", col_id);
                // TODO: handle missing column.
            }
        }
    }
}

#[inline]
fn decode_comparable_u64_to_i64(u: u64) -> i64 {
    (u ^ (1 << 63)) as i64
}

#[inline]
fn encode_i64_to_comparable_u64(v: i64) -> u64 {
    (v as u64) ^ (1 << 63)
}
