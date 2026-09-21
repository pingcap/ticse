// Copyright 2026 PingCAP, Inc.

use std::{borrow::Cow, collections::BTreeMap};

use schema::schema::{ColumnInfo, IndexInfo};
use tidb_query_datatype::{
    FieldTypeTp,
    codec::{
        collation::{Collator, collator::CollatorUtf8Mb4GeneralCi},
        datum,
        row::v2::decode_v2_u64,
        table,
    },
};
use tikv_util::codec::bytes::encode_bytes;

use crate::{
    Result, invalid,
    row::{Row, encode_cells},
    schema::Table,
    unsupported,
};

pub fn string_value<'a>(column: &ColumnInfo, bytes: &'a [u8]) -> Result<&'a str> {
    let value =
        std::str::from_utf8(bytes).map_err(|_| invalid(format!("column {} UTF-8", column.id)))?;
    if column.field_type.charset == "utf8" && value.chars().any(|ch| ch as u32 > 0xffff) {
        return Err(invalid(format!(
            "column {} utf8 character range",
            column.id
        )));
    }
    if value.chars().count() > column.field_type.flen as usize {
        return Err(invalid(format!(
            "column {} string exceeds declared length",
            column.id
        )));
    }
    Ok(if column.field_type.tp == FieldTypeTp::String as i32 {
        value.trim_end_matches(' ')
    } else {
        value
    })
}

pub fn entry(
    table: &Table,
    index: &IndexInfo,
    row: &Row<'_>,
    handle: i64,
) -> Result<(Vec<u8>, Vec<u8>)> {
    let mut encoded = Vec::new();
    let mut restored = BTreeMap::new();
    let mut needs_restored = false;
    for indexed in &index.idx_cols {
        let column = &table.columns()[indexed.offset as usize];
        let cell = row.get(column.id)?;
        if column.field_type.tp == FieldTypeTp::Timestamp as i32 {
            let packed = decode_v2_u64(cell).map_err(|_| invalid("timestamp cell"))?;
            encoded.push(datum::UINT_FLAG);
            encoded.extend_from_slice(&packed.to_be_bytes());
            restored.insert(column.id as u32, Some(Cow::Borrowed(cell)));
        } else {
            let value = string_value(column, cell)?;
            let sort_key = if column.field_type.collate == "utf8mb4_general_ci" {
                // TiDB's general-ci collator stops at U+FFFD, whereas the shared
                // Rust collator emits its weight and continues. Reject this
                // case rather than generate incompatible old/new index keys.
                if value.contains('\u{fffd}') {
                    return Err(unsupported("U+FFFD in a general-ci index column"));
                }
                needs_restored = true;
                let mut key = Vec::new();
                CollatorUtf8Mb4GeneralCi::write_sort_key(&mut key, value.as_bytes())
                    .map_err(|_| invalid("collation sort key"))?;
                Cow::Owned(key)
            } else {
                needs_restored |= column.field_type.tp != FieldTypeTp::String as i32;
                Cow::Borrowed(value.trim_end_matches(' ').as_bytes())
            };
            encoded.push(datum::BYTES_FLAG);
            encoded.extend_from_slice(&encode_bytes(&sort_key));
            restored.insert(column.id as u32, Some(Cow::Borrowed(value.as_bytes())));
        }
    }
    if !index.is_unique {
        encoded.push(datum::INT_FLAG);
        encoded.extend_from_slice(&((handle as u64) ^ (1 << 63)).to_be_bytes());
    }
    let key = table::encode_index_seek_key(table.info.id, index.id, &encoded);
    let mut value = Vec::new();
    if needs_restored {
        // Nonclustered index value version 0 stores ALL indexed columns in a
        // row-v2 segment, followed by the raw integer handle for unique keys.
        value.push(0);
        value.extend_from_slice(&encode_cells(&restored)?);
        if index.is_unique {
            value[0] = 8;
            value.extend_from_slice(&handle.to_be_bytes());
        } else if value.len() < 10 {
            value[0] = (10 - value.len()) as u8;
            value.resize(10, 0);
        }
    } else if index.is_unique {
        value.extend_from_slice(&handle.to_be_bytes());
    } else {
        value.push(b'0');
    }
    Ok((key, value))
}

pub fn unique_handle(value: &[u8]) -> Result<i64> {
    let handle = if value.len() == 8 {
        value
    } else if value.len() >= 10 && value[0] == 8 && value[1] == 128 {
        // Validate the restored row before accepting this owner.
        Row::decode(&value[1..value.len() - 8])?;
        &value[value.len() - 8..]
    } else {
        return Err(invalid("unique index value format"));
    };
    Ok(i64::from_be_bytes(handle.try_into().unwrap()))
}
