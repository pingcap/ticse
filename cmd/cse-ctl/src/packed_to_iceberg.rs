// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

#![cfg_attr(not(test), allow(dead_code))]

use collections::HashSet;
use schema::schema::{ColumnInfo, TableInfo, convert_column_infos_to_tipb};
use tidb_query_datatype::{
    FieldTypeFlag, FieldTypeTp,
    codec::{
        Datum, datum,
        table::{
            check_record_key, cut_row, decode_col_value, decode_common_handle, decode_int_handle,
        },
    },
    expr::EvalContext,
};
use tikv_util::codec::BytesSlice;

#[derive(Clone)]
pub(crate) struct ExportRowSchema {
    columns: Vec<ColumnInfo>,
    tipb_columns: Vec<tipb::ColumnInfo>,
    column_id_set: HashSet<i64>,
    pk_handle_column_id: Option<i64>,
    common_handle_column_ids: Vec<i64>,
}

impl ExportRowSchema {
    pub(crate) fn new(table_info: &TableInfo) -> Result<Self, String> {
        let all_columns = table_info
            .cols
            .clone()
            .ok_or_else(|| format!("table {} has no column metadata", table_info.name.o))?;
        let mut columns = all_columns.clone();
        columns.retain(|col| !col.hidden);
        columns.sort_by_key(|col| col.offset);

        let tipb_columns = convert_column_infos_to_tipb(&columns, table_info.pk_is_handle)
            .map_err(|e| {
                format!(
                    "failed to convert table {} columns to tipb: {e}",
                    table_info.name.o
                )
            })?;
        let pk_handle_column_id = if table_info.pk_is_handle {
            columns
                .iter()
                .find(|col| {
                    (col.field_type.flag as u32 & FieldTypeFlag::PRIMARY_KEY.bits())
                        == FieldTypeFlag::PRIMARY_KEY.bits()
                })
                .map(|col| col.id)
        } else {
            None
        };
        let common_handle_column_ids = if table_info.is_common_handle {
            primary_index_column_ids(table_info, &all_columns)?
        } else {
            Vec::new()
        };

        Ok(Self {
            column_id_set: columns.iter().map(|col| col.id).collect(),
            columns,
            tipb_columns,
            pk_handle_column_id,
            common_handle_column_ids,
        })
    }

    pub(crate) fn decode_record_key_value_as_strings(
        &self,
        key: &[u8],
        value: &[u8],
    ) -> Result<Vec<Option<String>>, String> {
        check_record_key(key).map_err(|e| format!("record key expected: {e}"))?;
        let row = cut_row(
            value.to_vec(),
            &self.column_id_set,
            self.tipb_columns.clone().into(),
        )
        .map_err(|e| format!("failed to cut row: {e}"))?;
        let common_handle = self.decode_common_handle_columns(key)?;
        let int_handle = if self.pk_handle_column_id.is_some() {
            Some(decode_int_handle(key).map_err(|e| format!("failed to decode int handle: {e}"))?)
        } else {
            None
        };

        let mut eval_ctx = EvalContext::default();
        let mut decoded = Vec::with_capacity(self.columns.len());
        for (column, tipb_column) in self.columns.iter().zip(self.tipb_columns.iter()) {
            let datum = if Some(column.id) == self.pk_handle_column_id {
                Some(int_handle_datum(
                    column,
                    int_handle.expect("pk handle must exist"),
                ))
            } else if let Some(datum) = common_handle.get(&column.id) {
                Some(datum.clone())
            } else if let Some(raw) = row.get(column.id) {
                let mut raw: BytesSlice<'_> = raw;
                Some(
                    decode_col_value(&mut raw, &mut eval_ctx, tipb_column)
                        .map_err(|e| format!("failed to decode column {}: {e}", column.name.o))?,
                )
            } else {
                None
            };
            decoded.push(datum.and_then(|datum| format_export_datum(column, datum)));
        }
        Ok(decoded)
    }

    fn decode_common_handle_columns(
        &self,
        key: &[u8],
    ) -> Result<std::collections::HashMap<i64, Datum>, String> {
        if self.common_handle_column_ids.is_empty() {
            return Ok(Default::default());
        }

        let mut handle = decode_common_handle(key)
            .map_err(|e| format!("failed to decode common handle: {e}"))?;
        let mut decoded = std::collections::HashMap::new();
        for column_id in &self.common_handle_column_ids {
            let tipb_column = self
                .tipb_columns
                .iter()
                .find(|col| col.get_column_id() == *column_id)
                .ok_or_else(|| {
                    format!("missing tipb column for common handle column {}", column_id)
                })?;
            let (raw, remaining) = datum::split_datum(handle, false)
                .map_err(|e| format!("failed to split common handle datum: {e}"))?;
            let mut raw: BytesSlice<'_> = raw;
            let datum = decode_col_value(&mut raw, &mut EvalContext::default(), tipb_column)
                .map_err(|e| format!("failed to decode common handle column {}: {e}", column_id))?;
            decoded.insert(*column_id, datum);
            handle = remaining;
        }
        Ok(decoded)
    }
}

fn primary_index_column_ids(
    table_info: &TableInfo,
    columns: &[ColumnInfo],
) -> Result<Vec<i64>, String> {
    let primary = table_info
        .index_info
        .as_ref()
        .and_then(|indexes| indexes.iter().find(|idx| idx.is_primary))
        .ok_or_else(|| {
            format!(
                "table {} is common handle but has no primary index",
                table_info.name.o
            )
        })?;

    primary
        .idx_cols
        .iter()
        .map(|idx_col| {
            let offset = usize::try_from(idx_col.offset)
                .map_err(|_| format!("invalid primary index offset {}", idx_col.offset))?;
            columns
                .get(offset)
                .map(|column| column.id)
                .ok_or_else(|| format!("primary index offset {} out of range", offset))
        })
        .collect()
}

fn int_handle_datum(column: &ColumnInfo, handle: i64) -> Datum {
    if (column.field_type.flag as u32 & FieldTypeFlag::UNSIGNED.bits())
        == FieldTypeFlag::UNSIGNED.bits()
    {
        Datum::U64(handle as u64)
    } else {
        Datum::I64(handle)
    }
}

fn format_export_datum(column: &ColumnInfo, datum: Datum) -> Option<String> {
    match datum {
        Datum::Null => None,
        Datum::I64(v) => Some(v.to_string()),
        Datum::U64(v) => Some(v.to_string()),
        Datum::F64(v) => Some(v.to_string()),
        Datum::Dur(v) => Some(v.to_string()),
        Datum::Dec(v) => Some(v.to_string()),
        Datum::Time(v) => Some(v.to_string()),
        Datum::Json(v) => Some(v.to_string()),
        Datum::Enum(v) => Some(v.to_string()),
        Datum::Set(v) => Some(v.to_string()),
        Datum::VectorFloat32(v) => Some(v.to_string()),
        Datum::Bytes(v) => Some(if is_textual_column(column) {
            String::from_utf8_lossy(&v).into_owned()
        } else {
            hex::encode(v)
        }),
        Datum::Min => Some("MIN".to_owned()),
        Datum::Max => Some("MAX".to_owned()),
    }
}

fn is_textual_column(column: &ColumnInfo) -> bool {
    match FieldTypeTp::from_i32(column.field_type.tp) {
        Some(
            FieldTypeTp::VarChar
            | FieldTypeTp::VarString
            | FieldTypeTp::String
            | FieldTypeTp::TinyBlob
            | FieldTypeTp::MediumBlob
            | FieldTypeTp::Blob
            | FieldTypeTp::LongBlob,
        ) => column.field_type.collate != "binary",
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use schema::schema::{CiStr, FieldType, IndexColumn, IndexInfo, TableInfo};
    use tidb_query_datatype::codec::{
        Datum, datum,
        table::{append_common_handle_row_key, append_row_key, encode_row},
    };

    use super::*;

    fn test_column(id: i64, offset: i64, name: &str, tp: FieldTypeTp, flag: u32) -> ColumnInfo {
        ColumnInfo {
            id,
            offset,
            name: CiStr {
                o: name.to_owned(),
                l: name.to_lowercase(),
            },
            field_type: FieldType {
                tp: tp as i32,
                flag: flag as i32,
                collate: "utf8mb4_bin".to_owned(),
                ..Default::default()
            },
            ..Default::default()
        }
    }

    fn test_table(columns: Vec<ColumnInfo>) -> TableInfo {
        TableInfo {
            id: 42,
            name: CiStr {
                o: "t".to_owned(),
                l: "t".to_owned(),
            },
            cols: Some(columns),
            ..Default::default()
        }
    }

    fn test_index_column(offset: isize, name: &str) -> IndexColumn {
        IndexColumn {
            name: CiStr {
                o: name.to_owned(),
                l: name.to_lowercase(),
            },
            offset,
            length: -1,
        }
    }

    fn test_primary_index(idx_cols: Vec<IndexColumn>) -> IndexInfo {
        IndexInfo {
            id: 1,
            idx_name: CiStr {
                o: "PRIMARY".to_owned(),
                l: "primary".to_owned(),
            },
            tbl_name: CiStr {
                o: "t".to_owned(),
                l: "t".to_owned(),
            },
            idx_cols,
            state: Default::default(),
            is_unique: true,
            is_primary: true,
            is_invisible: false,
            is_global: false,
            mv_index: None,
            vector_index: None,
            full_text_index: None,
        }
    }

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
            schema
                .decode_record_key_value_as_strings(&key, &value)
                .unwrap(),
            vec![Some("7".to_owned()), Some("alice".to_owned())]
        );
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
            schema
                .decode_record_key_value_as_strings(&key, &value)
                .unwrap(),
            vec![
                Some("acme".to_owned()),
                Some("9".to_owned()),
                Some("bob".to_owned())
            ]
        );
    }
}
