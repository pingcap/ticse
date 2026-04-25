// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::collections::HashMap;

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

/// Decode TiDB record KV pairs into ordered column values for export.
#[derive(Clone)]
pub struct ExportRowSchema {
    pub(crate) columns: Vec<ColumnInfo>,
    tipb_columns: Vec<tipb::ColumnInfo>,
    column_id_set: HashSet<i64>,
    pk_handle_column_id: Option<i64>,
    common_handle_column_ids: Vec<i64>,
}

impl ExportRowSchema {
    pub fn new(table_info: &TableInfo) -> Result<Self, String> {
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
            table_info.primary_index_column_ids(&all_columns)?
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

    pub fn decode_record_key_value_as_strings(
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
                Some(column.int_handle_datum(int_handle.expect("pk handle must exist")))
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
            decoded.push(datum.and_then(|datum| self.format_export_datum(column, datum)));
        }
        Ok(decoded)
    }

    pub(crate) fn column_names(&self) -> Vec<String> {
        self.columns
            .iter()
            .map(|column| column.name.o.clone())
            .collect()
    }

    fn decode_common_handle_columns(&self, key: &[u8]) -> Result<HashMap<i64, Datum>, String> {
        if self.common_handle_column_ids.is_empty() {
            return Ok(Default::default());
        }

        let mut handle = decode_common_handle(key)
            .map_err(|e| format!("failed to decode common handle: {e}"))?;
        let mut decoded = HashMap::new();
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

    fn format_export_datum(&self, column: &ColumnInfo, datum: Datum) -> Option<String> {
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
            Datum::Bytes(v) => Some(if self.is_textual_column(column) {
                String::from_utf8_lossy(&v).into_owned()
            } else {
                hex::encode(v)
            }),
            Datum::Min => Some("MIN".to_owned()),
            Datum::Max => Some("MAX".to_owned()),
        }
    }

    fn is_textual_column(&self, column: &ColumnInfo) -> bool {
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
}

trait TableInfoExportExt {
    fn primary_index_column_ids(&self, columns: &[ColumnInfo]) -> Result<Vec<i64>, String>;
}

impl TableInfoExportExt for TableInfo {
    fn primary_index_column_ids(&self, columns: &[ColumnInfo]) -> Result<Vec<i64>, String> {
        let primary = self
            .index_info
            .as_ref()
            .and_then(|indexes| indexes.iter().find(|idx| idx.is_primary))
            .ok_or_else(|| {
                format!(
                    "table {} is common handle but has no primary index",
                    self.name.o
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
}

trait ColumnInfoExportExt {
    fn int_handle_datum(&self, handle: i64) -> Datum;
}

impl ColumnInfoExportExt for ColumnInfo {
    fn int_handle_datum(&self, handle: i64) -> Datum {
        if (self.field_type.flag as u32 & FieldTypeFlag::UNSIGNED.bits())
            == FieldTypeFlag::UNSIGNED.bits()
        {
            Datum::U64(handle as u64)
        } else {
            Datum::I64(handle)
        }
    }
}
