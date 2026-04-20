// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::sync::Arc;

use api_version::{ApiV2, KvFormat};
use chrono::NaiveDateTime;
use collections::HashSet;
use schema::{
    KvScanner, load_schema,
    schema::{ColumnInfo, DbInfo},
};
use tidb_query_datatype::{FieldTypeFlag, FieldTypeTp, codec::table::encode_row_key_prefix};
use txn_types::TimeStamp;

use crate::{
    ExportRowSchema, ExportTableRows, ExportTableTarget, IcebergField, IcebergPrimitiveType,
    IcebergValue, ResolvedExportTable,
};
/// Resolve user-selected tables by scanning TiDB meta inside one snapshot.
pub async fn load_resolved_export_tables(
    kv_scanner: Arc<dyn KvScanner>,
    keyspace_id: u32,
    read_ts: TimeStamp,
    targets: &[ExportTableTarget],
) -> Result<Vec<ResolvedExportTable>, String> {
    let keyspace_prefix = ApiV2::get_keyspace_prefix_by_id(keyspace_id);
    let dbs = load_schema(kv_scanner, &keyspace_prefix, read_ts).await?;
    resolve_export_tables(&dbs, targets)
}

/// Scan one resolved table's record KVs and decode them into in-memory rows.
///
/// `SnapshotKvScanner` yields ApiV2 keys with the keyspace prefix still
/// attached, so this helper strips that outer prefix before delegating each KV
/// to `ExportRowSchema`.
pub async fn scan_export_table_rows(
    kv_scanner: Arc<dyn KvScanner>,
    keyspace_id: u32,
    read_ts: TimeStamp,
    table: &ResolvedExportTable,
) -> Result<ExportTableRows, String> {
    let row_schema = ExportRowSchema::new(&table.table_info)?;
    let (start, end) = table_row_key_range(keyspace_id, table.table_info.id);
    let pairs = kv_scanner.scan(&start, &end, read_ts).await?;
    let mut rows = Vec::with_capacity(pairs.len());
    for (key, value) in pairs {
        let (_, inner_key) = ApiV2::strip_keyspace(&key)
            .map_err(|e| format!("failed to strip keyspace prefix from row key: {e}"))?;
        rows.push(row_schema.decode_record_key_value_as_strings(inner_key, &value)?);
    }
    Ok(ExportTableRows {
        column_names: row_schema
            .columns
            .iter()
            .map(|column| column.name.o.clone())
            .collect(),
        rows,
    })
}

/// Build the half-open key range that covers one table's TiDB record keys.
///
/// The returned `start` is the table's record prefix inside the chosen
/// keyspace. The returned `end` is the next lexicographic key after that
/// prefix, so the range covers both int-handle and common-handle row keys.
pub fn table_row_key_range(keyspace_id: u32, table_id: i64) -> (Vec<u8>, Vec<u8>) {
    let mut start = ApiV2::get_keyspace_prefix_by_id(keyspace_id);
    start.extend_from_slice(&encode_row_key_prefix(table_id));
    let end = next_prefix_key(&start);
    (start, end)
}

fn next_prefix_key(key: &[u8]) -> Vec<u8> {
    let Some(last_non_ff) = key.iter().rposition(|byte| *byte != u8::MAX) else {
        return Vec::new();
    };
    let mut next = key[..last_non_ff].to_vec();
    next.push(key[last_non_ff] + 1);
    next
}

pub(crate) fn resolve_export_tables(
    dbs: &[DbInfo],
    targets: &[ExportTableTarget],
) -> Result<Vec<ResolvedExportTable>, String> {
    let mut seen_targets = HashSet::default();
    let mut resolved = Vec::with_capacity(targets.len());
    for target in targets {
        let normalized = target.normalized();
        if !seen_targets.insert(normalized.clone()) {
            return Err(format!(
                "duplicate export target {}.{}",
                target.database, target.table
            ));
        }

        let database = dbs
            .iter()
            .find(|db| db.name.l == normalized.0)
            .ok_or_else(|| format!("database {} not found", target.database))?;
        let table_info = database
            .tables
            .iter()
            .find(|table| table.name.l == normalized.1)
            .ok_or_else(|| format!("table {}.{} not found", target.database, target.table))?;
        resolved.push(ResolvedExportTable {
            database_id: database.id,
            database_name: database.name.o.clone(),
            table_info: table_info.clone(),
        });
    }
    Ok(resolved)
}

pub(crate) fn iceberg_field_from_column(column: &ColumnInfo) -> Result<IcebergField, String> {
    Ok(IcebergField {
        field_id: i32::try_from(column.id).map_err(|_| {
            format!(
                "column {} id {} does not fit in i32-backed Iceberg/Parquet field ids",
                column.name.o, column.id
            )
        })?,
        name: column.name.o.clone(),
        nullable: (column.field_type.flag as u32 & FieldTypeFlag::NOT_NULL.bits()) == 0,
        data_type: iceberg_primitive_type(column)?,
    })
}

fn iceberg_primitive_type(column: &ColumnInfo) -> Result<IcebergPrimitiveType, String> {
    match FieldTypeTp::from_i32(column.field_type.tp) {
        Some(
            FieldTypeTp::Tiny
            | FieldTypeTp::Short
            | FieldTypeTp::Int24
            | FieldTypeTp::Long
            | FieldTypeTp::LongLong
            | FieldTypeTp::Year,
        ) => Ok(IcebergPrimitiveType::Long),
        Some(FieldTypeTp::NewDecimal) => {
            // Preserve TiDB DECIMAL text exactly until this seam grows a real
            // Iceberg decimal primitive.
            Ok(IcebergPrimitiveType::String)
        }
        Some(FieldTypeTp::DateTime) => Ok(IcebergPrimitiveType::DateTime),
        Some(FieldTypeTp::VarChar | FieldTypeTp::VarString | FieldTypeTp::String)
            if column.field_type.collate != "binary" =>
        {
            Ok(IcebergPrimitiveType::String)
        }
        other => Err(format!(
            "column {} type {:?} is not yet supported by the Iceberg batch seam",
            column.name.o, other
        )),
    }
}

pub(crate) fn convert_iceberg_row(
    fields: &[IcebergField],
    row_idx: usize,
    row: Vec<Option<String>>,
) -> Result<Vec<Option<IcebergValue>>, String> {
    if row.len() != fields.len() {
        return Err(format!(
            "row {} has {} values but schema expects {}",
            row_idx,
            row.len(),
            fields.len()
        ));
    }

    fields
        .iter()
        .zip(row)
        .map(|(field, value)| convert_iceberg_value(field, value))
        .collect()
}

fn convert_iceberg_value(
    field: &IcebergField,
    value: Option<String>,
) -> Result<Option<IcebergValue>, String> {
    let Some(value) = value else {
        return Ok(None);
    };

    match field.data_type {
        IcebergPrimitiveType::Long => value
            .parse::<i64>()
            .map(IcebergValue::Long)
            .map(Some)
            .map_err(|e| format!("column {} expected i64-compatible text: {e}", field.name)),
        IcebergPrimitiveType::String => Ok(Some(IcebergValue::String(value))),
        IcebergPrimitiveType::DateTime => parse_tidy_datetime_micros(&field.name, &value)
            .map(IcebergValue::DateTimeMicros)
            .map(Some),
    }
}

fn parse_tidy_datetime_micros(field_name: &str, value: &str) -> Result<i64, String> {
    const DATETIME_FORMATS: [&str; 2] = ["%Y-%m-%d %H:%M:%S%.f", "%Y-%m-%d %H:%M:%S"];
    DATETIME_FORMATS
        .iter()
        .find_map(|format| NaiveDateTime::parse_from_str(value, format).ok())
        .map(|datetime| datetime.and_utc().timestamp_micros())
        .ok_or_else(|| {
            format!(
                "column {field_name} expected DATETIME text like 2006-01-02 15:04:05[.123456], got {value}"
            )
        })
}
