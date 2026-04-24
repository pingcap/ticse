// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::sync::Arc;

use api_version::{ApiV2, KvFormat};
use chrono::NaiveDateTime;
use collections::HashSet;
use kvengine::dfs::Dfs;
use schema::{
    KvScanner, load_schema,
    schema::{ColumnInfo, DbInfo, TableInfo},
};
use tidb_query_datatype::{FieldTypeFlag, FieldTypeTp, codec::table::encode_row_key_prefix};
use txn_types::TimeStamp;

use crate::{
    context::PackedExportContext,
    metadata::{IcebergMetadataFileFacts, relative_object_key_child},
    row_schema::ExportRowSchema,
};

/// A user-facing `database.table` selector for export.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ExportTableTarget {
    pub database: String,
    pub table: String,
}

impl ExportTableTarget {
    pub fn new(database: impl Into<String>, table: impl Into<String>) -> Self {
        Self {
            database: database.into(),
            table: table.into(),
        }
    }

    pub(crate) fn normalized(&self) -> (String, String) {
        (self.database.to_lowercase(), self.table.to_lowercase())
    }
}

/// A resolved export target with the concrete TiDB table metadata.
#[derive(Clone, Debug)]
pub struct ResolvedExportTable {
    pub database_id: i64,
    pub database_name: String,
    pub table_info: TableInfo,
}

impl ResolvedExportTable {
    /// Scan and decode this table's visible rows from one packed export
    /// context.
    pub async fn scan_rows_from(
        &self,
        ctx: &PackedExportContext,
    ) -> Result<ExportTableRows, String> {
        scan_export_table_rows(ctx.kv_scanner(), ctx.keyspace_id, ctx.read_ts, self).await
    }

    /// Derive this table's relative object-store root under one caller-chosen
    /// warehouse/object-key prefix.
    pub fn table_object_key_under(
        &self,
        warehouse_root_object_key: impl AsRef<str>,
    ) -> Result<String, String> {
        relative_object_key_child(
            warehouse_root_object_key.as_ref(),
            &[
                &self.database_name.to_lowercase(),
                &self.table_info.name.o.to_lowercase(),
            ],
        )
    }

    /// Scan and decode this table from one packed export context, then turn
    /// the result into the typed in-memory Iceberg batch seam.
    pub async fn build_iceberg_table_batch_from(
        &self,
        ctx: &PackedExportContext,
    ) -> Result<IcebergTableBatch, String> {
        let rows = self.scan_rows_from(ctx).await?;
        self.build_iceberg_table_batch(rows)
    }

    /// Scan and decode this table into shard-aligned Iceberg batches.
    ///
    /// Each returned batch stays within one snapshot shard range, which keeps
    /// publish-time memory bounded by one shard at a time and gives later
    /// callers a natural unit for parallel export work.
    pub async fn build_iceberg_table_batches_by_shard_from(
        &self,
        ctx: &PackedExportContext,
    ) -> Result<Vec<IcebergTableBatch>, String> {
        let (start, end) = table_row_key_range(ctx.keyspace_id, self.table_info.id);
        let mut batches = Vec::with_capacity(ctx.scanner.shard_count(&start, &end).max(1));
        for (range_start, range_end) in ctx.scanner.shard_scan_ranges(&start, &end) {
            let rows = scan_export_table_rows_in_range(
                ctx.kv_scanner(),
                ctx.read_ts,
                self,
                &range_start,
                &range_end,
            )
            .await?;
            if rows.rows.is_empty() {
                continue;
            }
            batches.push(self.build_iceberg_table_batch(rows)?);
        }
        if batches.is_empty() {
            batches.push(self.build_iceberg_table_batch(empty_export_table_rows(self)?)?);
        }
        Ok(batches)
    }

    /// Scan, decode, batch, and publish this resolved table as one brand-new
    /// Iceberg table to the current S3/MinIO-backed DFS.
    ///
    /// The caller provides only the packed export context plus the table root
    /// object key. This keeps the publish-side seam centered on the resolved
    /// table instead of forcing callers to juggle an intermediate batch.
    ///
    /// Internally this publish path now scans and writes one shard-aligned
    /// batch at a time so large tables no longer need one all-table in-memory
    /// batch before the first parquet file can be emitted.
    pub async fn publish_initial_table_to_s3_dfs_from(
        &self,
        ctx: &PackedExportContext,
        dfs: &dyn Dfs,
        table_object_key: impl Into<String>,
    ) -> Result<IcebergMetadataFileFacts, String> {
        let batches = self.build_iceberg_table_batches_by_shard_from(ctx).await?;
        IcebergTableBatch::publish_initial_table_batches_to_s3_dfs(&batches, dfs, table_object_key)
            .await
    }

    /// Scan, decode, batch, derive this table's child object-key root beneath
    /// one warehouse/object-key prefix, then publish the brand-new Iceberg
    /// table there.
    pub async fn publish_initial_table_under_s3_dfs_from(
        &self,
        ctx: &PackedExportContext,
        dfs: &dyn Dfs,
        warehouse_root_object_key: impl AsRef<str>,
    ) -> Result<IcebergMetadataFileFacts, String> {
        self.publish_initial_table_to_s3_dfs_from(
            ctx,
            dfs,
            self.table_object_key_under(warehouse_root_object_key)?,
        )
        .await
    }

    /// Turn decoded rows for this resolved table into the typed in-memory
    /// Iceberg batch seam.
    pub fn build_iceberg_table_batch(
        &self,
        rows: ExportTableRows,
    ) -> Result<IcebergTableBatch, String> {
        let row_schema = ExportRowSchema::new(&self.table_info)?;
        let fields = row_schema
            .columns
            .iter()
            .map(iceberg_field_from_column)
            .collect::<Result<Vec<_>, _>>()?;
        let expected_column_names = fields
            .iter()
            .map(|field| field.name.clone())
            .collect::<Vec<_>>();
        if rows.column_names != expected_column_names {
            return Err(format!(
                "row columns {:?} do not match resolved table columns {:?}",
                rows.column_names, expected_column_names
            ));
        }

        let typed_rows = rows
            .rows
            .into_iter()
            .enumerate()
            .map(|(row_idx, row)| convert_iceberg_row(&fields, row_idx, row))
            .collect::<Result<Vec<_>, _>>()?;
        Ok(IcebergTableBatch {
            database_name: self.database_name.clone(),
            table_name: self.table_info.name.o.clone(),
            fields,
            rows: typed_rows,
        })
    }
}

/// One table's decoded rows, kept in export column order in memory.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ExportTableRows {
    pub column_names: Vec<String>,
    pub rows: Vec<Vec<Option<String>>>,
}

/// A minimal Iceberg-facing primitive type for the first in-memory batch seam.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum IcebergPrimitiveType {
    Long,
    String,
    DateTime,
}

/// One Iceberg-facing column field derived from a TiDB table column.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct IcebergField {
    pub field_id: i32,
    pub name: String,
    pub nullable: bool,
    pub data_type: IcebergPrimitiveType,
}

/// One typed cell in the in-memory Iceberg-facing batch.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum IcebergValue {
    Long(i64),
    String(String),
    DateTimeMicros(i64),
}

/// One resolved table, re-expressed as an Iceberg-facing in-memory batch.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct IcebergTableBatch {
    pub database_name: String,
    pub table_name: String,
    pub fields: Vec<IcebergField>,
    pub rows: Vec<Vec<Option<IcebergValue>>>,
}

impl IcebergTableBatch {
    /// Reassign this batch's field ids to the canonical numbering used when an
    /// Iceberg library creates a brand-new table from scratch.
    ///
    /// Today this export seam only emits top-level primitive columns, so the
    /// canonical numbering is simply the table column order starting at 1.
    /// Callers that need Parquet bytes and new-table metadata to agree should
    /// run this once, then reuse the returned batch for both paths.
    pub fn with_fresh_field_ids(&self) -> Result<Self, String> {
        Ok(Self {
            database_name: self.database_name.clone(),
            table_name: self.table_name.clone(),
            fields: self
                .fields
                .iter()
                .enumerate()
                .map(|(field_idx, field)| {
                    Ok(IcebergField {
                        field_id: i32::try_from(field_idx + 1).map_err(|e| {
                            format!(
                                "too many iceberg fields in {}.{} to assign fresh ids: {e}",
                                self.database_name, self.table_name
                            )
                        })?,
                        ..field.clone()
                    })
                })
                .collect::<Result<Vec<_>, String>>()?,
            rows: self.rows.clone(),
        })
    }
}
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
    let (start, end) = table_row_key_range(keyspace_id, table.table_info.id);
    scan_export_table_rows_in_range(kv_scanner, read_ts, table, &start, &end).await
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

fn empty_export_table_rows(table: &ResolvedExportTable) -> Result<ExportTableRows, String> {
    let row_schema = ExportRowSchema::new(&table.table_info)?;
    Ok(ExportTableRows {
        column_names: export_row_column_names(&row_schema),
        rows: Vec::new(),
    })
}

async fn scan_export_table_rows_in_range(
    kv_scanner: Arc<dyn KvScanner>,
    read_ts: TimeStamp,
    table: &ResolvedExportTable,
    start: &[u8],
    end: &[u8],
) -> Result<ExportTableRows, String> {
    let row_schema = ExportRowSchema::new(&table.table_info)?;
    let pairs = kv_scanner.scan(start, end, read_ts).await?;
    let mut rows = Vec::with_capacity(pairs.len());
    for (key, value) in pairs {
        let (_, inner_key) = ApiV2::strip_keyspace(&key)
            .map_err(|e| format!("failed to strip keyspace prefix from row key: {e}"))?;
        rows.push(row_schema.decode_record_key_value_as_strings(inner_key, &value)?);
    }
    Ok(ExportTableRows {
        column_names: export_row_column_names(&row_schema),
        rows,
    })
}

fn export_row_column_names(row_schema: &ExportRowSchema) -> Vec<String> {
    row_schema
        .columns
        .iter()
        .map(|column| column.name.o.clone())
        .collect()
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
