// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use api_version::{ApiV2, KvFormat};
use chrono::NaiveDateTime;
use collections::HashSet;
use iceberg::spec::{
    NestedField as IcebergSpecNestedField, PrimitiveType as IcebergSpecPrimitiveType,
    Type as IcebergSpecType,
};
use schema::schema::{ColumnInfo, DbInfo, TableInfo};
use tidb_query_datatype::{FieldTypeFlag, FieldTypeTp, codec::table::encode_row_key_prefix};

use crate::row_schema::ExportRowSchema;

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
    /// Derive this table's relative object-store root under one caller-chosen
    /// warehouse/object-key prefix.
    pub fn table_object_key_under(
        &self,
        warehouse_root_object_key: impl AsRef<str>,
    ) -> Result<String, String> {
        let root = warehouse_root_object_key.as_ref();
        let database = self.database_name.to_lowercase();
        let table = self.table_info.name.o.to_lowercase();
        if root.is_empty() {
            return Err("cannot derive child object key under empty root".to_owned());
        }
        if root.starts_with('/') || root.ends_with('/') {
            return Err(format!(
                "cannot derive child object key from non-relative root {root}"
            ));
        }
        if root
            .split('/')
            .chain([database.as_str(), table.as_str()])
            .any(|segment| segment.is_empty())
        {
            return Err(format!(
                "cannot derive child object key from non-normalized root {root}"
            ));
        }
        Ok(format!("{root}/{database}/{table}"))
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
            .map(|column| column.to_iceberg_field())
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
            .map(|(row_idx, row)| fields.convert_export_row(row_idx, row))
            .collect::<Result<Vec<_>, _>>()?;
        Ok(IcebergTableBatch {
            database_name: self.database_name.clone(),
            table_name: self.table_info.name.o.clone(),
            fields,
            rows: typed_rows,
        })
    }

    pub(crate) fn empty_export_rows(&self) -> Result<ExportTableRows, String> {
        let row_schema = ExportRowSchema::new(&self.table_info)?;
        Ok(ExportTableRows {
            column_names: row_schema.column_names(),
            rows: Vec::new(),
        })
    }

    pub(crate) fn decode_rows(
        &self,
        row_schema: ExportRowSchema,
        pairs: Vec<(Vec<u8>, Vec<u8>)>,
    ) -> Result<ExportTableRows, String> {
        let mut rows = Vec::with_capacity(pairs.len());
        for (key, value) in pairs {
            let (_, inner_key) = ApiV2::strip_keyspace(&key)
                .map_err(|e| format!("failed to strip keyspace prefix from row key: {e}"))?;
            rows.push(row_schema.decode_record_key_value_as_strings(inner_key, &value)?);
        }
        Ok(ExportTableRows {
            column_names: row_schema.column_names(),
            rows,
        })
    }
}

/// One table's decoded rows, kept in export column order in memory.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ExportTableRows {
    pub column_names: Vec<String>,
    pub rows: Vec<Vec<Option<String>>>,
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
    pub fields: Vec<IcebergSpecNestedField>,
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
                    Ok(IcebergSpecNestedField {
                        id: i32::try_from(field_idx + 1).map_err(|e| {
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

/// The half-open key range that covers one table's TiDB record keys.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct TableRowKeyRange {
    start: Vec<u8>,
    end: Vec<u8>,
}

impl TableRowKeyRange {
    pub(crate) fn new(keyspace_id: u32, table_id: i64) -> Self {
        let mut start = ApiV2::get_keyspace_prefix_by_id(keyspace_id);
        start.extend_from_slice(&encode_row_key_prefix(table_id));
        let end = if let Some(last_non_ff) = start.iter().rposition(|byte| *byte != u8::MAX) {
            let mut next = start[..last_non_ff].to_vec();
            next.push(start[last_non_ff] + 1);
            next
        } else {
            Vec::new()
        };
        Self { start, end }
    }

    pub(crate) fn from_bounds(start: Vec<u8>, end: Vec<u8>) -> Self {
        Self { start, end }
    }

    pub(crate) fn start(&self) -> &[u8] {
        &self.start
    }

    pub(crate) fn end(&self) -> &[u8] {
        &self.end
    }

    #[cfg(test)]
    pub(crate) fn into_bounds(self) -> (Vec<u8>, Vec<u8>) {
        (self.start, self.end)
    }
}

pub(crate) trait ExportTableResolver {
    fn resolve_export_tables(
        &self,
        targets: &[ExportTableTarget],
    ) -> Result<Vec<ResolvedExportTable>, String>;
}

impl ExportTableResolver for [DbInfo] {
    fn resolve_export_tables(
        &self,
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

            let database = self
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
}

pub(crate) trait IcebergColumnExt {
    fn to_iceberg_field(&self) -> Result<IcebergSpecNestedField, String>;
    fn to_iceberg_primitive_type(&self) -> Result<IcebergSpecPrimitiveType, String>;
}

impl IcebergColumnExt for ColumnInfo {
    fn to_iceberg_field(&self) -> Result<IcebergSpecNestedField, String> {
        let field_id = i32::try_from(self.id).map_err(|_| {
            format!(
                "column {} id {} does not fit in i32-backed Iceberg/Parquet field ids",
                self.name.o, self.id
            )
        })?;
        let field_type = IcebergSpecType::Primitive(self.to_iceberg_primitive_type()?);
        if (self.field_type.flag as u32 & FieldTypeFlag::NOT_NULL.bits()) == 0 {
            Ok(IcebergSpecNestedField::optional(
                field_id,
                &self.name.o,
                field_type,
            ))
        } else {
            Ok(IcebergSpecNestedField::required(
                field_id,
                &self.name.o,
                field_type,
            ))
        }
    }

    fn to_iceberg_primitive_type(&self) -> Result<IcebergSpecPrimitiveType, String> {
        match FieldTypeTp::from_i32(self.field_type.tp) {
            Some(
                FieldTypeTp::Tiny
                | FieldTypeTp::Short
                | FieldTypeTp::Int24
                | FieldTypeTp::Long
                | FieldTypeTp::LongLong
                | FieldTypeTp::Year,
            ) => Ok(IcebergSpecPrimitiveType::Long),
            Some(FieldTypeTp::NewDecimal) => {
                // Preserve TiDB DECIMAL text exactly until this seam grows a
                // real Iceberg decimal primitive.
                Ok(IcebergSpecPrimitiveType::String)
            }
            Some(FieldTypeTp::DateTime) => Ok(IcebergSpecPrimitiveType::Timestamp),
            Some(FieldTypeTp::VarChar | FieldTypeTp::VarString | FieldTypeTp::String)
                if self.field_type.collate != "binary" =>
            {
                Ok(IcebergSpecPrimitiveType::String)
            }
            other => Err(format!(
                "column {} type {:?} is not yet supported by the Iceberg batch seam",
                self.name.o, other
            )),
        }
    }
}

trait IcebergRowFieldsExt {
    fn convert_export_row(
        &self,
        row_idx: usize,
        row: Vec<Option<String>>,
    ) -> Result<Vec<Option<IcebergValue>>, String>;
}

impl IcebergRowFieldsExt for [IcebergSpecNestedField] {
    fn convert_export_row(
        &self,
        row_idx: usize,
        row: Vec<Option<String>>,
    ) -> Result<Vec<Option<IcebergValue>>, String> {
        if row.len() != self.len() {
            return Err(format!(
                "row {} has {} values but schema expects {}",
                row_idx,
                row.len(),
                self.len()
            ));
        }

        self.iter()
            .zip(row)
            .map(|(field, value)| field.convert_export_value(value))
            .collect()
    }
}

pub(crate) trait IcebergNestedFieldExt {
    fn primitive_type(&self) -> Result<&IcebergSpecPrimitiveType, String>;

    fn convert_export_value(&self, value: Option<String>) -> Result<Option<IcebergValue>, String>;

    fn parse_datetime_micros(&self, value: &str) -> Result<i64, String>;
}

impl IcebergNestedFieldExt for IcebergSpecNestedField {
    fn primitive_type(&self) -> Result<&IcebergSpecPrimitiveType, String> {
        match self.field_type.as_ref() {
            IcebergSpecType::Primitive(primitive) => Ok(primitive),
            other => Err(format!(
                "field {} has non-primitive Iceberg type {:?}",
                self.name, other
            )),
        }
    }

    fn convert_export_value(&self, value: Option<String>) -> Result<Option<IcebergValue>, String> {
        let Some(value) = value else {
            return Ok(None);
        };

        match self.primitive_type()? {
            IcebergSpecPrimitiveType::Long => value
                .parse::<i64>()
                .map(IcebergValue::Long)
                .map(Some)
                .map_err(|e| format!("column {} expected i64-compatible text: {e}", self.name)),
            IcebergSpecPrimitiveType::String => Ok(Some(IcebergValue::String(value))),
            IcebergSpecPrimitiveType::Timestamp => self
                .parse_datetime_micros(&value)
                .map(IcebergValue::DateTimeMicros)
                .map(Some),
            other => Err(format!(
                "column {} type {:?} is not supported by the Iceberg batch value converter",
                self.name, other
            )),
        }
    }

    fn parse_datetime_micros(&self, value: &str) -> Result<i64, String> {
        const DATETIME_FORMATS: [&str; 2] = ["%Y-%m-%d %H:%M:%S%.f", "%Y-%m-%d %H:%M:%S"];
        DATETIME_FORMATS
            .iter()
            .find_map(|format| NaiveDateTime::parse_from_str(value, format).ok())
            .map(|datetime| datetime.and_utc().timestamp_micros())
            .ok_or_else(|| {
                format!(
                    "column {} expected DATETIME text like 2006-01-02 15:04:05[.123456], got {}",
                    self.name, value
                )
            })
    }
}
