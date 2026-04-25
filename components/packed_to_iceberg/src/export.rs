// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use api_version::{ApiV2, KvFormat};
use chrono::NaiveDate;
use collections::HashSet;
use iceberg::spec::{
    NestedField as IcebergSpecNestedField, PrimitiveType as IcebergSpecPrimitiveType,
    Type as IcebergSpecType,
};
use schema::schema::{ColumnInfo, DbInfo, TableInfo};
use tidb_query_datatype::{
    FieldTypeFlag, FieldTypeTp,
    codec::{Datum, table::encode_row_key_prefix},
};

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

    /// Turn decoded columns for this resolved table into the typed in-memory
    /// Iceberg columnar batch seam.
    pub fn build_iceberg_table_batch(
        &self,
        columns: ExportColumns,
    ) -> Result<IcebergColumnBatch, String> {
        let row_schema = ExportRowSchema::new(&self.table_info)?;
        let expected_column_names = row_schema.column_names();
        let actual_column_names = columns
            .columns
            .iter()
            .map(|column| column.info.name.o.clone())
            .collect::<Vec<_>>();
        if actual_column_names != expected_column_names {
            return Err(format!(
                "row columns {:?} do not match resolved table columns {:?}",
                actual_column_names, expected_column_names
            ));
        }

        let (fields, typed_columns) = columns
            .columns
            .into_iter()
            .map(ExportColumn::into_iceberg_column)
            .collect::<Result<Vec<_>, _>>()?
            .into_iter()
            .unzip();
        Ok(IcebergColumnBatch {
            database_name: self.database_name.clone(),
            table_name: self.table_info.name.o.clone(),
            fields,
            columns: typed_columns,
        })
    }

    pub(crate) fn empty_export_columns(&self) -> Result<ExportColumns, String> {
        let row_schema = ExportRowSchema::new(&self.table_info)?;
        Ok(ExportColumns {
            columns: row_schema
                .columns
                .into_iter()
                .map(|info| ExportColumn {
                    info,
                    values: Vec::new(),
                })
                .collect(),
        })
    }

    pub(crate) fn decode_columns(
        &self,
        row_schema: ExportRowSchema,
        pairs: Vec<(Vec<u8>, Vec<u8>)>,
    ) -> Result<ExportColumns, String> {
        let mut columns = row_schema
            .columns
            .iter()
            .cloned()
            .map(|info| ExportColumn {
                info,
                values: Vec::with_capacity(pairs.len()),
            })
            .collect::<Vec<_>>();
        for (key, value) in pairs {
            let (_, inner_key) = ApiV2::strip_keyspace(&key)
                .map_err(|e| format!("failed to strip keyspace prefix from row key: {e}"))?;
            let row = row_schema.decode_record_key_value(inner_key, &value)?;
            for (column, value) in columns.iter_mut().zip(row) {
                column.values.push(value);
            }
        }
        Ok(ExportColumns { columns })
    }
}

/// One table's decoded values, kept column-by-column in export column order.
#[derive(Clone, Debug)]
pub struct ExportColumns {
    pub columns: Vec<ExportColumn>,
}

#[derive(Clone, Debug)]
pub struct ExportColumn {
    pub info: ColumnInfo,
    pub values: Vec<Datum>,
}

impl ExportColumn {
    fn into_iceberg_column(
        self,
    ) -> Result<(IcebergSpecNestedField, Vec<Option<IcebergValue>>), String> {
        let ExportColumn { info, values } = self;
        let field = info.to_iceberg_field()?;
        let values = values
            .into_iter()
            .map(|value| field.convert_export_datum(&info, value))
            .collect::<Result<Vec<_>, _>>()?;
        Ok((field, values))
    }
}

/// One typed cell in the in-memory Iceberg-facing batch.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum IcebergValue {
    Long(i64),
    String(String),
    DateTimeMicros(i64),
}

/// One resolved table, re-expressed as an Iceberg-facing columnar batch.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct IcebergColumnBatch {
    pub database_name: String,
    pub table_name: String,
    pub fields: Vec<IcebergSpecNestedField>,
    pub columns: Vec<Vec<Option<IcebergValue>>>,
}

impl IcebergColumnBatch {
    pub(crate) fn row_count(&self) -> usize {
        self.columns.first().map_or(0, Vec::len)
    }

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
            columns: self.columns.clone(),
        })
    }
}

pub(crate) fn validate_columnar_shape<T>(
    columns: &[Vec<Option<T>>],
    expected_column_count: usize,
) -> Result<(), String> {
    if columns.len() == expected_column_count
        && columns
            .iter()
            .all(|c| c.len() == columns.first().map_or(0, Vec::len))
    {
        Ok(())
    } else {
        Err("invalid column batch shape".to_owned())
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
    fn is_textual_column(&self) -> bool;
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

    fn is_textual_column(&self) -> bool {
        matches!(
            FieldTypeTp::from_i32(self.field_type.tp),
            Some(FieldTypeTp::VarChar | FieldTypeTp::VarString | FieldTypeTp::String)
        ) && self.field_type.collate != "binary"
    }
}

pub(crate) trait IcebergNestedFieldExt {
    fn primitive_type(&self) -> Result<&IcebergSpecPrimitiveType, String>;

    fn convert_export_datum(
        &self,
        column: &ColumnInfo,
        value: Datum,
    ) -> Result<Option<IcebergValue>, String>;

    fn datum_as_long(&self, value: Datum) -> Result<i64, String>;

    fn datum_as_string(&self, column: &ColumnInfo, value: Datum) -> Result<String, String>;

    fn datetime_micros(
        &self,
        value: tidb_query_datatype::codec::mysql::Time,
    ) -> Result<i64, String>;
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

    fn convert_export_datum(
        &self,
        column: &ColumnInfo,
        value: Datum,
    ) -> Result<Option<IcebergValue>, String> {
        if matches!(value, Datum::Null) {
            return Ok(None);
        }
        match self.primitive_type()? {
            IcebergSpecPrimitiveType::Long => {
                self.datum_as_long(value).map(IcebergValue::Long).map(Some)
            }
            IcebergSpecPrimitiveType::String => self
                .datum_as_string(column, value)
                .map(IcebergValue::String)
                .map(Some),
            IcebergSpecPrimitiveType::Timestamp => match value {
                Datum::Time(time) => self
                    .datetime_micros(time)
                    .map(IcebergValue::DateTimeMicros)
                    .map(Some),
                other => Err(format!(
                    "column {} expected TiDB Time, got {other:?}",
                    self.name
                )),
            },
            other => Err(format!(
                "column {} type {:?} is not supported by the Iceberg batch value converter",
                self.name, other
            )),
        }
    }

    fn datum_as_long(&self, value: Datum) -> Result<i64, String> {
        match value {
            Datum::I64(value) => Ok(value),
            Datum::U64(value) => i64::try_from(value)
                .map_err(|e| format!("column {} expected i64-compatible integer: {e}", self.name)),
            other => Err(format!(
                "column {} expected integer datum, got {other:?}",
                self.name
            )),
        }
    }

    fn datum_as_string(&self, column: &ColumnInfo, value: Datum) -> Result<String, String> {
        match value {
            Datum::Bytes(value) if column.is_textual_column() => {
                Ok(String::from_utf8_lossy(&value).into_owned())
            }
            Datum::Dec(value) => Ok(value.to_string()),
            other => Err(format!(
                "column {} expected string-compatible datum, got {other:?}",
                self.name
            )),
        }
    }

    fn datetime_micros(
        &self,
        value: tidb_query_datatype::codec::mysql::Time,
    ) -> Result<i64, String> {
        NaiveDate::from_ymd_opt(value.year() as i32, value.month(), value.day())
            .and_then(|date| {
                date.and_hms_micro_opt(value.hour(), value.minute(), value.second(), value.micro())
            })
            .map(|datetime| datetime.and_utc().timestamp_micros())
            .ok_or_else(|| format!("column {} has invalid TiDB datetime {value}", self.name))
    }
}
