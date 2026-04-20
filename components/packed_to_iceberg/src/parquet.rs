// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::{io::Cursor, sync::Arc};

use bytes::Bytes;
use kvengine::dfs::Dfs;
use parquet::{
    basic::{
        ConvertedType as ParquetConvertedType, LogicalType as ParquetLogicalType,
        Repetition as ParquetRepetition, TimeUnit as ParquetTimeUnit, Type as ParquetPhysicalType,
    },
    data_type::{ByteArray, ByteArrayType, Int64Type},
    file::writer::{SerializedColumnWriter, SerializedFileWriter},
    schema::types::Type as ParquetSchemaType,
};

use crate::{IcebergField, IcebergPrimitiveType, IcebergTableBatch, IcebergValue};

/// One in-memory parquet data file payload built from one `IcebergTableBatch`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct IcebergParquetBytes {
    pub row_count: usize,
    pub bytes: Bytes,
}

/// Minimal persisted-file facts returned after writing one parquet payload to a
/// DFS/object-store key.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct IcebergDataFileFacts {
    pub object_key: String,
    pub file_size_bytes: u64,
    pub row_count: usize,
}

impl IcebergTableBatch {
    /// Encode this batch into one parquet data file payload, ready for a later
    /// DFS/object-store write seam.
    pub fn encode_parquet_bytes(&self) -> Result<IcebergParquetBytes, String> {
        encode_iceberg_parquet_bytes(self)
    }
}

impl IcebergParquetBytes {
    /// Write this parquet payload to one DFS/object-store key and return the
    /// minimal facts the later Iceberg metadata layer will need.
    ///
    /// Callers already inside async code can `.await` this directly.
    /// Synchronous callers can reuse `dfs.get_runtime().block_on(...)`.
    pub async fn write_to_object_key(
        &self,
        dfs: &dyn Dfs,
        object_key: impl Into<String>,
    ) -> Result<IcebergDataFileFacts, String> {
        write_iceberg_parquet_bytes_to_object_key(self, dfs, object_key.into()).await
    }
}
pub(crate) fn encode_iceberg_parquet_bytes(
    batch: &IcebergTableBatch,
) -> Result<IcebergParquetBytes, String> {
    let schema = parquet_schema_from_iceberg_fields(&batch.fields)?;
    let mut writer = SerializedFileWriter::new(Cursor::new(Vec::new()), schema, Default::default())
        .map_err(|e| {
            format!(
                "failed to create parquet writer for {}.{}: {e}",
                batch.database_name, batch.table_name
            )
        })?;
    let mut row_group_writer = writer.next_row_group().map_err(|e| {
        format!(
            "failed to open parquet row group for {}.{}: {e}",
            batch.database_name, batch.table_name
        )
    })?;

    for (field_idx, field) in batch.fields.iter().enumerate() {
        let Some(mut column_writer) = row_group_writer
            .next_column()
            .map_err(|e| format!("failed to open parquet column {}: {e}", field.name))?
        else {
            return Err(format!(
                "parquet schema ended before field {} at index {}",
                field.name, field_idx
            ));
        };

        match field.data_type {
            IcebergPrimitiveType::Long => write_iceberg_long_parquet_column(
                field,
                field_idx,
                &batch.rows,
                &mut column_writer,
            )?,
            IcebergPrimitiveType::String => write_iceberg_string_parquet_column(
                field,
                field_idx,
                &batch.rows,
                &mut column_writer,
            )?,
            IcebergPrimitiveType::DateTime => write_iceberg_datetime_parquet_column(
                field,
                field_idx,
                &batch.rows,
                &mut column_writer,
            )?,
        }
        column_writer
            .close()
            .map_err(|e| format!("failed to close parquet column {}: {e}", field.name))?;
    }

    if row_group_writer
        .next_column()
        .map_err(|e| format!("failed to finish parquet row group columns: {e}"))?
        .is_some()
    {
        return Err("parquet schema has more columns than the Iceberg batch".to_owned());
    }
    row_group_writer.close().map_err(|e| {
        format!(
            "failed to close parquet row group for {}.{}: {e}",
            batch.database_name, batch.table_name
        )
    })?;

    let buffer = writer.into_inner().map_err(|e| {
        format!(
            "failed to finish parquet bytes for {}.{}: {e}",
            batch.database_name, batch.table_name
        )
    })?;
    Ok(IcebergParquetBytes {
        row_count: batch.rows.len(),
        bytes: Bytes::from(buffer.into_inner()),
    })
}

pub(crate) async fn write_iceberg_parquet_bytes_to_object_key(
    parquet: &IcebergParquetBytes,
    dfs: &dyn Dfs,
    object_key: String,
) -> Result<IcebergDataFileFacts, String> {
    let file_size_bytes = u64::try_from(parquet.bytes.len()).map_err(|e| {
        format!("failed to report size for iceberg parquet object {object_key}: {e}")
    })?;
    dfs.put_object(
        object_key.clone(),
        parquet.bytes.clone(),
        object_key.clone(),
    )
    .await
    .map_err(|e| format!("failed to write iceberg parquet object {object_key}: {e}"))?;
    Ok(IcebergDataFileFacts {
        object_key,
        file_size_bytes,
        row_count: parquet.row_count,
    })
}

fn parquet_schema_from_iceberg_fields(
    fields: &[IcebergField],
) -> Result<Arc<ParquetSchemaType>, String> {
    let parquet_fields = fields
        .iter()
        .map(parquet_type_from_iceberg_field)
        .collect::<Result<Vec<_>, _>>()?;
    ParquetSchemaType::group_type_builder("schema")
        .with_fields(parquet_fields)
        .build()
        .map(Arc::new)
        .map_err(|e| format!("failed to build parquet schema: {e}"))
}

fn parquet_type_from_iceberg_field(field: &IcebergField) -> Result<Arc<ParquetSchemaType>, String> {
    let parquet_type = match field.data_type {
        IcebergPrimitiveType::Long => {
            ParquetSchemaType::primitive_type_builder(&field.name, ParquetPhysicalType::INT64)
                .with_repetition(parquet_repetition(field))
                .with_id(Some(field.field_id))
                .build()
        }
        IcebergPrimitiveType::String => {
            ParquetSchemaType::primitive_type_builder(&field.name, ParquetPhysicalType::BYTE_ARRAY)
                .with_repetition(parquet_repetition(field))
                .with_logical_type(Some(ParquetLogicalType::String))
                .with_converted_type(ParquetConvertedType::UTF8)
                .with_id(Some(field.field_id))
                .build()
        }
        IcebergPrimitiveType::DateTime => {
            ParquetSchemaType::primitive_type_builder(&field.name, ParquetPhysicalType::INT64)
                .with_repetition(parquet_repetition(field))
                .with_logical_type(Some(ParquetLogicalType::Timestamp {
                    is_adjusted_to_u_t_c: false,
                    unit: ParquetTimeUnit::MICROS(Default::default()),
                }))
                .with_converted_type(ParquetConvertedType::TIMESTAMP_MICROS)
                .with_id(Some(field.field_id))
                .build()
        }
    };
    parquet_type.map(Arc::new).map_err(|e| {
        format!(
            "failed to build parquet column {} (field id {}): {e}",
            field.name, field.field_id
        )
    })
}

fn parquet_repetition(field: &IcebergField) -> ParquetRepetition {
    if field.nullable {
        ParquetRepetition::OPTIONAL
    } else {
        ParquetRepetition::REQUIRED
    }
}

fn write_iceberg_long_parquet_column(
    field: &IcebergField,
    field_idx: usize,
    rows: &[Vec<Option<IcebergValue>>],
    column_writer: &mut SerializedColumnWriter<'_>,
) -> Result<(), String> {
    let (values, def_levels) = collect_iceberg_long_column_values(field, field_idx, rows)?;
    let written = column_writer
        .typed::<Int64Type>()
        .write_batch(&values, def_levels.as_deref(), None)
        .map_err(|e| format!("failed to write parquet long column {}: {e}", field.name))?;
    if written != values.len() {
        return Err(format!(
            "parquet writer only wrote {written} of {} long values for column {}",
            values.len(),
            field.name
        ));
    }
    Ok(())
}

fn collect_iceberg_long_column_values(
    field: &IcebergField,
    field_idx: usize,
    rows: &[Vec<Option<IcebergValue>>],
) -> Result<(Vec<i64>, Option<Vec<i16>>), String> {
    let mut values = Vec::with_capacity(rows.len());
    let mut def_levels = field.nullable.then(|| Vec::with_capacity(rows.len()));
    for (row_idx, row) in rows.iter().enumerate() {
        match iceberg_row_value(field, field_idx, row_idx, row)? {
            Some(IcebergValue::Long(value)) => {
                values.push(*value);
                if let Some(def_levels) = def_levels.as_mut() {
                    def_levels.push(1);
                }
            }
            Some(IcebergValue::String(_) | IcebergValue::DateTimeMicros(_)) => {
                return Err(format!(
                    "row {row_idx} column {} expected long value for parquet encoding",
                    field.name
                ));
            }
            None if field.nullable => {
                def_levels
                    .as_mut()
                    .expect("nullable column has def levels")
                    .push(0);
            }
            None => {
                return Err(format!(
                    "row {row_idx} column {} is null but the Iceberg field is required",
                    field.name
                ));
            }
        }
    }
    Ok((values, def_levels))
}

fn write_iceberg_string_parquet_column(
    field: &IcebergField,
    field_idx: usize,
    rows: &[Vec<Option<IcebergValue>>],
    column_writer: &mut SerializedColumnWriter<'_>,
) -> Result<(), String> {
    let (values, def_levels) = collect_iceberg_string_column_values(field, field_idx, rows)?;
    let written = column_writer
        .typed::<ByteArrayType>()
        .write_batch(&values, def_levels.as_deref(), None)
        .map_err(|e| format!("failed to write parquet string column {}: {e}", field.name))?;
    if written != values.len() {
        return Err(format!(
            "parquet writer only wrote {written} of {} string values for column {}",
            values.len(),
            field.name
        ));
    }
    Ok(())
}

fn write_iceberg_datetime_parquet_column(
    field: &IcebergField,
    field_idx: usize,
    rows: &[Vec<Option<IcebergValue>>],
    column_writer: &mut SerializedColumnWriter<'_>,
) -> Result<(), String> {
    let (values, def_levels) = collect_iceberg_datetime_column_values(field, field_idx, rows)?;
    let written = column_writer
        .typed::<Int64Type>()
        .write_batch(&values, def_levels.as_deref(), None)
        .map_err(|e| {
            format!(
                "failed to write parquet datetime column {}: {e}",
                field.name
            )
        })?;
    if written != values.len() {
        return Err(format!(
            "parquet writer only wrote {written} of {} datetime values for column {}",
            values.len(),
            field.name
        ));
    }
    Ok(())
}

fn collect_iceberg_string_column_values(
    field: &IcebergField,
    field_idx: usize,
    rows: &[Vec<Option<IcebergValue>>],
) -> Result<(Vec<ByteArray>, Option<Vec<i16>>), String> {
    let mut values = Vec::with_capacity(rows.len());
    let mut def_levels = field.nullable.then(|| Vec::with_capacity(rows.len()));
    for (row_idx, row) in rows.iter().enumerate() {
        match iceberg_row_value(field, field_idx, row_idx, row)? {
            Some(IcebergValue::String(value)) => {
                values.push(ByteArray::from(value.as_str()));
                if let Some(def_levels) = def_levels.as_mut() {
                    def_levels.push(1);
                }
            }
            Some(IcebergValue::Long(_) | IcebergValue::DateTimeMicros(_)) => {
                return Err(format!(
                    "row {row_idx} column {} expected string value for parquet encoding",
                    field.name
                ));
            }
            None if field.nullable => {
                def_levels
                    .as_mut()
                    .expect("nullable column has def levels")
                    .push(0);
            }
            None => {
                return Err(format!(
                    "row {row_idx} column {} is null but the Iceberg field is required",
                    field.name
                ));
            }
        }
    }
    Ok((values, def_levels))
}

fn collect_iceberg_datetime_column_values(
    field: &IcebergField,
    field_idx: usize,
    rows: &[Vec<Option<IcebergValue>>],
) -> Result<(Vec<i64>, Option<Vec<i16>>), String> {
    let mut values = Vec::with_capacity(rows.len());
    let mut def_levels = field.nullable.then(|| Vec::with_capacity(rows.len()));
    for (row_idx, row) in rows.iter().enumerate() {
        match iceberg_row_value(field, field_idx, row_idx, row)? {
            Some(IcebergValue::DateTimeMicros(value)) => {
                values.push(*value);
                if let Some(def_levels) = def_levels.as_mut() {
                    def_levels.push(1);
                }
            }
            Some(IcebergValue::Long(_) | IcebergValue::String(_)) => {
                return Err(format!(
                    "row {row_idx} column {} expected datetime value for parquet encoding",
                    field.name
                ));
            }
            None if field.nullable => {
                def_levels
                    .as_mut()
                    .expect("nullable column has def levels")
                    .push(0);
            }
            None => {
                return Err(format!(
                    "row {row_idx} column {} is null but the Iceberg field is required",
                    field.name
                ));
            }
        }
    }
    Ok((values, def_levels))
}

fn iceberg_row_value<'a>(
    field: &IcebergField,
    field_idx: usize,
    row_idx: usize,
    row: &'a [Option<IcebergValue>],
) -> Result<Option<&'a IcebergValue>, String> {
    row.get(field_idx)
        .ok_or_else(|| {
            format!(
                "row {row_idx} has {} columns but parquet writer needs field {} at index {}",
                row.len(),
                field.name,
                field_idx
            )
        })
        .map(|value| value.as_ref())
}
