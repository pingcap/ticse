// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::{io::Cursor, sync::Arc};

use bytes::Bytes;
use iceberg::spec::{
    NestedField as IcebergSpecNestedField, PrimitiveType as IcebergSpecPrimitiveType,
};
use parquet::{
    basic::{
        ConvertedType as ParquetConvertedType, LogicalType as ParquetLogicalType,
        Repetition as ParquetRepetition, TimeUnit as ParquetTimeUnit, Type as ParquetPhysicalType,
    },
    data_type::{ByteArray, ByteArrayType, Int64Type},
    file::writer::{SerializedColumnWriter, SerializedFileWriter},
    schema::types::Type as ParquetSchemaType,
};

use crate::{
    IcebergTableBatch, IcebergValue, context::PackedExportContext, export::IcebergNestedFieldExt,
};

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
        let schema = self.fields.parquet_schema()?;
        let mut writer =
            SerializedFileWriter::new(Cursor::new(Vec::new()), schema, Default::default())
                .map_err(|e| {
                    format!(
                        "failed to create parquet writer for {}.{}: {e}",
                        self.database_name, self.table_name
                    )
                })?;
        let mut row_group_writer = writer.next_row_group().map_err(|e| {
            format!(
                "failed to open parquet row group for {}.{}: {e}",
                self.database_name, self.table_name
            )
        })?;

        for (field_idx, field) in self.fields.iter().enumerate() {
            let Some(mut column_writer) = row_group_writer
                .next_column()
                .map_err(|e| format!("failed to open parquet column {}: {e}", field.name))?
            else {
                return Err(format!(
                    "parquet schema ended before field {} at index {}",
                    field.name, field_idx
                ));
            };

            field.write_parquet_column(field_idx, &self.rows, &mut column_writer)?;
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
                self.database_name, self.table_name
            )
        })?;

        let buffer = writer.into_inner().map_err(|e| {
            format!(
                "failed to finish parquet bytes for {}.{}: {e}",
                self.database_name, self.table_name
            )
        })?;
        Ok(IcebergParquetBytes {
            row_count: self.rows.len(),
            bytes: Bytes::from(buffer.into_inner()),
        })
    }
}

impl PackedExportContext {
    pub(crate) async fn write_parquet_object(
        &mut self,
        parquet: &IcebergParquetBytes,
        object_key: String,
    ) -> Result<IcebergDataFileFacts, String> {
        let file_size_bytes = u64::try_from(parquet.bytes.len()).map_err(|e| {
            format!("failed to report size for iceberg parquet object {object_key}: {e}")
        })?;
        self.put_object(object_key.clone(), parquet.bytes.clone())
            .await
            .map_err(|e| format!("failed to write iceberg parquet object {object_key}: {e}"))?;
        Ok(IcebergDataFileFacts {
            object_key,
            file_size_bytes,
            row_count: parquet.row_count,
        })
    }
}

trait ParquetFieldsSchemaExt {
    fn parquet_schema(&self) -> Result<Arc<ParquetSchemaType>, String>;
}

impl ParquetFieldsSchemaExt for [IcebergSpecNestedField] {
    fn parquet_schema(&self) -> Result<Arc<ParquetSchemaType>, String> {
        let parquet_fields = self
            .iter()
            .map(|field| field.parquet_schema_type())
            .collect::<Result<Vec<_>, _>>()?;
        ParquetSchemaType::group_type_builder("schema")
            .with_fields(parquet_fields)
            .build()
            .map(Arc::new)
            .map_err(|e| format!("failed to build parquet schema: {e}"))
    }
}

trait ParquetFieldSchemaExt {
    fn parquet_schema_type(&self) -> Result<Arc<ParquetSchemaType>, String>;
    fn parquet_repetition(&self) -> ParquetRepetition;
}

impl ParquetFieldSchemaExt for IcebergSpecNestedField {
    fn parquet_schema_type(&self) -> Result<Arc<ParquetSchemaType>, String> {
        let parquet_type = match self.primitive_type()? {
            IcebergSpecPrimitiveType::Long => {
                ParquetSchemaType::primitive_type_builder(&self.name, ParquetPhysicalType::INT64)
                    .with_repetition(self.parquet_repetition())
                    .with_id(Some(self.id))
                    .build()
            }
            IcebergSpecPrimitiveType::String => ParquetSchemaType::primitive_type_builder(
                &self.name,
                ParquetPhysicalType::BYTE_ARRAY,
            )
            .with_repetition(self.parquet_repetition())
            .with_logical_type(Some(ParquetLogicalType::String))
            .with_converted_type(ParquetConvertedType::UTF8)
            .with_id(Some(self.id))
            .build(),
            IcebergSpecPrimitiveType::Timestamp => {
                ParquetSchemaType::primitive_type_builder(&self.name, ParquetPhysicalType::INT64)
                    .with_repetition(self.parquet_repetition())
                    .with_logical_type(Some(ParquetLogicalType::Timestamp {
                        is_adjusted_to_u_t_c: false,
                        unit: ParquetTimeUnit::MICROS(Default::default()),
                    }))
                    .with_converted_type(ParquetConvertedType::TIMESTAMP_MICROS)
                    .with_id(Some(self.id))
                    .build()
            }
            other => {
                return Err(format!(
                    "parquet schema does not support Iceberg field {} type {:?}",
                    self.name, other
                ));
            }
        };
        parquet_type.map(Arc::new).map_err(|e| {
            format!(
                "failed to build parquet column {} (field id {}): {e}",
                self.name, self.id
            )
        })
    }

    fn parquet_repetition(&self) -> ParquetRepetition {
        if self.required {
            ParquetRepetition::REQUIRED
        } else {
            ParquetRepetition::OPTIONAL
        }
    }
}

trait ParquetColumnWriterExt {
    fn write_parquet_column(
        &self,
        field_idx: usize,
        rows: &[Vec<Option<IcebergValue>>],
        column_writer: &mut SerializedColumnWriter<'_>,
    ) -> Result<(), String>;

    fn write_long_parquet_column(
        &self,
        field_idx: usize,
        rows: &[Vec<Option<IcebergValue>>],
        column_writer: &mut SerializedColumnWriter<'_>,
    ) -> Result<(), String>;

    fn write_string_parquet_column(
        &self,
        field_idx: usize,
        rows: &[Vec<Option<IcebergValue>>],
        column_writer: &mut SerializedColumnWriter<'_>,
    ) -> Result<(), String>;

    fn write_timestamp_parquet_column(
        &self,
        field_idx: usize,
        rows: &[Vec<Option<IcebergValue>>],
        column_writer: &mut SerializedColumnWriter<'_>,
    ) -> Result<(), String>;

    fn ensure_parquet_values_written(
        &self,
        written: usize,
        expected: usize,
        value_name: &str,
    ) -> Result<(), String>;
}

impl ParquetColumnWriterExt for IcebergSpecNestedField {
    fn write_parquet_column(
        &self,
        field_idx: usize,
        rows: &[Vec<Option<IcebergValue>>],
        column_writer: &mut SerializedColumnWriter<'_>,
    ) -> Result<(), String> {
        match self.primitive_type()? {
            IcebergSpecPrimitiveType::Long => {
                self.write_long_parquet_column(field_idx, rows, column_writer)
            }
            IcebergSpecPrimitiveType::String => {
                self.write_string_parquet_column(field_idx, rows, column_writer)
            }
            IcebergSpecPrimitiveType::Timestamp => {
                self.write_timestamp_parquet_column(field_idx, rows, column_writer)
            }
            other => Err(format!(
                "parquet encoding does not support Iceberg field {} type {:?}",
                self.name, other
            )),
        }
    }

    fn write_long_parquet_column(
        &self,
        field_idx: usize,
        rows: &[Vec<Option<IcebergValue>>],
        column_writer: &mut SerializedColumnWriter<'_>,
    ) -> Result<(), String> {
        let (values, def_levels) = ParquetColumnValues::new(self, field_idx, rows).long()?;
        let written = column_writer
            .typed::<Int64Type>()
            .write_batch(&values, def_levels.as_deref(), None)
            .map_err(|e| format!("failed to write parquet long column {}: {e}", self.name))?;
        self.ensure_parquet_values_written(written, values.len(), "long")
    }

    fn write_string_parquet_column(
        &self,
        field_idx: usize,
        rows: &[Vec<Option<IcebergValue>>],
        column_writer: &mut SerializedColumnWriter<'_>,
    ) -> Result<(), String> {
        let (values, def_levels) = ParquetColumnValues::new(self, field_idx, rows).string()?;
        let written = column_writer
            .typed::<ByteArrayType>()
            .write_batch(&values, def_levels.as_deref(), None)
            .map_err(|e| format!("failed to write parquet string column {}: {e}", self.name))?;
        self.ensure_parquet_values_written(written, values.len(), "string")
    }

    fn write_timestamp_parquet_column(
        &self,
        field_idx: usize,
        rows: &[Vec<Option<IcebergValue>>],
        column_writer: &mut SerializedColumnWriter<'_>,
    ) -> Result<(), String> {
        let (values, def_levels) = ParquetColumnValues::new(self, field_idx, rows).timestamp()?;
        let written = column_writer
            .typed::<Int64Type>()
            .write_batch(&values, def_levels.as_deref(), None)
            .map_err(|e| format!("failed to write parquet datetime column {}: {e}", self.name))?;
        self.ensure_parquet_values_written(written, values.len(), "datetime")
    }

    fn ensure_parquet_values_written(
        &self,
        written: usize,
        expected: usize,
        value_name: &str,
    ) -> Result<(), String> {
        if written != expected {
            return Err(format!(
                "parquet writer only wrote {written} of {expected} {value_name} values for column {}",
                self.name
            ));
        }
        Ok(())
    }
}

struct ParquetColumnValues<'a> {
    field: &'a IcebergSpecNestedField,
    field_idx: usize,
    rows: &'a [Vec<Option<IcebergValue>>],
}

impl<'a> ParquetColumnValues<'a> {
    fn new(
        field: &'a IcebergSpecNestedField,
        field_idx: usize,
        rows: &'a [Vec<Option<IcebergValue>>],
    ) -> Self {
        Self {
            field,
            field_idx,
            rows,
        }
    }

    fn long(&self) -> Result<(Vec<i64>, Option<Vec<i16>>), String> {
        let mut values = Vec::with_capacity(self.rows.len());
        let mut def_levels = (!self.field.required).then(|| Vec::with_capacity(self.rows.len()));
        for (row_idx, row) in self.rows.iter().enumerate() {
            match self.row_value(row_idx, row)? {
                Some(IcebergValue::Long(value)) => {
                    values.push(*value);
                    if let Some(def_levels) = def_levels.as_mut() {
                        def_levels.push(1);
                    }
                }
                Some(IcebergValue::String(_) | IcebergValue::DateTimeMicros(_)) => {
                    return Err(format!(
                        "row {row_idx} column {} expected long value for parquet encoding",
                        self.field.name
                    ));
                }
                None if !self.field.required => {
                    def_levels
                        .as_mut()
                        .expect("optional column has def levels")
                        .push(0);
                }
                None => self.required_null_error(row_idx)?,
            }
        }
        Ok((values, def_levels))
    }

    fn string(&self) -> Result<(Vec<ByteArray>, Option<Vec<i16>>), String> {
        let mut values = Vec::with_capacity(self.rows.len());
        let mut def_levels = (!self.field.required).then(|| Vec::with_capacity(self.rows.len()));
        for (row_idx, row) in self.rows.iter().enumerate() {
            match self.row_value(row_idx, row)? {
                Some(IcebergValue::String(value)) => {
                    values.push(ByteArray::from(value.as_str()));
                    if let Some(def_levels) = def_levels.as_mut() {
                        def_levels.push(1);
                    }
                }
                Some(IcebergValue::Long(_) | IcebergValue::DateTimeMicros(_)) => {
                    return Err(format!(
                        "row {row_idx} column {} expected string value for parquet encoding",
                        self.field.name
                    ));
                }
                None if !self.field.required => {
                    def_levels
                        .as_mut()
                        .expect("optional column has def levels")
                        .push(0);
                }
                None => self.required_null_error(row_idx)?,
            }
        }
        Ok((values, def_levels))
    }

    fn timestamp(&self) -> Result<(Vec<i64>, Option<Vec<i16>>), String> {
        let mut values = Vec::with_capacity(self.rows.len());
        let mut def_levels = (!self.field.required).then(|| Vec::with_capacity(self.rows.len()));
        for (row_idx, row) in self.rows.iter().enumerate() {
            match self.row_value(row_idx, row)? {
                Some(IcebergValue::DateTimeMicros(value)) => {
                    values.push(*value);
                    if let Some(def_levels) = def_levels.as_mut() {
                        def_levels.push(1);
                    }
                }
                Some(IcebergValue::Long(_) | IcebergValue::String(_)) => {
                    return Err(format!(
                        "row {row_idx} column {} expected datetime value for parquet encoding",
                        self.field.name
                    ));
                }
                None if !self.field.required => {
                    def_levels
                        .as_mut()
                        .expect("optional column has def levels")
                        .push(0);
                }
                None => self.required_null_error(row_idx)?,
            }
        }
        Ok((values, def_levels))
    }

    fn row_value<'row>(
        &self,
        row_idx: usize,
        row: &'row [Option<IcebergValue>],
    ) -> Result<Option<&'row IcebergValue>, String> {
        row.get(self.field_idx)
            .ok_or_else(|| {
                format!(
                    "row {row_idx} has {} columns but parquet writer needs field {} at index {}",
                    row.len(),
                    self.field.name,
                    self.field_idx
                )
            })
            .map(|value| value.as_ref())
    }

    fn required_null_error(&self, row_idx: usize) -> Result<(), String> {
        Err(format!(
            "row {row_idx} column {} is null but the Iceberg field is required",
            self.field.name
        ))
    }
}
