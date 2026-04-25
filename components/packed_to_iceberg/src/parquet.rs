// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::{io::Cursor, sync::Arc};

use bytes::Bytes;
use chrono::NaiveDate;
use iceberg::spec::{
    NestedField as IcebergSpecNestedField, PrimitiveType as IcebergSpecPrimitiveType,
    Type as IcebergSpecType,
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
use tidb_query_datatype::codec::{Datum, mysql::Time};

use crate::{IcebergColumnBatch, context::PackedExportContext, export::validate_columnar_shape};

/// One in-memory parquet data file payload built from one `IcebergColumnBatch`.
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

impl IcebergColumnBatch {
    /// Encode this batch into one parquet data file payload, ready for a later
    /// DFS/object-store write seam.
    pub fn encode_parquet_bytes(&self) -> Result<IcebergParquetBytes, String> {
        validate_columnar_shape(&self.columns, self.fields.len())?;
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
            let column = self
                .columns
                .get(field_idx)
                .expect("batch shape was validated before parquet writing");

            field.write_parquet_column(column, &mut column_writer)?;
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
            row_count: self.row_count(),
            bytes: Bytes::from(buffer.into_inner()),
        })
    }
}

fn field_primitive_type(
    field: &IcebergSpecNestedField,
) -> Result<&IcebergSpecPrimitiveType, String> {
    match field.field_type.as_ref() {
        IcebergSpecType::Primitive(primitive) => Ok(primitive),
        other => Err(format!(
            "field {} has non-primitive Iceberg type {:?}",
            field.name, other
        )),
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
        let parquet_type = match field_primitive_type(self)? {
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
        column: &[Datum],
        column_writer: &mut SerializedColumnWriter<'_>,
    ) -> Result<(), String>;

    fn write_long_parquet_column(
        &self,
        column: &[Datum],
        column_writer: &mut SerializedColumnWriter<'_>,
    ) -> Result<(), String>;

    fn write_string_parquet_column(
        &self,
        column: &[Datum],
        column_writer: &mut SerializedColumnWriter<'_>,
    ) -> Result<(), String>;

    fn write_timestamp_parquet_column(
        &self,
        column: &[Datum],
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
        column: &[Datum],
        column_writer: &mut SerializedColumnWriter<'_>,
    ) -> Result<(), String> {
        match field_primitive_type(self)? {
            IcebergSpecPrimitiveType::Long => self.write_long_parquet_column(column, column_writer),
            IcebergSpecPrimitiveType::String => {
                self.write_string_parquet_column(column, column_writer)
            }
            IcebergSpecPrimitiveType::Timestamp => {
                self.write_timestamp_parquet_column(column, column_writer)
            }
            other => Err(format!(
                "parquet encoding does not support Iceberg field {} type {:?}",
                self.name, other
            )),
        }
    }

    fn write_long_parquet_column(
        &self,
        column: &[Datum],
        column_writer: &mut SerializedColumnWriter<'_>,
    ) -> Result<(), String> {
        let (values, def_levels) = ParquetColumnValues::new(self, column).long()?;
        let written = column_writer
            .typed::<Int64Type>()
            .write_batch(&values, def_levels.as_deref(), None)
            .map_err(|e| format!("failed to write parquet long column {}: {e}", self.name))?;
        self.ensure_parquet_values_written(written, values.len(), "long")
    }

    fn write_string_parquet_column(
        &self,
        column: &[Datum],
        column_writer: &mut SerializedColumnWriter<'_>,
    ) -> Result<(), String> {
        let (values, def_levels) = ParquetColumnValues::new(self, column).string()?;
        let written = column_writer
            .typed::<ByteArrayType>()
            .write_batch(&values, def_levels.as_deref(), None)
            .map_err(|e| format!("failed to write parquet string column {}: {e}", self.name))?;
        self.ensure_parquet_values_written(written, values.len(), "string")
    }

    fn write_timestamp_parquet_column(
        &self,
        column: &[Datum],
        column_writer: &mut SerializedColumnWriter<'_>,
    ) -> Result<(), String> {
        let (values, def_levels) = ParquetColumnValues::new(self, column).timestamp()?;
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
    column: &'a [Datum],
}

impl<'a> ParquetColumnValues<'a> {
    fn new(field: &'a IcebergSpecNestedField, column: &'a [Datum]) -> Self {
        Self { field, column }
    }

    fn long(&self) -> Result<(Vec<i64>, Option<Vec<i16>>), String> {
        let mut values = Vec::with_capacity(self.column.len());
        let mut def_levels = (!self.field.required).then(|| Vec::with_capacity(self.column.len()));
        for (row_idx, value) in self.column.iter().enumerate() {
            match value {
                Datum::I64(value) => self.push_present(&mut def_levels, &mut values, *value),
                Datum::U64(value) => {
                    let value = i64::try_from(*value).map_err(|e| {
                        format!(
                            "row {row_idx} column {} expected i64-compatible integer for parquet encoding: {e}",
                            self.field.name
                        )
                    })?;
                    self.push_present(&mut def_levels, &mut values, value);
                }
                Datum::Null => self.push_null_or_reject(row_idx, &mut def_levels)?,
                other => {
                    return Err(format!(
                        "row {row_idx} column {} expected integer datum for parquet encoding, got {other:?}",
                        self.field.name
                    ));
                }
            }
        }
        Ok((values, def_levels))
    }

    fn string(&self) -> Result<(Vec<ByteArray>, Option<Vec<i16>>), String> {
        let mut values = Vec::with_capacity(self.column.len());
        let mut def_levels = (!self.field.required).then(|| Vec::with_capacity(self.column.len()));
        for (row_idx, value) in self.column.iter().enumerate() {
            match value {
                Datum::Bytes(value) => {
                    let value = String::from_utf8_lossy(value);
                    self.push_present(
                        &mut def_levels,
                        &mut values,
                        ByteArray::from(value.as_ref()),
                    );
                }
                Datum::Dec(value) => {
                    self.push_present(
                        &mut def_levels,
                        &mut values,
                        ByteArray::from(value.to_string().as_str()),
                    );
                }
                Datum::Null => self.push_null_or_reject(row_idx, &mut def_levels)?,
                other => {
                    return Err(format!(
                        "row {row_idx} column {} expected string-compatible datum for parquet encoding, got {other:?}",
                        self.field.name
                    ));
                }
            }
        }
        Ok((values, def_levels))
    }

    fn timestamp(&self) -> Result<(Vec<i64>, Option<Vec<i16>>), String> {
        let mut values = Vec::with_capacity(self.column.len());
        let mut def_levels = (!self.field.required).then(|| Vec::with_capacity(self.column.len()));
        for (row_idx, value) in self.column.iter().enumerate() {
            match value {
                Datum::Time(value) => {
                    let value = self.datetime_micros(*value)?;
                    self.push_present(&mut def_levels, &mut values, value);
                }
                Datum::Null => self.push_null_or_reject(row_idx, &mut def_levels)?,
                other => {
                    return Err(format!(
                        "row {row_idx} column {} expected datetime datum for parquet encoding, got {other:?}",
                        self.field.name
                    ));
                }
            }
        }
        Ok((values, def_levels))
    }

    fn push_present<T>(&self, def_levels: &mut Option<Vec<i16>>, values: &mut Vec<T>, value: T) {
        values.push(value);
        if let Some(def_levels) = def_levels.as_mut() {
            def_levels.push(1);
        }
    }

    fn push_null_or_reject(
        &self,
        row_idx: usize,
        def_levels: &mut Option<Vec<i16>>,
    ) -> Result<(), String> {
        if self.field.required {
            return self.required_null_error(row_idx);
        }
        def_levels
            .as_mut()
            .expect("optional column has def levels")
            .push(0);
        Ok(())
    }

    fn datetime_micros(&self, value: Time) -> Result<i64, String> {
        NaiveDate::from_ymd_opt(value.year() as i32, value.month(), value.day())
            .and_then(|date| {
                date.and_hms_micro_opt(value.hour(), value.minute(), value.second(), value.micro())
            })
            .map(|datetime| datetime.and_utc().timestamp_micros())
            .ok_or_else(|| {
                format!(
                    "column {} has invalid TiDB datetime {value}",
                    self.field.name
                )
            })
    }

    fn required_null_error(&self, row_idx: usize) -> Result<(), String> {
        Err(format!(
            "row {row_idx} column {} is null but the Iceberg field is required",
            self.field.name
        ))
    }
}
