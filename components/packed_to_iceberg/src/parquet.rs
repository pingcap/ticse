// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::{io::Cursor, sync::Arc};

use bytes::Bytes;
use chrono::NaiveDate;
use iceberg::{
    arrow::schema_to_arrow_schema,
    spec::{
        NestedField as IcebergSpecNestedField, PrimitiveType as IcebergSpecPrimitiveType,
        Schema as IcebergSpecSchema, Type as IcebergSpecType,
    },
};
use parquet::{
    arrow::arrow_to_parquet_schema,
    basic::Compression as ParquetCompression,
    data_type::{ByteArray, ByteArrayType, DataType as ParquetDataType, Int64Type},
    file::{
        properties::WriterProperties,
        writer::{SerializedColumnWriter, SerializedFileWriter},
    },
    schema::types::Type as ParquetSchemaType,
};
use tidb_query_datatype::codec::Datum;

use crate::{
    ErrorKind, IcebergColumn, IcebergColumnBatch, ParquetDatumExpectation, ParquetPhysicalType,
    ParquetTypeConversionError, Result, ResultContext, TidbDatumType, context::PackedExportContext,
    export::validate_columnar_shape,
};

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
    pub fn encode_parquet_bytes(&self) -> Result<IcebergParquetBytes> {
        validate_columnar_shape(&self.columns)?;
        let schema = self.parquet_schema()?;
        let writer_properties = Arc::new(
            WriterProperties::builder()
                .set_compression(ParquetCompression::SNAPPY)
                .build(),
        );
        let mut writer =
            SerializedFileWriter::new(Cursor::new(Vec::new()), schema, writer_properties)
                .with_context(format_args!(
                    "failed to create parquet writer for {}.{}",
                    self.database_name, self.table_name
                ))?;
        let mut row_group_writer = writer.next_row_group().with_context(format_args!(
            "failed to open parquet row group for {}.{}",
            self.database_name, self.table_name
        ))?;

        for (field_idx, column) in self.columns.iter().enumerate() {
            let Some(mut column_writer) = row_group_writer.next_column().with_context(
                format_args!("failed to open parquet column {}", column.field.name),
            )?
            else {
                return Err(ErrorKind::RawMessage(
                    format_args!(
                        "parquet schema ended before field {} at index {}",
                        column.field.name, field_idx
                    )
                    .to_string(),
                )
                .into());
            };

            column_writer.write_column(column)?;
            column_writer.close().with_context(format_args!(
                "failed to close parquet column {}",
                column.field.name
            ))?;
        }

        if row_group_writer
            .next_column()
            .with_context("failed to finish parquet row group columns")?
            .is_some()
        {
            return Err(ErrorKind::RawMessage(
                "parquet schema has more columns than the Iceberg batch".to_string(),
            )
            .into());
        }
        row_group_writer.close().with_context(format_args!(
            "failed to close parquet row group for {}.{}",
            self.database_name, self.table_name
        ))?;

        let buffer = writer.into_inner().with_context(format_args!(
            "failed to finish parquet bytes for {}.{}",
            self.database_name, self.table_name
        ))?;
        Ok(IcebergParquetBytes {
            row_count: self.row_count(),
            bytes: Bytes::from(buffer.into_inner()),
        })
    }
}

fn field_primitive_type(field: &IcebergSpecNestedField) -> Result<&IcebergSpecPrimitiveType> {
    match field.field_type.as_ref() {
        IcebergSpecType::Primitive(primitive) => Ok(primitive),
        other => Err(ParquetTypeConversionError::NonPrimitiveIcebergField {
            field_name: field.name.clone(),
            field_type: other.clone(),
        }
        .into()),
    }
}

fn unsupported_iceberg_primitive(
    column: &IcebergColumn,
    iceberg_type: &IcebergSpecPrimitiveType,
) -> crate::Error {
    ParquetTypeConversionError::UnsupportedIcebergPrimitive {
        column_name: column.field.name.clone(),
        iceberg_type: iceberg_type.clone(),
    }
    .into()
}

fn unsupported_physical_encoding(
    column: &IcebergColumn,
    physical_type: ParquetPhysicalType,
    iceberg_type: &IcebergSpecPrimitiveType,
) -> crate::Error {
    ParquetTypeConversionError::UnsupportedPhysicalEncoding {
        column_name: column.field.name.clone(),
        physical_type,
        iceberg_type: iceberg_type.clone(),
    }
    .into()
}

fn unexpected_datum(
    column: &IcebergColumn,
    row_idx: usize,
    expected: ParquetDatumExpectation,
    actual: &Datum,
) -> crate::Error {
    ParquetTypeConversionError::UnexpectedDatum {
        row_idx,
        column_name: column.field.name.clone(),
        expected,
        actual: TidbDatumType::from(actual),
    }
    .into()
}

fn integer_out_of_range(column: &IcebergColumn, row_idx: usize, value: u64) -> crate::Error {
    ParquetTypeConversionError::IntegerOutOfRange {
        row_idx,
        column_name: column.field.name.clone(),
        value,
    }
    .into()
}

fn invalid_datetime(
    column: &IcebergColumn,
    row_idx: usize,
    value: tidb_query_datatype::codec::mysql::Time,
) -> crate::Error {
    ParquetTypeConversionError::InvalidDateTime {
        row_idx,
        column_name: column.field.name.clone(),
        year: value.year(),
        month: value.month(),
        day: value.day(),
        hour: value.hour(),
        minute: value.minute(),
        second: value.second(),
        microsecond: value.micro(),
    }
    .into()
}

impl PackedExportContext {
    pub(crate) async fn write_parquet_object(
        &mut self,
        parquet: &IcebergParquetBytes,
        object_key: String,
    ) -> Result<IcebergDataFileFacts> {
        let file_size_bytes = u64::try_from(parquet.bytes.len()).with_context(format_args!(
            "failed to report size for iceberg parquet object {object_key}"
        ))?;
        self.put_object(object_key.clone(), parquet.bytes.clone())
            .await?;
        Ok(IcebergDataFileFacts {
            object_key,
            file_size_bytes,
            row_count: parquet.row_count,
        })
    }
}

trait ParquetBatchSchemaExt {
    fn parquet_schema(&self) -> Result<Arc<ParquetSchemaType>>;
}

impl ParquetBatchSchemaExt for IcebergColumnBatch {
    fn parquet_schema(&self) -> Result<Arc<ParquetSchemaType>> {
        self.to_iceberg_schema()?.parquet_schema()
    }
}

trait ParquetSchemaExt {
    fn parquet_schema(&self) -> Result<Arc<ParquetSchemaType>>;
}

impl ParquetSchemaExt for IcebergSpecSchema {
    fn parquet_schema(&self) -> Result<Arc<ParquetSchemaType>> {
        let arrow_schema = schema_to_arrow_schema(self)
            .with_context("failed to convert Iceberg schema to Arrow schema")?;
        let parquet_schema = arrow_to_parquet_schema(&arrow_schema)
            .with_context("failed to convert Arrow schema to Parquet schema")?;
        ParquetSchemaType::group_type_builder("schema")
            .with_fields(parquet_schema.root_schema().get_fields().to_vec())
            .build()
            .map(Arc::new)
            .with_context("failed to build Parquet schema root")
    }
}

trait ParquetColumnWriterExt {
    fn write_column(&mut self, column: &IcebergColumn) -> Result<()>;

    fn write_physical_column<T: ParquetDataType>(
        &mut self,
        column: &IcebergColumn,
        values: ParquetVals<T>,
    ) -> Result<()>;
}

impl ParquetColumnWriterExt for SerializedColumnWriter<'_> {
    fn write_column(&mut self, column: &IcebergColumn) -> Result<()> {
        match field_primitive_type(&column.field)? {
            IcebergSpecPrimitiveType::Long | IcebergSpecPrimitiveType::Timestamp => {
                self.write_physical_column::<Int64Type>(column, ParquetVals::try_from(column)?)
            }
            IcebergSpecPrimitiveType::String => {
                self.write_physical_column::<ByteArrayType>(column, ParquetVals::try_from(column)?)
            }
            other => Err(unsupported_iceberg_primitive(column, other)),
        }
    }

    fn write_physical_column<T: ParquetDataType>(
        &mut self,
        column: &IcebergColumn,
        values: ParquetVals<T>,
    ) -> Result<()> {
        let written = self
            .typed::<T>()
            .write_batch(values.as_slice(), values.def_levels(), None)
            .with_context(format_args!(
                "failed to write parquet {} column {}",
                values.value_name(),
                column.field.name
            ))?;
        if written != values.len() {
            return Err(ErrorKind::RawMessage(
                format_args!(
                    "parquet writer only wrote {written} of {} {} values for column {}",
                    values.len(),
                    values.value_name(),
                    column.field.name
                )
                .to_string(),
            )
            .into());
        }
        Ok(())
    }
}

struct ParquetVals<T: ParquetDataType> {
    present_values: Box<[T::T]>,
    def_levels: Option<Box<[i16]>>,
    value_name: &'static str,
}

impl<T: ParquetDataType> ParquetVals<T> {
    fn from_column(
        column: &IcebergColumn,
        value_name: &'static str,
        mut convert_present: impl FnMut(usize, &Datum) -> Result<T::T>,
    ) -> Result<Self> {
        let mut present_values = Vec::with_capacity(column.values.len());
        let mut def_levels =
            (!column.field.required).then(|| Vec::with_capacity(column.values.len()));
        for (row_idx, value) in column.values.iter().enumerate() {
            if matches!(value, Datum::Null) {
                Self::push_null_or_reject(column, row_idx, &mut def_levels)?;
            } else {
                let value = convert_present(row_idx, value)?;
                Self::push_present(&mut def_levels, &mut present_values, value);
            }
        }
        Ok(Self {
            present_values: present_values.into_boxed_slice(),
            def_levels: def_levels.map(Vec::into_boxed_slice),
            value_name,
        })
    }

    fn as_slice(&self) -> &[T::T] {
        self.present_values.as_ref()
    }

    fn def_levels(&self) -> Option<&[i16]> {
        self.def_levels.as_deref()
    }

    fn len(&self) -> usize {
        self.present_values.len()
    }

    fn value_name(&self) -> &'static str {
        self.value_name
    }

    fn push_present(def_levels: &mut Option<Vec<i16>>, values: &mut Vec<T::T>, value: T::T) {
        values.push(value);
        if let Some(def_levels) = def_levels.as_mut() {
            def_levels.push(1);
        }
    }

    fn push_null_or_reject(
        column: &IcebergColumn,
        row_idx: usize,
        def_levels: &mut Option<Vec<i16>>,
    ) -> Result<()> {
        if column.field.required {
            return Err(ParquetTypeConversionError::RequiredFieldNull {
                row_idx,
                column_name: column.field.name.clone(),
            }
            .into());
        }
        def_levels
            .as_mut()
            .expect("optional column has def levels")
            .push(0);
        Ok(())
    }
}

impl TryFrom<&IcebergColumn> for ParquetVals<Int64Type> {
    type Error = crate::Error;

    fn try_from(column: &IcebergColumn) -> std::result::Result<Self, Self::Error> {
        match field_primitive_type(&column.field)? {
            IcebergSpecPrimitiveType::Long => {
                Self::from_column(column, "long", |row_idx, value| match value {
                    Datum::I64(value) => Ok(*value),
                    Datum::U64(value) => i64::try_from(*value)
                        .map_err(|_| integer_out_of_range(column, row_idx, *value)),
                    other => Err(unexpected_datum(
                        column,
                        row_idx,
                        ParquetDatumExpectation::Integer,
                        other,
                    )),
                })
            }
            IcebergSpecPrimitiveType::Timestamp => {
                Self::from_column(column, "datetime", |row_idx, value| match value {
                    Datum::Time(value) => {
                        NaiveDate::from_ymd_opt(value.year() as i32, value.month(), value.day())
                            .and_then(|date| {
                                date.and_hms_micro_opt(
                                    value.hour(),
                                    value.minute(),
                                    value.second(),
                                    value.micro(),
                                )
                            })
                            .map(|datetime| datetime.and_utc().timestamp_micros())
                            .ok_or_else(|| invalid_datetime(column, row_idx, *value))
                    }
                    other => Err(unexpected_datum(
                        column,
                        row_idx,
                        ParquetDatumExpectation::Datetime,
                        other,
                    )),
                })
            }
            other => Err(unsupported_physical_encoding(
                column,
                ParquetPhysicalType::Int64,
                other,
            )),
        }
    }
}

impl TryFrom<&IcebergColumn> for ParquetVals<ByteArrayType> {
    type Error = crate::Error;

    fn try_from(column: &IcebergColumn) -> std::result::Result<Self, Self::Error> {
        match field_primitive_type(&column.field)? {
            IcebergSpecPrimitiveType::String => {
                Self::from_column(column, "string", |row_idx, value| match value {
                    Datum::Bytes(value) => {
                        let value = String::from_utf8_lossy(value);
                        Ok(ByteArray::from(value.as_ref()))
                    }
                    Datum::Dec(value) => Ok(ByteArray::from(value.to_string().as_str())),
                    other => Err(unexpected_datum(
                        column,
                        row_idx,
                        ParquetDatumExpectation::StringCompatible,
                        other,
                    )),
                })
            }
            other => Err(unsupported_physical_encoding(
                column,
                ParquetPhysicalType::ByteArray,
                other,
            )),
        }
    }
}
