// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

#[cfg(test)]
use std::time::{Duration, Instant};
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
    data_type::{
        BoolType, ByteArray, ByteArrayType, DataType as ParquetDataType, DoubleType, FloatType,
        Int32Type, Int64Type,
    },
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
    export::validate_columnar_shape, type_codec::iceberg_to_parquet,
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

/// Test-only CPU timing buckets for one in-memory Parquet encode probe.
#[cfg(test)]
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct PlaygroundParquetEncodeProfile {
    pub(crate) row_count: usize,
    pub(crate) column_count: usize,
    pub(crate) input_value_count: usize,
    pub(crate) parquet_bytes: usize,
    pub(crate) total_elapsed: Duration,
    pub(crate) schema_elapsed: Duration,
    pub(crate) writer_open_elapsed: Duration,
    pub(crate) row_group_open_elapsed: Duration,
    pub(crate) column_open_elapsed: Duration,
    pub(crate) datum_conversion_elapsed: Duration,
    pub(crate) column_write_elapsed: Duration,
    pub(crate) column_close_elapsed: Duration,
    pub(crate) row_group_finish_columns_elapsed: Duration,
    pub(crate) row_group_close_elapsed: Duration,
    pub(crate) file_finish_elapsed: Duration,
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

    #[cfg(test)]
    pub(crate) fn encode_parquet_bytes_for_playground_profile(
        &self,
        profile: &mut PlaygroundParquetEncodeProfile,
    ) -> Result<IcebergParquetBytes> {
        let total_started = Instant::now();
        validate_columnar_shape(&self.columns)?;
        profile.row_count = self.row_count();
        profile.column_count = self.columns.len();

        let schema_started = Instant::now();
        let schema = self.parquet_schema()?;
        profile.schema_elapsed += schema_started.elapsed();
        let writer_properties = Arc::new(
            WriterProperties::builder()
                .set_compression(ParquetCompression::SNAPPY)
                .build(),
        );

        let writer_started = Instant::now();
        let mut writer =
            SerializedFileWriter::new(Cursor::new(Vec::new()), schema, writer_properties)
                .with_context(format_args!(
                    "failed to create parquet writer for {}.{}",
                    self.database_name, self.table_name
                ))?;
        profile.writer_open_elapsed += writer_started.elapsed();

        let row_group_started = Instant::now();
        let mut row_group_writer = writer.next_row_group().with_context(format_args!(
            "failed to open parquet row group for {}.{}",
            self.database_name, self.table_name
        ))?;
        profile.row_group_open_elapsed += row_group_started.elapsed();

        for (field_idx, column) in self.columns.iter().enumerate() {
            let column_started = Instant::now();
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
            profile.column_open_elapsed += column_started.elapsed();
            profile.input_value_count += column.values.len();

            column_writer.write_column_for_playground_profile(column, profile)?;
            let close_started = Instant::now();
            column_writer.close().with_context(format_args!(
                "failed to close parquet column {}",
                column.field.name
            ))?;
            profile.column_close_elapsed += close_started.elapsed();
        }

        let finish_columns_started = Instant::now();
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
        profile.row_group_finish_columns_elapsed += finish_columns_started.elapsed();

        let row_group_close_started = Instant::now();
        row_group_writer.close().with_context(format_args!(
            "failed to close parquet row group for {}.{}",
            self.database_name, self.table_name
        ))?;
        profile.row_group_close_elapsed += row_group_close_started.elapsed();

        let file_finish_started = Instant::now();
        let buffer = writer.into_inner().with_context(format_args!(
            "failed to finish parquet bytes for {}.{}",
            self.database_name, self.table_name
        ))?;
        profile.file_finish_elapsed += file_finish_started.elapsed();
        let bytes = Bytes::from(buffer.into_inner());
        profile.parquet_bytes = bytes.len();
        profile.total_elapsed += total_started.elapsed();
        Ok(IcebergParquetBytes {
            row_count: self.row_count(),
            bytes,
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

fn integer_out_of_i32_range(
    column: &IcebergColumn,
    row_idx: usize,
    value: impl std::fmt::Display,
) -> crate::Error {
    ErrorKind::RawMessage(
        format_args!(
            "row {row_idx} column {} expected i32-compatible integer for parquet encoding, got value {value}",
            column.field.name
        )
        .to_string(),
    )
    .into()
}

fn datetime_micros(
    column: &IcebergColumn,
    row_idx: usize,
    value: tidb_query_datatype::codec::mysql::Time,
) -> Result<i64> {
    NaiveDate::from_ymd_opt(value.year() as i32, value.month(), value.day())
        .and_then(|date| {
            date.and_hms_micro_opt(value.hour(), value.minute(), value.second(), value.micro())
        })
        .map(|datetime| datetime.and_utc().timestamp_micros())
        .ok_or_else(|| invalid_datetime(column, row_idx, value))
}

fn date_days_since_epoch(
    column: &IcebergColumn,
    row_idx: usize,
    value: tidb_query_datatype::codec::mysql::Time,
) -> Result<i32> {
    let date = NaiveDate::from_ymd_opt(value.year() as i32, value.month(), value.day())
        .ok_or_else(|| invalid_datetime(column, row_idx, value))?;
    let epoch = NaiveDate::from_ymd_opt(1970, 1, 1).expect("valid unix epoch date");
    i32::try_from(date.signed_duration_since(epoch).num_days())
        .map_err(|_| integer_out_of_i32_range(column, row_idx, date))
}

impl PackedExportContext {
    pub(crate) async fn write_parquet_object(
        &mut self,
        parquet: &IcebergParquetBytes,
        object_key: String,
    ) -> Result<IcebergDataFileFacts> {
        self.object_writer()
            .write_parquet_object(parquet, object_key)
            .await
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

    #[cfg(test)]
    fn write_column_for_playground_profile(
        &mut self,
        column: &IcebergColumn,
        profile: &mut PlaygroundParquetEncodeProfile,
    ) -> Result<()>;

    fn write_physical_column<T: ParquetDataType>(
        &mut self,
        column: &IcebergColumn,
        values: ParquetVals<T>,
    ) -> Result<()>;
}

impl ParquetColumnWriterExt for SerializedColumnWriter<'_> {
    fn write_column(&mut self, column: &IcebergColumn) -> Result<()> {
        let iceberg_type = field_primitive_type(&column.field)?;
        match iceberg_to_parquet::physical_type(iceberg_type) {
            Some(ParquetPhysicalType::Bool) => {
                self.write_physical_column::<BoolType>(column, ParquetVals::try_from(column)?)
            }
            Some(ParquetPhysicalType::Int32) => {
                self.write_physical_column::<Int32Type>(column, ParquetVals::try_from(column)?)
            }
            Some(ParquetPhysicalType::Int64) => {
                self.write_physical_column::<Int64Type>(column, ParquetVals::try_from(column)?)
            }
            Some(ParquetPhysicalType::Float) => {
                self.write_physical_column::<FloatType>(column, ParquetVals::try_from(column)?)
            }
            Some(ParquetPhysicalType::Double) => {
                self.write_physical_column::<DoubleType>(column, ParquetVals::try_from(column)?)
            }
            Some(ParquetPhysicalType::ByteArray) => {
                self.write_physical_column::<ByteArrayType>(column, ParquetVals::try_from(column)?)
            }
            None => Err(unsupported_iceberg_primitive(column, iceberg_type)),
        }
    }

    #[cfg(test)]
    fn write_column_for_playground_profile(
        &mut self,
        column: &IcebergColumn,
        profile: &mut PlaygroundParquetEncodeProfile,
    ) -> Result<()> {
        let iceberg_type = field_primitive_type(&column.field)?;
        match iceberg_to_parquet::physical_type(iceberg_type) {
            Some(ParquetPhysicalType::Bool) => {
                let convert_started = Instant::now();
                let values = ParquetVals::<BoolType>::try_from(column)?;
                profile.datum_conversion_elapsed += convert_started.elapsed();
                let write_started = Instant::now();
                self.write_physical_column::<BoolType>(column, values)?;
                profile.column_write_elapsed += write_started.elapsed();
                Ok(())
            }
            Some(ParquetPhysicalType::Int32) => {
                let convert_started = Instant::now();
                let values = ParquetVals::<Int32Type>::try_from(column)?;
                profile.datum_conversion_elapsed += convert_started.elapsed();
                let write_started = Instant::now();
                self.write_physical_column::<Int32Type>(column, values)?;
                profile.column_write_elapsed += write_started.elapsed();
                Ok(())
            }
            Some(ParquetPhysicalType::Int64) => {
                let convert_started = Instant::now();
                let values = ParquetVals::<Int64Type>::try_from(column)?;
                profile.datum_conversion_elapsed += convert_started.elapsed();
                let write_started = Instant::now();
                self.write_physical_column::<Int64Type>(column, values)?;
                profile.column_write_elapsed += write_started.elapsed();
                Ok(())
            }
            Some(ParquetPhysicalType::Float) => {
                let convert_started = Instant::now();
                let values = ParquetVals::<FloatType>::try_from(column)?;
                profile.datum_conversion_elapsed += convert_started.elapsed();
                let write_started = Instant::now();
                self.write_physical_column::<FloatType>(column, values)?;
                profile.column_write_elapsed += write_started.elapsed();
                Ok(())
            }
            Some(ParquetPhysicalType::Double) => {
                let convert_started = Instant::now();
                let values = ParquetVals::<DoubleType>::try_from(column)?;
                profile.datum_conversion_elapsed += convert_started.elapsed();
                let write_started = Instant::now();
                self.write_physical_column::<DoubleType>(column, values)?;
                profile.column_write_elapsed += write_started.elapsed();
                Ok(())
            }
            Some(ParquetPhysicalType::ByteArray) => {
                let convert_started = Instant::now();
                let values = ParquetVals::<ByteArrayType>::try_from(column)?;
                profile.datum_conversion_elapsed += convert_started.elapsed();
                let write_started = Instant::now();
                self.write_physical_column::<ByteArrayType>(column, values)?;
                profile.column_write_elapsed += write_started.elapsed();
                Ok(())
            }
            None => Err(unsupported_iceberg_primitive(column, iceberg_type)),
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

impl TryFrom<&IcebergColumn> for ParquetVals<BoolType> {
    type Error = crate::Error;

    fn try_from(column: &IcebergColumn) -> std::result::Result<Self, Self::Error> {
        match field_primitive_type(&column.field)? {
            IcebergSpecPrimitiveType::Boolean => {
                Self::from_column(column, "boolean", |row_idx, value| match value {
                    Datum::I64(0) | Datum::U64(0) => Ok(false),
                    Datum::I64(1) | Datum::U64(1) => Ok(true),
                    other => Err(unexpected_datum(
                        column,
                        row_idx,
                        ParquetDatumExpectation::Boolean,
                        other,
                    )),
                })
            }
            other => Err(unsupported_physical_encoding(
                column,
                ParquetPhysicalType::Bool,
                other,
            )),
        }
    }
}

impl TryFrom<&IcebergColumn> for ParquetVals<Int32Type> {
    type Error = crate::Error;

    fn try_from(column: &IcebergColumn) -> std::result::Result<Self, Self::Error> {
        match field_primitive_type(&column.field)? {
            IcebergSpecPrimitiveType::Int => {
                Self::from_column(column, "int", |row_idx, value| match value {
                    Datum::I64(value) => i32::try_from(*value)
                        .map_err(|_| integer_out_of_i32_range(column, row_idx, *value)),
                    Datum::U64(value) => i32::try_from(*value)
                        .map_err(|_| integer_out_of_i32_range(column, row_idx, *value)),
                    other => Err(unexpected_datum(
                        column,
                        row_idx,
                        ParquetDatumExpectation::Integer,
                        other,
                    )),
                })
            }
            IcebergSpecPrimitiveType::Date => {
                Self::from_column(column, "date", |row_idx, value| match value {
                    Datum::Time(value) => date_days_since_epoch(column, row_idx, *value),
                    other => Err(unexpected_datum(
                        column,
                        row_idx,
                        ParquetDatumExpectation::Date,
                        other,
                    )),
                })
            }
            other => Err(unsupported_physical_encoding(
                column,
                ParquetPhysicalType::Int32,
                other,
            )),
        }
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
            IcebergSpecPrimitiveType::Time => {
                Self::from_column(column, "time", |row_idx, value| match value {
                    Datum::Dur(value) => Ok(value.to_micros()),
                    other => Err(unexpected_datum(
                        column,
                        row_idx,
                        ParquetDatumExpectation::Datetime,
                        other,
                    )),
                })
            }
            IcebergSpecPrimitiveType::Timestamp | IcebergSpecPrimitiveType::Timestamptz => {
                Self::from_column(column, "datetime", |row_idx, value| match value {
                    Datum::Time(value) => datetime_micros(column, row_idx, *value),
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

impl TryFrom<&IcebergColumn> for ParquetVals<FloatType> {
    type Error = crate::Error;

    fn try_from(column: &IcebergColumn) -> std::result::Result<Self, Self::Error> {
        match field_primitive_type(&column.field)? {
            IcebergSpecPrimitiveType::Float => {
                Self::from_column(column, "float", |row_idx, value| match value {
                    Datum::F64(value) => Ok(*value as f32),
                    other => Err(unexpected_datum(
                        column,
                        row_idx,
                        ParquetDatumExpectation::Floating,
                        other,
                    )),
                })
            }
            other => Err(unsupported_physical_encoding(
                column,
                ParquetPhysicalType::Float,
                other,
            )),
        }
    }
}

impl TryFrom<&IcebergColumn> for ParquetVals<DoubleType> {
    type Error = crate::Error;

    fn try_from(column: &IcebergColumn) -> std::result::Result<Self, Self::Error> {
        match field_primitive_type(&column.field)? {
            IcebergSpecPrimitiveType::Double => {
                Self::from_column(column, "double", |row_idx, value| match value {
                    Datum::F64(value) => Ok(*value),
                    other => Err(unexpected_datum(
                        column,
                        row_idx,
                        ParquetDatumExpectation::Floating,
                        other,
                    )),
                })
            }
            other => Err(unsupported_physical_encoding(
                column,
                ParquetPhysicalType::Double,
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
                    Datum::I64(value) => Ok(ByteArray::from(value.to_string().as_str())),
                    Datum::U64(value) => Ok(ByteArray::from(value.to_string().as_str())),
                    Datum::F64(value) => Ok(ByteArray::from(value.to_string().as_str())),
                    Datum::Dur(value) => Ok(ByteArray::from(value.to_string().as_str())),
                    Datum::Bytes(value) => {
                        let value = String::from_utf8_lossy(value);
                        Ok(ByteArray::from(value.as_ref()))
                    }
                    Datum::Dec(value) => Ok(ByteArray::from(value.to_string().as_str())),
                    Datum::Time(value) => Ok(ByteArray::from(value.to_string().as_str())),
                    Datum::Json(value) => Ok(ByteArray::from(value.to_string().as_str())),
                    Datum::VectorFloat32(value) => Ok(ByteArray::from(value.to_string().as_str())),
                    Datum::Enum(value) => Ok(ByteArray::from(value.to_string().as_str())),
                    Datum::Set(value) => Ok(ByteArray::from(value.to_string().as_str())),
                    other => Err(unexpected_datum(
                        column,
                        row_idx,
                        ParquetDatumExpectation::StringCompatible,
                        other,
                    )),
                })
            }
            IcebergSpecPrimitiveType::Binary => {
                Self::from_column(column, "binary", |row_idx, value| match value {
                    Datum::Bytes(value) => Ok(ByteArray::from(value.as_slice())),
                    other => Err(unexpected_datum(
                        column,
                        row_idx,
                        ParquetDatumExpectation::BinaryCompatible,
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

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use ::parquet::{
        file::reader::{FileReader, SerializedFileReader},
        record::{Field, RowAccessor},
    };
    use engine_traits::GetObjectOptions;
    use iceberg::spec::PrimitiveType as IcebergSpecPrimitiveType;
    use kvengine::dfs::Dfs;
    use tidb_query_datatype::{
        codec::{Datum, mysql::Duration as MysqlDuration},
        expr::EvalContext,
    };

    use super::*;
    use crate::test_util::*;

    #[test]
    fn encode_iceberg_table_batch_as_parquet_bytes() {
        let batch = IcebergColumnBatch {
            database_name: "Analytics".to_owned(),
            table_name: "Orders".to_owned(),
            columns: vec![
                test_iceberg_column(
                    test_iceberg_field(1, "id", true, IcebergSpecPrimitiveType::Long),
                    vec![Datum::I64(7), Datum::I64(8)],
                ),
                test_iceberg_column(
                    test_iceberg_field(2, "name", false, IcebergSpecPrimitiveType::String),
                    vec![Datum::Bytes(b"alice".to_vec()), Datum::Null],
                ),
            ],
        };

        let parquet = batch.encode_parquet_bytes().unwrap();
        let reader = SerializedFileReader::new(parquet.bytes.clone()).unwrap();
        let schema_fields = reader.metadata().file_metadata().schema().get_fields();
        let mut rows = reader.get_row_iter(None).unwrap();
        let first = rows.next().unwrap().unwrap();
        let second = rows.next().unwrap().unwrap();

        assert_eq!(parquet.row_count, 2);
        assert_eq!(reader.metadata().file_metadata().num_rows(), 2);
        assert!(
            reader
                .metadata()
                .row_group(0)
                .columns()
                .iter()
                .all(|column| column.compression() == ParquetCompression::SNAPPY)
        );
        assert_eq!(schema_fields[0].get_basic_info().id(), 1);
        assert_eq!(schema_fields[1].get_basic_info().id(), 2);
        assert_eq!(first.get_long(0).unwrap(), 7);
        assert_eq!(first.get_string(1).unwrap(), "alice");
        assert!(matches!(
            second.get_column_iter().nth(1).unwrap().1,
            Field::Null
        ));
        assert!(rows.next().is_none());
    }

    #[test]
    fn encode_mapped_tidb_physical_families_as_parquet_bytes() {
        let mut ctx = EvalContext::default();
        let date =
            tidb_query_datatype::codec::mysql::Time::parse_date(&mut ctx, "2024-04-20").unwrap();
        let duration = MysqlDuration::parse(&mut ctx, "12:34:56.123456", 6).unwrap();
        let batch = IcebergColumnBatch {
            database_name: "Analytics".to_owned(),
            table_name: "Orders".to_owned(),
            columns: vec![
                test_iceberg_column(
                    test_iceberg_field(1, "score32", false, IcebergSpecPrimitiveType::Float),
                    vec![Datum::F64(1.5)],
                ),
                test_iceberg_column(
                    test_iceberg_field(2, "score64", false, IcebergSpecPrimitiveType::Double),
                    vec![Datum::F64(2.25)],
                ),
                test_iceberg_column(
                    test_iceberg_field(3, "created_on", false, IcebergSpecPrimitiveType::Date),
                    vec![Datum::Time(date)],
                ),
                test_iceberg_column(
                    test_iceberg_field(4, "elapsed", false, IcebergSpecPrimitiveType::String),
                    vec![Datum::Dur(duration)],
                ),
                test_iceberg_column(
                    test_iceberg_field(5, "payload", false, IcebergSpecPrimitiveType::Binary),
                    vec![Datum::Bytes(vec![0, 159, 146])],
                ),
            ],
        };

        let parquet = batch.encode_parquet_bytes().unwrap();
        let reader = SerializedFileReader::new(parquet.bytes.clone()).unwrap();
        let row = reader.get_row_iter(None).unwrap().next().unwrap().unwrap();
        let expected_days = NaiveDate::from_ymd_opt(2024, 4, 20)
            .unwrap()
            .signed_duration_since(NaiveDate::from_ymd_opt(1970, 1, 1).unwrap())
            .num_days() as i32;

        let expected_duration = duration.to_string();

        assert_eq!(row.get_float(0).unwrap(), 1.5);
        assert_eq!(row.get_double(1).unwrap(), 2.25);
        assert!(matches!(
            row.get_column_iter().nth(2).unwrap().1,
            Field::Date(days) if *days == expected_days
        ));
        assert_eq!(
            row.get_string(3).unwrap().as_str(),
            expected_duration.as_str()
        );
        assert_eq!(row.get_bytes(4).unwrap().data(), &[0, 159, 146]);
    }

    #[test]
    fn parquet_encoding_reports_structured_datum_type_mismatch() {
        let batch = IcebergColumnBatch {
            database_name: "Analytics".to_owned(),
            table_name: "Orders".to_owned(),
            columns: vec![test_iceberg_column(
                test_iceberg_field(1, "id", true, IcebergSpecPrimitiveType::Long),
                vec![Datum::Bytes(b"not an integer".to_vec())],
            )],
        };

        let err = batch.encode_parquet_bytes().unwrap_err();

        match err.kind() {
            ErrorKind::ParquetTypeConversion(ParquetTypeConversionError::UnexpectedDatum {
                row_idx,
                column_name,
                expected,
                actual,
            }) => {
                assert_eq!(*row_idx, 0);
                assert_eq!(column_name, "id");
                assert_eq!(*expected, ParquetDatumExpectation::Integer);
                assert_eq!(*actual, TidbDatumType::Bytes);
            }
            other => panic!("expected structured parquet conversion error, got {other:?}"),
        }
    }

    #[test]
    fn write_iceberg_parquet_bytes_to_object_key() {
        let batch = IcebergColumnBatch {
            database_name: "Analytics".to_owned(),
            table_name: "Orders".to_owned(),
            columns: vec![
                test_iceberg_column(
                    test_iceberg_field(1, "id", true, IcebergSpecPrimitiveType::Long),
                    vec![Datum::I64(7), Datum::I64(8)],
                ),
                test_iceberg_column(
                    test_iceberg_field(2, "name", false, IcebergSpecPrimitiveType::String),
                    vec![Datum::Bytes(b"alice".to_vec()), Datum::Null],
                ),
            ],
        };
        let parquet = batch.encode_parquet_bytes().unwrap();
        let dfs = Arc::new(MockObjectDfs::new());
        let mut ctx = test_io_context(dfs.clone());
        let object_key = "tmp/packed-to-iceberg/analytics/orders.parquet".to_owned();
        let facts = block_on(ctx.write_parquet_object(&parquet, object_key.clone())).unwrap();
        let stored = block_on(dfs.get_object(
            object_key.clone(),
            object_key.clone(),
            GetObjectOptions::default(),
        ))
        .unwrap();

        assert_eq!(facts.object_key, object_key);
        assert_eq!(facts.file_size_bytes, parquet.bytes.len() as u64);
        assert_eq!(facts.row_count, parquet.row_count);
        assert_eq!(stored, parquet.bytes);
    }
}
