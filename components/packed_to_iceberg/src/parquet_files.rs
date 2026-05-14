// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

#[cfg(test)]
use std::time::{Duration, Instant};
use std::{io::Cursor, sync::Arc};

use bytes::Bytes;
use parquet::{
    basic::Compression as ParquetCompression,
    data_type::{
        BoolType, ByteArrayType, DataType as ParquetDataType, DoubleType, FixedLenByteArrayType,
        FloatType, Int32Type, Int64Type,
    },
    file::{
        properties::WriterProperties,
        writer::{SerializedColumnWriter, SerializedFileWriter},
    },
    schema::types::Type as ParquetSchemaType,
};

use crate::{
    ErrorKind, IcebergColumn, IcebergColumnBatch, ParquetPhysicalType, Result, ResultContext,
    context::PackedExportContext, export::validate_columnar_shape, type_codec::iceberg_to_parquet,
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
        let schema = parquet_schema(self)?;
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

            write_column(&mut column_writer, column)?;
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
        let schema = parquet_schema(self)?;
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

            write_column_with_profile(&mut column_writer, column, profile)?;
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

impl PackedExportContext {
    pub(crate) async fn write_parquet_object(
        &mut self,
        parquet: &IcebergParquetBytes,
        object_key: String,
    ) -> Result<IcebergDataFileFacts> {
        self.io().write_parquet_object(parquet, object_key).await
    }
}

fn parquet_schema(batch: &IcebergColumnBatch) -> Result<Arc<ParquetSchemaType>> {
    iceberg_to_parquet::parquet_schema(&batch.to_iceberg_schema()?)
}

fn write_column(writer: &mut SerializedColumnWriter<'_>, column: &IcebergColumn) -> Result<()> {
    let iceberg_type = iceberg_to_parquet::primitive_type(&column.field)?;
    match iceberg_to_parquet::physical_type(iceberg_type) {
        Some(ParquetPhysicalType::Bool) => write_column_as::<BoolType>(writer, column),
        Some(ParquetPhysicalType::Int32) => write_column_as::<Int32Type>(writer, column),
        Some(ParquetPhysicalType::Int64) => write_column_as::<Int64Type>(writer, column),
        Some(ParquetPhysicalType::Float) => write_column_as::<FloatType>(writer, column),
        Some(ParquetPhysicalType::Double) => write_column_as::<DoubleType>(writer, column),
        Some(ParquetPhysicalType::ByteArray) => write_column_as::<ByteArrayType>(writer, column),
        Some(ParquetPhysicalType::FixedLenByteArray) => {
            write_column_as::<FixedLenByteArrayType>(writer, column)
        }
        None => Err(iceberg_to_parquet::unsupported_iceberg_primitive(
            column,
            iceberg_type,
        )),
    }
}

fn write_column_as<T: ParquetDataType>(
    writer: &mut SerializedColumnWriter<'_>,
    column: &IcebergColumn,
) -> Result<()>
where
    for<'a> iceberg_to_parquet::ParquetVals<T>: TryFrom<&'a IcebergColumn, Error = crate::Error>,
{
    let values = iceberg_to_parquet::ParquetVals::<T>::try_from(column)?;
    write_physical_column::<T>(writer, column, values)
}

#[cfg(test)]
fn write_column_with_profile(
    writer: &mut SerializedColumnWriter<'_>,
    column: &IcebergColumn,
    profile: &mut PlaygroundParquetEncodeProfile,
) -> Result<()> {
    let iceberg_type = iceberg_to_parquet::primitive_type(&column.field)?;
    match iceberg_to_parquet::physical_type(iceberg_type) {
        Some(ParquetPhysicalType::Bool) => {
            write_column_as_with_profile::<BoolType>(writer, column, profile)
        }
        Some(ParquetPhysicalType::Int32) => {
            write_column_as_with_profile::<Int32Type>(writer, column, profile)
        }
        Some(ParquetPhysicalType::Int64) => {
            write_column_as_with_profile::<Int64Type>(writer, column, profile)
        }
        Some(ParquetPhysicalType::Float) => {
            write_column_as_with_profile::<FloatType>(writer, column, profile)
        }
        Some(ParquetPhysicalType::Double) => {
            write_column_as_with_profile::<DoubleType>(writer, column, profile)
        }
        Some(ParquetPhysicalType::ByteArray) => {
            write_column_as_with_profile::<ByteArrayType>(writer, column, profile)
        }
        Some(ParquetPhysicalType::FixedLenByteArray) => {
            write_column_as_with_profile::<FixedLenByteArrayType>(writer, column, profile)
        }
        None => Err(iceberg_to_parquet::unsupported_iceberg_primitive(
            column,
            iceberg_type,
        )),
    }
}

#[cfg(test)]
fn write_column_as_with_profile<T: ParquetDataType>(
    writer: &mut SerializedColumnWriter<'_>,
    column: &IcebergColumn,
    profile: &mut PlaygroundParquetEncodeProfile,
) -> Result<()>
where
    for<'a> iceberg_to_parquet::ParquetVals<T>: TryFrom<&'a IcebergColumn, Error = crate::Error>,
{
    let convert_started = Instant::now();
    let values = iceberg_to_parquet::ParquetVals::<T>::try_from(column)?;
    profile.datum_conversion_elapsed += convert_started.elapsed();

    let write_started = Instant::now();
    write_physical_column::<T>(writer, column, values)?;
    profile.column_write_elapsed += write_started.elapsed();
    Ok(())
}

fn write_physical_column<T: ParquetDataType>(
    writer: &mut SerializedColumnWriter<'_>,
    column: &IcebergColumn,
    values: iceberg_to_parquet::ParquetVals<T>,
) -> Result<()> {
    let written = writer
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

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use ::parquet::{
        data_type::ByteArray,
        file::reader::{FileReader, SerializedFileReader},
        record::{Field, RowAccessor},
    };
    use chrono::NaiveDate;
    use engine_traits::GetObjectOptions;
    use iceberg::spec::PrimitiveType as IcebergSpecPrimitiveType;
    use kvengine::dfs::Dfs;
    use tidb_query_datatype::{
        codec::{
            Datum,
            mysql::{Duration as MysqlDuration, Res as DecimalRes},
        },
        expr::EvalContext,
    };

    use super::*;
    use crate::{ParquetDatumExpectation, ParquetTypeConversionError, TidbDatumType, test_util::*};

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
                    test_iceberg_field(4, "elapsed", false, IcebergSpecPrimitiveType::Long),
                    vec![Datum::Dur(duration)],
                ),
                test_iceberg_column(
                    test_iceberg_field(5, "active", false, IcebergSpecPrimitiveType::Boolean),
                    vec![Datum::U64(1)],
                ),
                test_iceberg_column(
                    test_iceberg_field(
                        6,
                        "tax",
                        false,
                        IcebergSpecPrimitiveType::Decimal {
                            precision: 12,
                            scale: 4,
                        },
                    ),
                    vec![Datum::Dec("-12345.6789".parse().unwrap())],
                ),
                test_iceberg_column(
                    test_iceberg_field(
                        7,
                        "big_tax",
                        false,
                        IcebergSpecPrimitiveType::Decimal {
                            precision: 20,
                            scale: 4,
                        },
                    ),
                    vec![Datum::Dec("-1234567890123456.7890".parse().unwrap())],
                ),
                test_iceberg_column(
                    test_iceberg_field(8, "payload", false, IcebergSpecPrimitiveType::Binary),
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

        let expected_big_decimal: tidb_query_datatype::codec::mysql::Decimal =
            "-1234567890123456.7890".parse().unwrap();
        let DecimalRes::Ok(expected_big_decimal_unscaled) =
            expected_big_decimal.to_unscaled_u128(4)
        else {
            panic!("fixture decimal should produce unscaled integer");
        };
        let expected_big_decimal_unscaled = i128::try_from(expected_big_decimal_unscaled).unwrap();
        let expected_big_decimal_unscaled = if expected_big_decimal.is_negative() {
            -expected_big_decimal_unscaled
        } else {
            expected_big_decimal_unscaled
        };
        let expected_big_decimal = expected_big_decimal_unscaled.to_be_bytes();
        let expected_big_decimal =
            ByteArray::from(expected_big_decimal[expected_big_decimal.len() - 9..].to_vec());

        assert_eq!(row.get_float(0).unwrap(), 1.5);
        assert_eq!(row.get_double(1).unwrap(), 2.25);
        assert!(matches!(
            row.get_column_iter().nth(2).unwrap().1,
            Field::Date(days) if *days == expected_days
        ));
        assert_eq!(row.get_long(3).unwrap(), duration.to_nanos(),);
        assert!(row.get_bool(4).unwrap());
        assert_eq!(
            row.get_decimal(5).unwrap(),
            &::parquet::data_type::Decimal::from_i64(-123456789, 12, 4)
        );
        assert_eq!(
            row.get_decimal(6).unwrap(),
            &::parquet::data_type::Decimal::from_bytes(expected_big_decimal, 20, 4)
        );
        assert_eq!(row.get_bytes(7).unwrap().data(), &[0, 159, 146]);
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
