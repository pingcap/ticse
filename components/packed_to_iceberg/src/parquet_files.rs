// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

#[cfg(test)]
use std::time::{Duration, Instant};

use arrow_array::RecordBatch;
use bytes::Bytes;
use parquet::{
    arrow::{ArrowWriter, arrow_writer::ArrowWriterOptions},
    basic::Compression as ParquetCompression,
    file::properties::WriterProperties,
};

use crate::{
    IcebergColumnBatch, PackedArrowBatch, Result, ResultContext,
    iceberg_files::data::record_batch_from_iceberg_columns,
};

/// One in-memory parquet data file payload built from one Arrow record batch.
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
#[allow(dead_code)]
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

impl PackedArrowBatch {
    /// Encode this Arrow batch into one parquet data file payload, ready for a
    /// later DFS/object-store write seam.
    pub(crate) fn encode_parquet_bytes(&self) -> Result<IcebergParquetBytes> {
        encode_record_batch_as_parquet_bytes(
            self.record_batch(),
            self.schema().database_name(),
            self.schema().table_name(),
        )
    }
}

impl IcebergColumnBatch {
    /// Encode this legacy Iceberg column batch through Arrow into one parquet
    /// data file payload.
    pub fn encode_parquet_bytes(&self) -> Result<IcebergParquetBytes> {
        let record_batch = record_batch_from_iceberg_columns(self)?;
        encode_record_batch_as_parquet_bytes(&record_batch, &self.database_name, &self.table_name)
    }

    #[cfg(test)]
    #[allow(dead_code)]
    pub(crate) fn encode_parquet_bytes_for_playground_profile(
        &self,
        profile: &mut PlaygroundParquetEncodeProfile,
    ) -> Result<IcebergParquetBytes> {
        let total_started = Instant::now();
        profile.row_count = self.row_count();
        profile.column_count = self.columns.len();
        profile.input_value_count = self.columns.iter().map(|column| column.values.len()).sum();

        let convert_started = Instant::now();
        let record_batch = record_batch_from_iceberg_columns(self)?;
        profile.datum_conversion_elapsed += convert_started.elapsed();

        let write_started = Instant::now();
        let parquet = encode_record_batch_as_parquet_bytes(
            &record_batch,
            &self.database_name,
            &self.table_name,
        )?;
        profile.column_write_elapsed += write_started.elapsed();
        profile.parquet_bytes = parquet.bytes.len();
        profile.total_elapsed += total_started.elapsed();
        Ok(parquet)
    }
}

fn encode_record_batch_as_parquet_bytes(
    record_batch: &RecordBatch,
    database_name: &str,
    table_name: &str,
) -> Result<IcebergParquetBytes> {
    let writer_properties = WriterProperties::builder()
        .set_compression(ParquetCompression::SNAPPY)
        .build();
    let options = ArrowWriterOptions::new()
        .with_properties(writer_properties)
        .with_schema_root("schema".to_owned())
        .with_skip_arrow_metadata(true);

    let mut writer = ArrowWriter::try_new_with_options(Vec::new(), record_batch.schema(), options)
        .with_context(format_args!(
            "failed to create Arrow parquet writer for {database_name}.{table_name}"
        ))?;
    writer.write(record_batch).with_context(format_args!(
        "failed to write Arrow record batch as parquet for {database_name}.{table_name}"
    ))?;
    let buffer = writer.into_inner().with_context(format_args!(
        "failed to finish parquet bytes for {database_name}.{table_name}"
    ))?;

    Ok(IcebergParquetBytes {
        row_count: record_batch.num_rows(),
        bytes: Bytes::from(buffer),
    })
}

#[cfg(test)]
mod tests {
    use ::parquet::{
        file::reader::{FileReader, SerializedFileReader},
        record::{Field, RowAccessor},
    };
    use chrono::NaiveDate;
    use iceberg::spec::PrimitiveType as IcebergSpecPrimitiveType;
    use tidb_query_datatype::{
        codec::{
            Datum,
            mysql::{Duration as MysqlDuration, Res as DecimalRes},
        },
        expr::EvalContext,
    };

    use super::*;
    use crate::{
        ErrorKind, ParquetDatumExpectation, ParquetTypeConversionError, TidbDatumType, test_util::*,
    };

    #[test]
    fn arrow_writer_encodes_supported_tidb_physical_families_as_parquet_bytes() {
        let mut ctx = EvalContext::default();
        let date =
            tidb_query_datatype::codec::mysql::Time::parse_date(&mut ctx, "2024-04-20").unwrap();
        let timestamp = tidb_query_datatype::codec::mysql::Time::parse_datetime(
            &mut ctx,
            "2024-04-20 13:14:15.123456",
            6,
            false,
        )
        .unwrap();
        let duration = MysqlDuration::parse(&mut ctx, "12:34:56.123456", 6).unwrap();
        let batch = IcebergColumnBatch {
            database_name: "Analytics".to_owned(),
            table_name: "Orders".to_owned(),
            columns: vec![
                test_iceberg_column(
                    test_iceberg_field(1, "id", true, IcebergSpecPrimitiveType::Long),
                    vec![Datum::I64(7)],
                ),
                test_iceberg_column(
                    test_iceberg_field(2, "name", false, IcebergSpecPrimitiveType::String),
                    vec![Datum::Bytes(b"alice".to_vec())],
                ),
                test_iceberg_column(
                    test_iceberg_field(3, "created_on", false, IcebergSpecPrimitiveType::Date),
                    vec![Datum::Time(date)],
                ),
                test_iceberg_column(
                    test_iceberg_field(4, "created_at", false, IcebergSpecPrimitiveType::Timestamp),
                    vec![Datum::Time(timestamp)],
                ),
                test_iceberg_column(
                    test_iceberg_field(5, "elapsed", false, IcebergSpecPrimitiveType::Long),
                    vec![Datum::Dur(duration)],
                ),
                test_iceberg_column(
                    test_iceberg_field(6, "active", false, IcebergSpecPrimitiveType::Boolean),
                    vec![Datum::U64(1)],
                ),
                test_iceberg_column(
                    test_iceberg_field(7, "score32", false, IcebergSpecPrimitiveType::Float),
                    vec![Datum::F64(1.5)],
                ),
                test_iceberg_column(
                    test_iceberg_field(8, "score64", false, IcebergSpecPrimitiveType::Double),
                    vec![Datum::F64(2.25)],
                ),
                test_iceberg_column(
                    test_iceberg_field(
                        9,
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
                        10,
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
                    test_iceberg_field(11, "payload", false, IcebergSpecPrimitiveType::Binary),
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
        let expected_timestamp = NaiveDate::from_ymd_opt(2024, 4, 20)
            .unwrap()
            .and_hms_micro_opt(13, 14, 15, 123456)
            .unwrap()
            .and_utc()
            .timestamp_micros();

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
        let expected_big_decimal = ::parquet::data_type::ByteArray::from(
            expected_big_decimal[expected_big_decimal.len() - 9..].to_vec(),
        );

        assert_eq!(parquet.row_count, 1);
        assert_eq!(reader.metadata().file_metadata().schema().name(), "schema");
        assert!(
            reader
                .metadata()
                .row_group(0)
                .columns()
                .iter()
                .all(|column| column.compression() == ParquetCompression::SNAPPY)
        );
        assert_eq!(row.get_long(0).unwrap(), 7);
        assert_eq!(row.get_string(1).unwrap(), "alice");
        assert!(matches!(
            row.get_column_iter().nth(2).unwrap().1,
            Field::Date(days) if *days == expected_days
        ));
        assert_eq!(row.get_timestamp_micros(3).unwrap(), expected_timestamp);
        assert_eq!(row.get_long(4).unwrap(), duration.to_nanos());
        assert!(row.get_bool(5).unwrap());
        assert_eq!(row.get_float(6).unwrap(), 1.5);
        assert_eq!(row.get_double(7).unwrap(), 2.25);
        assert_eq!(
            row.get_decimal(8).unwrap(),
            &::parquet::data_type::Decimal::from_i64(-123456789, 12, 4)
        );
        assert_eq!(
            row.get_decimal(9).unwrap(),
            &::parquet::data_type::Decimal::from_bytes(expected_big_decimal, 20, 4)
        );
        assert_eq!(row.get_bytes(10).unwrap().data(), &[0, 159, 146]);
    }

    #[test]
    fn arrow_conversion_reports_structured_datum_type_mismatch() {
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
            other => panic!("expected structured arrow conversion error, got {other:?}"),
        }
    }
}
