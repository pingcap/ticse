// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use ::parquet::{
    data_type::{ByteArray, Decimal as ParquetDecimal},
    file::reader::{FileReader, SerializedFileReader},
    record::Field as ParquetRecordField,
};
use bytes::Bytes;
use chrono::NaiveDate;
use iceberg::spec::{
    DataFileFormat as IcebergSpecDataFileFormat, Manifest as IcebergSpecManifest,
    ManifestStatus as IcebergSpecManifestStatus, PrimitiveType as IcebergSpecPrimitiveType,
    TableMetadata as IcebergSpecTableMetadata, Type as IcebergSpecType,
};
use kvengine::dfs::Dfs;
use schema::schema::{ColumnInfo, TableInfo};
use tidb_query_datatype::{
    FieldTypeFlag,
    codec::{Datum, mysql::Time},
};

use super::{TestDfsObjectExt, TestIcebergMetadataExt};
use crate::type_codec::tidb_to_iceberg;

/// Assert that a published Iceberg table's Parquet files contain exactly the
/// original row-based values.
///
/// The comparison walks Iceberg metadata and manifests to discover Parquet data
/// files, reads their rows, and derives expected Parquet fields directly from
/// `expected_rows` plus TiDB table column metadata. It intentionally does not
/// build an `IcebergColumnBatch` for the expected side.
pub fn assert_exported_parquet_matches_rows(
    dfs: &dyn Dfs,
    metadata_object_key: &str,
    table: &TableInfo,
    expected_rows: &[Vec<Datum>],
) {
    let expected_columns = visible_export_columns(table);
    for row in expected_rows {
        assert_eq!(
            row.len(),
            expected_columns.len(),
            "expected row should have one value for each visible table column"
        );
    }

    let metadata_bytes = dfs.object_bytes(metadata_object_key);
    let metadata = serde_json::from_slice::<IcebergSpecTableMetadata>(&metadata_bytes).unwrap();
    assert_iceberg_metadata_schema_matches_table(&metadata, &expected_columns);

    let actual_rows = exported_parquet_rows(&metadata, dfs, &expected_columns);
    let expected_rows = expected_parquet_rows(&expected_columns, expected_rows);
    assert_eq!(
        actual_rows, expected_rows,
        "exported parquet rows for table {} do not match expected rows",
        table.name.o
    );
}

fn visible_export_columns(table: &TableInfo) -> Vec<ColumnInfo> {
    let mut columns = table
        .cols
        .clone()
        .unwrap_or_else(|| panic!("table {} has no column metadata", table.name.o));
    columns.retain(|column| !column.hidden);
    columns.sort_by_key(|column| column.offset);
    columns
}

fn exported_parquet_rows(
    metadata: &IcebergSpecTableMetadata,
    dfs: &dyn Dfs,
    expected_columns: &[ColumnInfo],
) -> Vec<Vec<ParquetRecordField>> {
    let snapshot = metadata
        .current_snapshot()
        .expect("published iceberg table should have a current snapshot");
    let manifest_list_object_key = dfs.iceberg_object_key(snapshot.manifest_list());
    let manifest_list_bytes = dfs.object_bytes(&manifest_list_object_key);
    let manifest_list = metadata.parse_manifest_list_bytes(&manifest_list_bytes);
    let mut rows = Vec::new();

    for manifest_file in manifest_list.entries() {
        let manifest_object_key = dfs.iceberg_object_key(&manifest_file.manifest_path);
        let manifest_bytes = dfs.object_bytes(&manifest_object_key);
        let manifest = IcebergSpecManifest::parse_avro(&manifest_bytes).unwrap();

        for entry in manifest.entries() {
            assert_eq!(entry.status(), IcebergSpecManifestStatus::Added);
            assert_eq!(entry.file_format(), IcebergSpecDataFileFormat::Parquet);
            let parquet_object_key = dfs.iceberg_object_key(entry.file_path());
            let parquet_bytes = dfs.object_bytes(&parquet_object_key);
            assert_eq!(entry.file_size_in_bytes(), parquet_bytes.len() as u64);

            let mut file_rows = read_parquet_rows(parquet_bytes, expected_columns);
            assert_eq!(entry.record_count(), file_rows.len() as u64);
            rows.append(&mut file_rows);
        }
    }

    rows
}

fn assert_iceberg_metadata_schema_matches_table(
    metadata: &IcebergSpecTableMetadata,
    expected_columns: &[ColumnInfo],
) {
    let schema = metadata.current_schema();
    assert_eq!(
        schema.highest_field_id(),
        expected_columns.len() as i32,
        "published iceberg schema should use fresh sequential field IDs"
    );
    for (field_idx, column) in expected_columns.iter().enumerate() {
        let field_id = fresh_field_id(field_idx);
        let field = schema
            .field_by_id(field_id)
            .unwrap_or_else(|| panic!("missing iceberg field {field_id}"));
        let expected_type =
            IcebergSpecType::Primitive(tidb_to_iceberg::iceberg_primitive_type(column).unwrap());
        assert_eq!(field.name.as_str(), column.name.o.as_str());
        assert_eq!(field.required, column_is_required(column));
        assert_eq!(field.field_type.as_ref(), &expected_type);
    }
}

fn read_parquet_rows(
    parquet_bytes: Bytes,
    expected_columns: &[ColumnInfo],
) -> Vec<Vec<ParquetRecordField>> {
    let reader = SerializedFileReader::new(parquet_bytes).unwrap();
    let parquet_fields = reader.metadata().file_metadata().schema().get_fields();
    assert_eq!(parquet_fields.len(), expected_columns.len());
    for (field_idx, (parquet_field, column)) in
        parquet_fields.iter().zip(expected_columns).enumerate()
    {
        assert_eq!(parquet_field.name(), column.name.o.as_str());
        assert_eq!(
            parquet_field.get_basic_info().id(),
            fresh_field_id(field_idx)
        );
    }

    let rows = reader
        .get_row_iter(None)
        .unwrap()
        .map(|row| {
            row.unwrap()
                .get_column_iter()
                .map(|(_, field)| field.clone())
                .collect::<Vec<_>>()
        })
        .collect::<Vec<_>>();
    assert_eq!(
        reader.metadata().file_metadata().num_rows(),
        rows.len() as i64
    );
    rows
}

fn expected_parquet_rows(
    expected_columns: &[ColumnInfo],
    expected_rows: &[Vec<Datum>],
) -> Vec<Vec<ParquetRecordField>> {
    expected_rows
        .iter()
        .enumerate()
        .map(|(row_idx, row)| {
            expected_columns
                .iter()
                .zip(row)
                .map(|(column, value)| expected_parquet_field(column, row_idx, value))
                .collect()
        })
        .collect()
}

fn expected_parquet_field(
    column: &ColumnInfo,
    row_idx: usize,
    value: &Datum,
) -> ParquetRecordField {
    if matches!(value, Datum::Null) {
        return ParquetRecordField::Null;
    }

    match tidb_to_iceberg::iceberg_primitive_type(column).unwrap() {
        IcebergSpecPrimitiveType::Boolean => match value {
            Datum::I64(0) | Datum::U64(0) => ParquetRecordField::Bool(false),
            Datum::I64(1) | Datum::U64(1) => ParquetRecordField::Bool(true),
            other => unexpected_expected_parquet_value(column, row_idx, other),
        },
        IcebergSpecPrimitiveType::Int => match value {
            Datum::I64(value) => ParquetRecordField::Int(i32::try_from(*value).unwrap()),
            Datum::U64(value) => ParquetRecordField::Int(i32::try_from(*value).unwrap()),
            other => unexpected_expected_parquet_value(column, row_idx, other),
        },
        IcebergSpecPrimitiveType::Long => match value {
            Datum::I64(value) => ParquetRecordField::Long(*value),
            Datum::U64(value) => ParquetRecordField::Long(i64::try_from(*value).unwrap()),
            Datum::Dur(value) => ParquetRecordField::Long(value.to_nanos()),
            other => unexpected_expected_parquet_value(column, row_idx, other),
        },
        IcebergSpecPrimitiveType::Decimal { precision, scale } => match value {
            Datum::Dec(value) => expected_parquet_decimal(value, precision, scale),
            other => unexpected_expected_parquet_value(column, row_idx, other),
        },
        IcebergSpecPrimitiveType::Date => match value {
            Datum::Time(value) => ParquetRecordField::Date(date_days_since_epoch(*value)),
            other => unexpected_expected_parquet_value(column, row_idx, other),
        },
        IcebergSpecPrimitiveType::Time => match value {
            Datum::Dur(value) => ParquetRecordField::Long(value.to_micros()),
            other => unexpected_expected_parquet_value(column, row_idx, other),
        },
        IcebergSpecPrimitiveType::Timestamp | IcebergSpecPrimitiveType::Timestamptz => {
            match value {
                Datum::Time(value) => ParquetRecordField::TimestampMicros(datetime_micros(*value)),
                other => unexpected_expected_parquet_value(column, row_idx, other),
            }
        }
        IcebergSpecPrimitiveType::Float => match value {
            Datum::F64(value) => ParquetRecordField::Float(*value as f32),
            other => unexpected_expected_parquet_value(column, row_idx, other),
        },
        IcebergSpecPrimitiveType::Double => match value {
            Datum::F64(value) => ParquetRecordField::Double(*value),
            other => unexpected_expected_parquet_value(column, row_idx, other),
        },
        IcebergSpecPrimitiveType::String => ParquetRecordField::Str(expected_parquet_string(value)),
        IcebergSpecPrimitiveType::Binary => match value {
            Datum::Bytes(value) => ParquetRecordField::Bytes(ByteArray::from(value.as_slice())),
            other => unexpected_expected_parquet_value(column, row_idx, other),
        },
        other => panic!(
            "unsupported expected parquet value for row {} column {} with iceberg type {:?}",
            row_idx, column.name.o, other
        ),
    }
}

fn expected_parquet_string(value: &Datum) -> String {
    match value {
        Datum::I64(value) => value.to_string(),
        Datum::U64(value) => value.to_string(),
        Datum::F64(value) => value.to_string(),
        Datum::Bytes(value) => String::from_utf8_lossy(value).into_owned(),
        Datum::Time(value) => value.to_string(),
        Datum::Json(value) => value.to_string(),
        Datum::VectorFloat32(value) => value.to_string(),
        Datum::Enum(value) => value.to_string(),
        Datum::Set(value) => value.to_string(),
        other => panic!("unexpected string-compatible parquet datum {other:?}"),
    }
}

fn expected_parquet_decimal(
    value: &tidb_query_datatype::codec::mysql::Decimal,
    precision: u32,
    scale: u32,
) -> ParquetRecordField {
    let unscaled = decimal_unscaled_i128(value, precision, scale);
    let precision = i32::try_from(precision).unwrap();
    let scale = i32::try_from(scale).unwrap();
    let decimal = if precision > 1 && precision <= 9 {
        ParquetDecimal::from_i32(i32::try_from(unscaled).unwrap(), precision, scale)
    } else if precision <= 18 {
        ParquetDecimal::from_i64(i64::try_from(unscaled).unwrap(), precision, scale)
    } else {
        ParquetDecimal::from_bytes(
            decimal_fixed_len_byte_array(unscaled, precision),
            precision,
            scale,
        )
    };
    ParquetRecordField::Decimal(decimal)
}

fn decimal_unscaled_i128(
    value: &tidb_query_datatype::codec::mysql::Decimal,
    precision: u32,
    scale: u32,
) -> i128 {
    parse_decimal_to_unscaled_i128(&value.to_string(), precision, scale).unwrap_or_else(|reason| {
        panic!(
            "fixture decimal value {} does not fit decimal({precision}, {scale}): {reason}",
            value
        )
    })
}

fn parse_decimal_to_unscaled_i128(
    text: &str,
    precision: u32,
    scale: u32,
) -> std::result::Result<i128, String> {
    let (negative, unsigned) = text
        .strip_prefix('-')
        .map_or((false, text), |unsigned| (true, unsigned));
    let (whole, fraction) = unsigned.split_once('.').unwrap_or((unsigned, ""));
    if !whole.bytes().all(|byte| byte.is_ascii_digit())
        || !fraction.bytes().all(|byte| byte.is_ascii_digit())
    {
        return Err("decimal text contains a non-digit".to_string());
    }

    let scale_len = usize::try_from(scale).map_err(|_| "scale does not fit usize".to_string())?;
    let mut scaled_fraction = fraction;
    if fraction.len() > scale_len {
        let (kept, extra) = fraction.split_at(scale_len);
        if extra.bytes().any(|byte| byte != b'0') {
            return Err(
                format_args!("fraction has more than {scale} significant digit(s)").to_string(),
            );
        }
        scaled_fraction = kept;
    }

    let mut digits = String::with_capacity(whole.len().saturating_add(scale_len));
    let whole_without_leading_zeroes = whole.trim_start_matches('0');
    if whole_without_leading_zeroes.is_empty() {
        digits.push('0');
    } else {
        digits.push_str(whole_without_leading_zeroes);
    }
    digits.push_str(scaled_fraction);
    for _ in scaled_fraction.len()..scale_len {
        digits.push('0');
    }

    let significant_digits = digits.trim_start_matches('0').len().max(1);
    if significant_digits > precision as usize {
        return Err(format_args!(
            "precision {significant_digits} exceeds declared precision {precision}"
        )
        .to_string());
    }

    let mut unscaled = 0i128;
    for digit in digits.bytes() {
        unscaled = unscaled
            .checked_mul(10)
            .and_then(|value| value.checked_add(i128::from(digit - b'0')))
            .ok_or_else(|| "unscaled decimal overflows i128".to_string())?;
    }
    if negative {
        unscaled
            .checked_neg()
            .ok_or_else(|| "unscaled decimal overflows i128".to_string())
    } else {
        Ok(unscaled)
    }
}

fn decimal_fixed_len_byte_array(unscaled: i128, precision: i32) -> ByteArray {
    let byte_len = decimal_byte_len(precision);
    let bytes = unscaled.to_be_bytes();
    ByteArray::from(bytes[bytes.len() - byte_len..].to_vec())
}

fn decimal_byte_len(precision: i32) -> usize {
    (((10.0_f64.powi(precision) + 1.0).log2() + 1.0) / 8.0).ceil() as usize
}

fn column_is_required(column: &ColumnInfo) -> bool {
    (column.field_type.flag as u32 & FieldTypeFlag::NOT_NULL.bits()) != 0
}

fn fresh_field_id(field_idx: usize) -> i32 {
    i32::try_from(field_idx + 1).unwrap()
}

fn date_days_since_epoch(value: Time) -> i32 {
    let date = NaiveDate::from_ymd_opt(value.year() as i32, value.month(), value.day())
        .expect("fixture date should be valid");
    let epoch = NaiveDate::from_ymd_opt(1970, 1, 1).expect("valid unix epoch date");
    i32::try_from(date.signed_duration_since(epoch).num_days()).unwrap()
}

fn datetime_micros(value: Time) -> i64 {
    NaiveDate::from_ymd_opt(value.year() as i32, value.month(), value.day())
        .and_then(|date| {
            date.and_hms_micro_opt(value.hour(), value.minute(), value.second(), value.micro())
        })
        .expect("fixture datetime should be valid")
        .and_utc()
        .timestamp_micros()
}

fn unexpected_expected_parquet_value(
    column: &ColumnInfo,
    row_idx: usize,
    value: &Datum,
) -> ParquetRecordField {
    panic!(
        "unexpected expected parquet datum for row {} column {}: {:?}",
        row_idx, column.name.o, value
    )
}
