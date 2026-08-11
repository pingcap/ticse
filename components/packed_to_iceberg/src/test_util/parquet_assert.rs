// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::sync::Arc;

use ::parquet::{
    data_type::{ByteArray, Decimal as ParquetDecimal},
    file::reader::{FileReader, SerializedFileReader},
    record::Field as ParquetRecordField,
};
use bytes::Bytes;
use chrono::NaiveDate;
use iceberg::spec::{
    DataFileFormat as IcebergSpecDataFileFormat, ListType as IcebergSpecListType,
    Manifest as IcebergSpecManifest, ManifestStatus as IcebergSpecManifestStatus,
    NestedField as IcebergSpecNestedField, PrimitiveType as IcebergSpecPrimitiveType,
    TableMetadata as IcebergSpecTableMetadata, Type as IcebergSpecType,
};
use kvengine::dfs::Dfs;
use schema::schema::{ColumnInfo, TableInfo, convert_column_infos_to_tipb};
use tidb_query_datatype::{
    FieldTypeAccessor, FieldTypeFlag, FieldTypeTp, UNSPECIFIED_LENGTH,
    codec::{
        Datum,
        convert::ToStringValue,
        mysql::{Res as DecimalRes, Time},
    },
};

use super::{TestDfsObjectExt, TestIcebergMetadataExt};

/// Assert that a published Iceberg table's Parquet files contain exactly the
/// original row-based values.
///
/// The comparison walks Iceberg metadata and manifests to discover Parquet data
/// files, reads their rows, and derives expected Parquet fields directly from
/// `expected_rows` plus TiDB table column metadata. It intentionally does not
/// use packed export schema helpers for the expected side.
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
    assert_parquet_rows_match(&expected_columns, &actual_rows, expected_rows);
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

fn iceberg_primitive_type(column: &ColumnInfo) -> IcebergSpecPrimitiveType {
    let tipb_column = tipb_column(column);
    match tipb_column.tp() {
        FieldTypeTp::Tiny | FieldTypeTp::Short => IcebergSpecPrimitiveType::Int,
        FieldTypeTp::Int24 | FieldTypeTp::Long if tipb_column.is_unsigned() => {
            IcebergSpecPrimitiveType::Long
        }
        FieldTypeTp::Int24 | FieldTypeTp::Long => IcebergSpecPrimitiveType::Int,
        FieldTypeTp::LongLong if tipb_column.is_unsigned() => IcebergSpecPrimitiveType::Decimal {
            precision: 20,
            scale: 0,
        },
        FieldTypeTp::LongLong => IcebergSpecPrimitiveType::Long,
        FieldTypeTp::Year => IcebergSpecPrimitiveType::Int,
        FieldTypeTp::Float => IcebergSpecPrimitiveType::Float,
        FieldTypeTp::Double => IcebergSpecPrimitiveType::Double,
        FieldTypeTp::Date | FieldTypeTp::NewDate => IcebergSpecPrimitiveType::Date,
        FieldTypeTp::DateTime => IcebergSpecPrimitiveType::Timestamp,
        FieldTypeTp::Timestamp => IcebergSpecPrimitiveType::Timestamptz,
        FieldTypeTp::Duration => IcebergSpecPrimitiveType::Long,
        FieldTypeTp::Bit => {
            let width = match tipb_column.flen() {
                UNSPECIFIED_LENGTH | 0 => 1,
                width => width,
            };
            if width == 1 {
                IcebergSpecPrimitiveType::Boolean
            } else {
                IcebergSpecPrimitiveType::Fixed(width.div_ceil(8) as u64)
            }
        }
        FieldTypeTp::NewDecimal => IcebergSpecPrimitiveType::Decimal {
            precision: u32::try_from(tipb_column.flen()).unwrap(),
            scale: u32::try_from(tipb_column.decimal()).unwrap(),
        },
        FieldTypeTp::VarChar
        | FieldTypeTp::VarString
        | FieldTypeTp::String
        | FieldTypeTp::TinyBlob
        | FieldTypeTp::MediumBlob
        | FieldTypeTp::LongBlob
        | FieldTypeTp::Blob => {
            if tipb_column.is_binary_string_like() {
                if tipb_column.tp() == FieldTypeTp::String && tipb_column.flen() > 0 {
                    IcebergSpecPrimitiveType::Fixed(u64::try_from(tipb_column.flen()).unwrap())
                } else {
                    IcebergSpecPrimitiveType::Binary
                }
            } else {
                IcebergSpecPrimitiveType::String
            }
        }
        FieldTypeTp::Enum | FieldTypeTp::Json => IcebergSpecPrimitiveType::String,
        FieldTypeTp::Geometry => IcebergSpecPrimitiveType::Binary,
        other => panic!(
            "column {} has unsupported expected Iceberg type {other:?}",
            column.name.o
        ),
    }
}

fn tipb_column(column: &ColumnInfo) -> tipb::ColumnInfo {
    let mut columns = convert_column_infos_to_tipb(std::slice::from_ref(column), false)
        .unwrap_or_else(|err| panic!("failed to convert column {} to tipb: {err}", column.name.o));
    columns
        .pop()
        .expect("one input column produces one tipb column")
}

fn iceberg_type(column: &ColumnInfo, field_id: i32) -> IcebergSpecType {
    match tipb_column(column).tp() {
        FieldTypeTp::TiDbVectorFloat32 => IcebergSpecType::List(IcebergSpecListType::new(
            Arc::new(IcebergSpecNestedField::list_element(
                field_id + 1,
                IcebergSpecType::Primitive(IcebergSpecPrimitiveType::Float),
                true,
            )),
        )),
        FieldTypeTp::Set => IcebergSpecType::List(IcebergSpecListType::new(Arc::new(
            IcebergSpecNestedField::list_element(
                field_id + 1,
                IcebergSpecType::Primitive(IcebergSpecPrimitiveType::String),
                true,
            ),
        ))),
        _ => IcebergSpecType::Primitive(iceberg_primitive_type(column)),
    }
}

fn top_level_field_ids(columns: &[ColumnInfo]) -> Vec<i32> {
    let mut next_id = 1_i32;
    columns
        .iter()
        .map(|column| {
            let field_id = next_id;
            next_id += match tipb_column(column).tp() {
                FieldTypeTp::Set | FieldTypeTp::TiDbVectorFloat32 => 2,
                _ => 1,
            };
            field_id
        })
        .collect()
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
    let field_ids = top_level_field_ids(expected_columns);
    assert_eq!(
        schema.highest_field_id(),
        i32::try_from(expected_columns.len()).unwrap()
            + i32::try_from(
                expected_columns
                    .iter()
                    .filter(|column| {
                        matches!(
                            tipb_column(column).tp(),
                            FieldTypeTp::Set | FieldTypeTp::TiDbVectorFloat32
                        )
                    })
                    .count(),
            )
            .unwrap(),
        "published iceberg schema should use fresh sequential field IDs"
    );
    for (field_id, column) in field_ids.into_iter().zip(expected_columns) {
        let field = schema
            .field_by_id(field_id)
            .unwrap_or_else(|| panic!("missing iceberg field {field_id}"));
        let expected_type = iceberg_type(column, field_id);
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
    let field_ids = top_level_field_ids(expected_columns);
    assert_eq!(parquet_fields.len(), expected_columns.len());
    for ((parquet_field, column), field_id) in
        parquet_fields.iter().zip(expected_columns).zip(field_ids)
    {
        assert_eq!(parquet_field.name(), column.name.o.as_str());
        assert_eq!(parquet_field.get_basic_info().id(), field_id);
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

fn assert_parquet_rows_match(
    expected_columns: &[ColumnInfo],
    actual_rows: &[Vec<ParquetRecordField>],
    expected_rows: &[Vec<Datum>],
) {
    assert_eq!(actual_rows.len(), expected_rows.len());
    for (row_idx, (actual_row, expected_row)) in actual_rows.iter().zip(expected_rows).enumerate() {
        assert_eq!(actual_row.len(), expected_columns.len());
        for ((actual, column), expected) in
            actual_row.iter().zip(expected_columns).zip(expected_row)
        {
            if tipb_column(column).tp() == FieldTypeTp::TiDbVectorFloat32 {
                let Datum::VectorFloat32(expected) = expected else {
                    unexpected_expected_parquet_value(column, row_idx, expected);
                };
                let ParquetRecordField::ListInternal(actual) = actual else {
                    panic!(
                        "row {row_idx} column {} expected a Parquet list, got {actual:?}",
                        column.name.o
                    );
                };
                let expected_ref = expected.as_ref();
                let expected = expected_ref.data();
                assert_eq!(actual.len(), expected.len());
                for (actual, expected) in actual.elements().iter().zip(expected) {
                    assert_eq!(actual, &ParquetRecordField::Float(*expected));
                }
            } else {
                assert_eq!(actual, &expected_parquet_field(column, row_idx, expected));
            }
        }
    }
}

fn expected_parquet_field(
    column: &ColumnInfo,
    row_idx: usize,
    value: &Datum,
) -> ParquetRecordField {
    if matches!(value, Datum::Null) {
        return ParquetRecordField::Null;
    }

    match iceberg_primitive_type(column) {
        IcebergSpecPrimitiveType::Boolean => match value {
            Datum::I64(0) | Datum::U64(0) => ParquetRecordField::Bool(false),
            Datum::I64(1) | Datum::U64(1) => ParquetRecordField::Bool(true),
            other => unexpected_expected_parquet_value(column, row_idx, other),
        },
        IcebergSpecPrimitiveType::Int => {
            let value = match value {
                Datum::I64(value) => i128::from(*value),
                Datum::U64(value) => i128::from(*value),
                other => unexpected_expected_parquet_value(column, row_idx, other),
            };
            let field_type = tipb_column(column);
            match (field_type.tp(), field_type.is_unsigned()) {
                (FieldTypeTp::Tiny, false) => {
                    ParquetRecordField::Byte(i8::try_from(value).unwrap())
                }
                (FieldTypeTp::Short, false) => {
                    ParquetRecordField::Short(i16::try_from(value).unwrap())
                }
                _ => ParquetRecordField::Int(i32::try_from(value).unwrap()),
            }
        }
        IcebergSpecPrimitiveType::Long => match value {
            Datum::I64(value) => ParquetRecordField::Long(*value),
            Datum::U64(value) => ParquetRecordField::Long(i64::try_from(*value).unwrap()),
            Datum::Dur(value) => ParquetRecordField::Long(value.to_nanos()),
            other => unexpected_expected_parquet_value(column, row_idx, other),
        },
        IcebergSpecPrimitiveType::Decimal { precision, scale } => match value {
            Datum::Dec(value) => expected_parquet_decimal(value, precision, scale),
            Datum::U64(value) => {
                expected_parquet_decimal_unscaled(i128::from(*value), precision, scale)
            }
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
        IcebergSpecPrimitiveType::Fixed(byte_width) => {
            let bytes = match value {
                Datum::I64(value) => value.to_be_bytes().to_vec(),
                Datum::U64(value) => value.to_be_bytes().to_vec(),
                Datum::Bytes(value) => value.clone(),
                other => unexpected_expected_parquet_value(column, row_idx, other),
            };
            let byte_width = usize::try_from(byte_width).unwrap();
            assert!(bytes.len() >= byte_width);
            ParquetRecordField::Bytes(ByteArray::from(bytes[bytes.len() - byte_width..].to_vec()))
        }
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
        Datum::Bytes(value) => String::from_utf8(value.clone()).unwrap(),
        Datum::Time(value) => value.to_string(),
        Datum::Json(value) => value.to_string_value(),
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
    expected_parquet_decimal_unscaled(unscaled, precision, scale)
}

fn expected_parquet_decimal_unscaled(
    unscaled: i128,
    precision: u32,
    scale: u32,
) -> ParquetRecordField {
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
    let scale = u8::try_from(scale).unwrap();
    let unscaled = match value.to_unscaled_u128(scale) {
        DecimalRes::Ok(value) => value,
        other => panic!(
            "fixture decimal value {} does not fit decimal({precision}, {scale}): {other:?}",
            value
        ),
    };
    let significant_digits = decimal_u128_digits(unscaled);
    if significant_digits > precision as usize {
        panic!(
            "fixture decimal value {} precision {significant_digits} exceeds declared precision {precision}",
            value
        );
    }
    let unscaled = i128::try_from(unscaled).unwrap();
    if value.is_negative() {
        unscaled.checked_neg().unwrap()
    } else {
        unscaled
    }
}

fn decimal_fixed_len_byte_array(unscaled: i128, precision: i32) -> ByteArray {
    let byte_len = decimal_byte_len(precision);
    let bytes = unscaled.to_be_bytes();
    ByteArray::from(bytes[bytes.len() - byte_len..].to_vec())
}

fn decimal_u128_digits(mut value: u128) -> usize {
    let mut digits = 1;
    while value >= 10 {
        value /= 10;
        digits += 1;
    }
    digits
}

fn decimal_byte_len(precision: i32) -> usize {
    (((10.0_f64.powi(precision) + 1.0).log2() + 1.0) / 8.0).ceil() as usize
}

fn column_is_required(column: &ColumnInfo) -> bool {
    (column.field_type.flag as u32 & FieldTypeFlag::NOT_NULL.bits()) != 0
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

fn unexpected_expected_parquet_value(column: &ColumnInfo, row_idx: usize, value: &Datum) -> ! {
    panic!(
        "unexpected expected parquet datum for row {} column {}: {:?}",
        row_idx, column.name.o, value
    )
}
