// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use schema::schema::{ColumnInfo, TableInfo};
use tidb_query_datatype::{
    FieldTypeFlag, FieldTypeTp,
    codec::{Datum, mysql::{Duration, Enum, Time, VectorFloat32}},
    expr::EvalContext,
};

use super::{PackedExportTestData, test_column, test_named_table};

/// Database name used by [`export_all_types_fixture`].
pub const EXPORT_ALL_TYPES_DB_NAME: &str = "ExportTypes";
/// Table name used by [`export_all_types_fixture`].
pub const EXPORT_ALL_TYPES_TABLE_NAME: &str = "AllTypes";
/// Stable test database ID used by [`export_all_types_fixture`].
pub const EXPORT_ALL_TYPES_DB_ID: i64 = 77_001;
/// Stable test table ID used by [`export_all_types_fixture`].
pub const EXPORT_ALL_TYPES_TABLE_ID: i64 = 77_002;

/// Builds a schema and data fixture covering TiDB types expected by packed
/// export.
pub fn export_all_types_fixture(keyspace_id: u32) -> PackedExportTestData {
    let table = export_all_types_table();
    let row_values = export_all_types_row_values(1);
    PackedExportTestData::new(
        keyspace_id,
        EXPORT_ALL_TYPES_DB_ID,
        EXPORT_ALL_TYPES_DB_NAME,
        table,
        row_values: vec![row_values],
    )
}

fn export_all_types_table() -> TableInfo {
    let mut columns = Vec::new();
    append_all_types_column(
        &mut columns,
        "id",
        FieldTypeTp::LongLong,
        (FieldTypeFlag::PRIMARY_KEY | FieldTypeFlag::NOT_NULL).bits(),
    );
    append_all_types_column(&mut columns, "c_tiny", FieldTypeTp::Tiny, 0);
    append_all_types_column(&mut columns, "c_short", FieldTypeTp::Short, 0);
    append_all_types_column(&mut columns, "c_int24", FieldTypeTp::Int24, 0);
    append_all_types_column(&mut columns, "c_long", FieldTypeTp::Long, 0);
    append_all_types_column(&mut columns, "c_longlong", FieldTypeTp::LongLong, 0);
    append_all_types_column(
        &mut columns,
        "c_ulonglong",
        FieldTypeTp::LongLong,
        FieldTypeFlag::UNSIGNED.bits(),
    );
    append_all_types_column(&mut columns, "c_year", FieldTypeTp::Year, 0);
    let decimal_idx =
        append_all_types_column(&mut columns, "c_decimal", FieldTypeTp::NewDecimal, 0);
    append_all_types_column(&mut columns, "c_float", FieldTypeTp::Float, 0);
    append_all_types_column(&mut columns, "c_double", FieldTypeTp::Double, 0);
    append_all_types_column(&mut columns, "c_date", FieldTypeTp::Date, 0);
    append_all_types_column(&mut columns, "c_datetime", FieldTypeTp::DateTime, 0);
    append_all_types_column(&mut columns, "c_timestamp", FieldTypeTp::Timestamp, 0);
    let duration_idx =
        append_all_types_column(&mut columns, "c_duration", FieldTypeTp::Duration, 0);
    append_all_types_column(&mut columns, "c_varchar", FieldTypeTp::VarChar, 0);
    append_all_types_column(&mut columns, "c_varstring", FieldTypeTp::VarString, 0);
    append_all_types_column(&mut columns, "c_string", FieldTypeTp::String, 0);
    append_all_types_column(&mut columns, "c_tinyblob", FieldTypeTp::TinyBlob, 0);
    append_all_types_column(&mut columns, "c_blob", FieldTypeTp::Blob, 0);
    append_all_types_column(&mut columns, "c_mediumblob", FieldTypeTp::MediumBlob, 0);
    append_all_types_column(&mut columns, "c_longblob", FieldTypeTp::LongBlob, 0);
    let binary_blob_idx =
        append_all_types_column(&mut columns, "c_binary_blob", FieldTypeTp::Blob, 0);
    let bit_idx = append_all_types_column(&mut columns, "c_bit", FieldTypeTp::Bit, 0);
    let wide_bit_idx = append_all_types_column(&mut columns, "c_wide_bit", FieldTypeTp::Bit, 0);
    let enum_idx = append_all_types_column(&mut columns, "c_enum", FieldTypeTp::Enum, 0);
    append_all_types_column(&mut columns, "c_json", FieldTypeTp::Json, 0);
    let vector_idx =
        append_all_types_column(&mut columns, "c_vector", FieldTypeTp::TiDbVectorFloat32, 0);

    columns[decimal_idx].field_type.flen = 12;
    columns[decimal_idx].field_type.decimal = 4;
    columns[duration_idx].field_type.decimal = 6;
    columns[binary_blob_idx].field_type.charset = "binary".to_owned();
    columns[binary_blob_idx].field_type.collate = "binary".to_owned();
    columns[bit_idx].field_type.flen = 1;
    columns[wide_bit_idx].field_type.flen = 8;
    columns[enum_idx].field_type.elems = Some(vec!["red".to_owned(), "green".to_owned()]);
    columns[vector_idx].field_type.flen = 3;
    TableInfo {
        pk_is_handle: true,
        max_col_id: columns.len() as i64,
        ..test_named_table(
            EXPORT_ALL_TYPES_TABLE_ID,
            EXPORT_ALL_TYPES_TABLE_NAME,
            columns,
        )
    }
}

fn append_all_types_column(
    columns: &mut Vec<ColumnInfo>,
    name: &str,
    tp: FieldTypeTp,
    flag: u32,
) -> usize {
    let id = columns.len() as i64 + 1;
    let offset = columns.len() as i64;
    columns.push(test_column(id, offset, name, tp, flag));
    columns.len() - 1
}

fn export_all_types_row_values(handle: i64) -> Vec<Datum> {
    let mut eval_ctx = EvalContext::default();
    vec![
        Datum::I64(handle),
        Datum::I64(1),
        Datum::I64(2),
        Datum::I64(3),
        Datum::I64(4),
        Datum::I64(5),
        Datum::U64(u64::MAX),
        Datum::I64(2026),
        Datum::Dec("12345.6789".parse().unwrap()),
        Datum::F64(1.25),
        Datum::F64(2.5),
        Datum::Time(Time::parse_date(&mut eval_ctx, "2026-05-11").unwrap()),
        Datum::Time(
            Time::parse_datetime(&mut eval_ctx, "2026-05-11 12:34:56.123456", 6, false).unwrap(),
        ),
        Datum::Time(
            Time::parse_timestamp(&mut eval_ctx, "2026-05-11 12:34:56.123456", 6, false).unwrap(),
        ),
        Datum::Dur(Duration::parse(&mut eval_ctx, "12:34:56.123456", 6).unwrap()),
        Datum::Bytes(b"varchar-value".to_vec()),
        Datum::Bytes(b"varstring-value".to_vec()),
        Datum::Bytes(b"string-value".to_vec()),
        Datum::Bytes(b"tinyblob-value".to_vec()),
        Datum::Bytes(b"blob-value".to_vec()),
        Datum::Bytes(b"mediumblob-value".to_vec()),
        Datum::Bytes(b"longblob-value".to_vec()),
        Datum::Bytes(vec![0, 159, 146]),
        Datum::U64(1),
        Datum::U64(0b1010),
        Datum::Enum(Enum::new(b"green".to_vec(), 2)),
        Datum::Json(r#"{"active": true, "count": 2}"#.parse().unwrap()),
        Datum::VectorFloat32(VectorFloat32::copy_from_f32(&[1.25, -2.5, 3.75])),
    ]
}
