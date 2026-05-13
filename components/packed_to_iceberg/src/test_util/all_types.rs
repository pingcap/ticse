// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::sync::Arc;

use api_version::ApiV2;
use schema::schema::{ColumnInfo, DbInfo, TableInfo};
use tidb_query_datatype::{
    FieldTypeFlag, FieldTypeTp,
    codec::{
        Datum,
        mysql::{Duration, Enum, Json, Set, Time, VectorFloat32},
        table::{append_row_key, encode_row},
    },
    expr::EvalContext,
};
use tikv_util::buffer_vec::BufferVec;

use super::{schema_pairs, test_column, test_db, test_named_table};

/// Database name used by [`export_all_types_fixture`].
pub const EXPORT_ALL_TYPES_DB_NAME: &str = "ExportTypes";
/// Table name used by [`export_all_types_fixture`].
pub const EXPORT_ALL_TYPES_TABLE_NAME: &str = "AllTypes";
/// Stable test database ID used by [`export_all_types_fixture`].
pub const EXPORT_ALL_TYPES_DB_ID: i64 = 77_001;
/// Stable test table ID used by [`export_all_types_fixture`].
pub const EXPORT_ALL_TYPES_TABLE_ID: i64 = 77_002;

/// Schema and row KV pairs for an all-types packed-backup export fixture.
#[derive(Clone, Debug)]
pub struct ExportAllTypesFixture {
    /// Keyspace ID used to encode schema and table row keys.
    pub keyspace_id: u32,
    /// Database metadata written to TiDB schema keys.
    pub db: DbInfo,
    /// Table metadata containing one column for each generated type.
    pub table: TableInfo,
    /// Encoded table row KV pairs.
    pub rows: Vec<(Vec<u8>, Vec<u8>)>,
    /// Original row values in table column order, including handle columns.
    pub row_values: Vec<Vec<Datum>>,
}

impl ExportAllTypesFixture {
    /// Returns the schema KV pairs followed by the generated table row KV
    /// pairs.
    pub fn kv_pairs(&self) -> Vec<(Vec<u8>, Vec<u8>)> {
        let mut pairs = schema_pairs(self.keyspace_id, std::slice::from_ref(&self.db));
        pairs.extend(self.rows.clone());
        pairs
    }

    /// Returns a TiDB-compatible filter rule that selects only the fixture
    /// table.
    pub fn table_filter_rule(&self) -> String {
        format!("{}.{}", self.db.name.o, self.table.name.o)
    }
}

/// Builds a schema and data fixture covering TiDB types expected by packed
/// export.
pub fn export_all_types_fixture(keyspace_id: u32) -> ExportAllTypesFixture {
    let table = export_all_types_table();
    let db = test_db(
        EXPORT_ALL_TYPES_DB_ID,
        EXPORT_ALL_TYPES_DB_NAME,
        vec![table.clone()],
    );
    let (row, row_values) = export_all_types_row(keyspace_id, table.id, 1);
    ExportAllTypesFixture {
        keyspace_id,
        db,
        table,
        rows: vec![row],
        row_values: vec![row_values],
    }
}

fn export_all_types_table() -> TableInfo {
    let mut columns = Vec::new();
    append_all_types_column(
        &mut columns,
        "id",
        FieldTypeTp::LongLong,
        (FieldTypeFlag::PRIMARY_KEY | FieldTypeFlag::NOT_NULL).bits(),
    );
    append_all_types_column(&mut columns, "c_null", FieldTypeTp::Null, 0);
    append_all_types_column(&mut columns, "c_unspecified", FieldTypeTp::Unspecified, 0);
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
    append_all_types_column(&mut columns, "c_newdate", FieldTypeTp::NewDate, 0);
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
    append_all_types_column(&mut columns, "c_bit", FieldTypeTp::Bit, 0);
    append_all_types_column(&mut columns, "c_json", FieldTypeTp::Json, 0);
    let enum_idx = append_all_types_column(&mut columns, "c_enum", FieldTypeTp::Enum, 0);
    let set_idx = append_all_types_column(&mut columns, "c_set", FieldTypeTp::Set, 0);
    append_all_types_column(&mut columns, "c_geometry", FieldTypeTp::Geometry, 0);
    append_all_types_column(&mut columns, "c_vector", FieldTypeTp::TiDbVectorFloat32, 0);

    columns[decimal_idx].field_type.flen = 12;
    columns[decimal_idx].field_type.decimal = 4;
    columns[duration_idx].field_type.decimal = 6;
    columns[binary_blob_idx].field_type.charset = "binary".to_owned();
    columns[binary_blob_idx].field_type.collate = "binary".to_owned();
    columns[enum_idx].field_type.elems = Some(vec!["red".to_owned(), "green".to_owned()]);
    columns[set_idx].field_type.elems = Some(vec!["read".to_owned(), "write".to_owned()]);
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

fn export_all_types_row(
    keyspace_id: u32,
    table_id: i64,
    handle: i64,
) -> ((Vec<u8>, Vec<u8>), Vec<Datum>) {
    let mut key = ApiV2::get_keyspace_prefix_by_id(keyspace_id);
    append_row_key(&mut key, table_id, handle).unwrap();

    let mut eval_ctx = EvalContext::default();
    let mut set_values = BufferVec::new();
    for value in ["read", "write"] {
        set_values.push(value);
    }
    let row = vec![
        Datum::Null,
        Datum::Bytes(b"unspecified-value".to_vec()),
        Datum::I64(1),
        Datum::I64(2),
        Datum::I64(3),
        Datum::I64(4),
        Datum::I64(5),
        Datum::U64(6),
        Datum::I64(2026),
        Datum::Dec("12345.6789".parse().unwrap()),
        Datum::F64(1.25),
        Datum::F64(2.5),
        Datum::Time(Time::parse_date(&mut eval_ctx, "2026-05-11").unwrap()),
        Datum::Time(Time::parse_date(&mut eval_ctx, "2026-05-12").unwrap()),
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
        Datum::U64(0b1010),
        Datum::Json(Json::from_str_val("json-value").unwrap()),
        Datum::Enum(Enum::new(b"green".to_vec(), 2)),
        Datum::Set(Set::new(Arc::new(set_values), 0b11)),
        Datum::Bytes(b"geometry-value".to_vec()),
        Datum::VectorFloat32(VectorFloat32::copy_from_f32(&[1.0, 2.0, 3.0])),
    ];
    let col_ids = (2..=row.len() as i64 + 1).collect::<Vec<_>>();
    let row_values = std::iter::once(Datum::I64(handle))
        .chain(row.iter().cloned())
        .collect();
    let value = encode_row(&mut eval_ctx, row, &col_ids).unwrap();
    ((key, value), row_values)
}
