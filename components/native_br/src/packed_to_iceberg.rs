// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

#![cfg_attr(not(test), allow(dead_code))]

use std::sync::Arc;

use api_version::{ApiV2, KvFormat};
use collections::HashSet;
use schema::{
    KvScanner, load_schema,
    schema::{ColumnInfo, DbInfo, TableInfo, convert_column_infos_to_tipb},
};
use tidb_query_datatype::{
    FieldTypeFlag, FieldTypeTp,
    codec::{
        Datum, datum,
        table::{
            check_record_key, cut_row, decode_col_value, decode_common_handle, decode_int_handle,
            encode_row_key_prefix,
        },
    },
    expr::EvalContext,
};
use tikv_util::codec::BytesSlice;
use txn_types::TimeStamp;

/// A user-facing `database.table` selector for export.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ExportTableTarget {
    pub database: String,
    pub table: String,
}

impl ExportTableTarget {
    pub fn new(database: impl Into<String>, table: impl Into<String>) -> Self {
        Self {
            database: database.into(),
            table: table.into(),
        }
    }

    fn normalized(&self) -> (String, String) {
        (self.database.to_lowercase(), self.table.to_lowercase())
    }
}

/// A resolved export target with the concrete TiDB table metadata.
#[derive(Clone, Debug)]
pub struct ResolvedExportTable {
    pub database_id: i64,
    pub database_name: String,
    pub table_info: TableInfo,
}

/// One table's decoded rows, kept in export column order in memory.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ExportTableRows {
    pub column_names: Vec<String>,
    pub rows: Vec<Vec<Option<String>>>,
}

/// A minimal Iceberg-facing primitive type for the first in-memory batch seam.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum IcebergPrimitiveType {
    Long,
    String,
}

/// One Iceberg-facing column field derived from a TiDB table column.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct IcebergField {
    pub name: String,
    pub nullable: bool,
    pub data_type: IcebergPrimitiveType,
}

/// One typed cell in the in-memory Iceberg-facing batch.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum IcebergValue {
    Long(i64),
    String(String),
}

/// One resolved table, re-expressed as an Iceberg-facing in-memory batch.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct IcebergTableBatch {
    pub database_name: String,
    pub table_name: String,
    pub fields: Vec<IcebergField>,
    pub rows: Vec<Vec<Option<IcebergValue>>>,
}

/// Resolve user-selected tables by scanning TiDB meta inside one snapshot.
pub async fn load_resolved_export_tables(
    kv_scanner: Arc<dyn KvScanner>,
    keyspace_id: u32,
    read_ts: TimeStamp,
    targets: &[ExportTableTarget],
) -> Result<Vec<ResolvedExportTable>, String> {
    let keyspace_prefix = ApiV2::get_keyspace_prefix_by_id(keyspace_id);
    let dbs = load_schema(kv_scanner, &keyspace_prefix, read_ts).await?;
    resolve_export_tables(&dbs, targets)
}

/// Scan one resolved table's record KVs and decode them into in-memory rows.
///
/// `SnapshotKvScanner` yields ApiV2 keys with the keyspace prefix still
/// attached, so this helper strips that outer prefix before delegating each KV
/// to `ExportRowSchema`.
pub async fn scan_export_table_rows(
    kv_scanner: Arc<dyn KvScanner>,
    keyspace_id: u32,
    read_ts: TimeStamp,
    table: &ResolvedExportTable,
) -> Result<ExportTableRows, String> {
    let row_schema = ExportRowSchema::new(&table.table_info)?;
    let (start, end) = table_row_key_range(keyspace_id, table.table_info.id);
    let pairs = kv_scanner.scan(&start, &end, read_ts).await?;
    let mut rows = Vec::with_capacity(pairs.len());
    for (key, value) in pairs {
        let (_, inner_key) = ApiV2::strip_keyspace(&key)
            .map_err(|e| format!("failed to strip keyspace prefix from row key: {e}"))?;
        rows.push(row_schema.decode_record_key_value_as_strings(inner_key, &value)?);
    }
    Ok(ExportTableRows {
        column_names: row_schema
            .columns
            .iter()
            .map(|column| column.name.o.clone())
            .collect(),
        rows,
    })
}

/// Turn one resolved table plus decoded export rows into a typed in-memory
/// batch that already looks like the future Iceberg writer input.
pub fn build_iceberg_table_batch(
    table: &ResolvedExportTable,
    rows: ExportTableRows,
) -> Result<IcebergTableBatch, String> {
    let row_schema = ExportRowSchema::new(&table.table_info)?;
    let fields = row_schema
        .columns
        .iter()
        .map(iceberg_field_from_column)
        .collect::<Result<Vec<_>, _>>()?;
    let expected_column_names = fields
        .iter()
        .map(|field| field.name.clone())
        .collect::<Vec<_>>();
    if rows.column_names != expected_column_names {
        return Err(format!(
            "row columns {:?} do not match resolved table columns {:?}",
            rows.column_names, expected_column_names
        ));
    }

    let typed_rows = rows
        .rows
        .into_iter()
        .enumerate()
        .map(|(row_idx, row)| convert_iceberg_row(&fields, row_idx, row))
        .collect::<Result<Vec<_>, _>>()?;
    Ok(IcebergTableBatch {
        database_name: table.database_name.clone(),
        table_name: table.table_info.name.o.clone(),
        fields,
        rows: typed_rows,
    })
}

/// Build the half-open key range that covers one table's TiDB record keys.
///
/// The returned `start` is the table's record prefix inside the chosen
/// keyspace. The returned `end` is the next lexicographic key after that
/// prefix, so the range covers both int-handle and common-handle row keys.
pub fn table_row_key_range(keyspace_id: u32, table_id: i64) -> (Vec<u8>, Vec<u8>) {
    let mut start = ApiV2::get_keyspace_prefix_by_id(keyspace_id);
    start.extend_from_slice(&encode_row_key_prefix(table_id));
    let end = next_prefix_key(&start);
    (start, end)
}

fn next_prefix_key(key: &[u8]) -> Vec<u8> {
    let Some(last_non_ff) = key.iter().rposition(|byte| *byte != u8::MAX) else {
        return Vec::new();
    };
    let mut next = key[..last_non_ff].to_vec();
    next.push(key[last_non_ff] + 1);
    next
}

fn resolve_export_tables(
    dbs: &[DbInfo],
    targets: &[ExportTableTarget],
) -> Result<Vec<ResolvedExportTable>, String> {
    let mut seen_targets = HashSet::default();
    let mut resolved = Vec::with_capacity(targets.len());
    for target in targets {
        let normalized = target.normalized();
        if !seen_targets.insert(normalized.clone()) {
            return Err(format!(
                "duplicate export target {}.{}",
                target.database, target.table
            ));
        }

        let database = dbs
            .iter()
            .find(|db| db.name.l == normalized.0)
            .ok_or_else(|| format!("database {} not found", target.database))?;
        let table_info = database
            .tables
            .iter()
            .find(|table| table.name.l == normalized.1)
            .ok_or_else(|| format!("table {}.{} not found", target.database, target.table))?;
        resolved.push(ResolvedExportTable {
            database_id: database.id,
            database_name: database.name.o.clone(),
            table_info: table_info.clone(),
        });
    }
    Ok(resolved)
}

fn iceberg_field_from_column(column: &ColumnInfo) -> Result<IcebergField, String> {
    Ok(IcebergField {
        name: column.name.o.clone(),
        nullable: (column.field_type.flag as u32 & FieldTypeFlag::NOT_NULL.bits()) == 0,
        data_type: iceberg_primitive_type(column)?,
    })
}

fn iceberg_primitive_type(column: &ColumnInfo) -> Result<IcebergPrimitiveType, String> {
    match FieldTypeTp::from_i32(column.field_type.tp) {
        Some(
            FieldTypeTp::Tiny
            | FieldTypeTp::Short
            | FieldTypeTp::Int24
            | FieldTypeTp::Long
            | FieldTypeTp::LongLong
            | FieldTypeTp::Year,
        ) => Ok(IcebergPrimitiveType::Long),
        Some(FieldTypeTp::VarChar | FieldTypeTp::VarString | FieldTypeTp::String)
            if column.field_type.collate != "binary" =>
        {
            Ok(IcebergPrimitiveType::String)
        }
        other => Err(format!(
            "column {} type {:?} is not yet supported by the Iceberg batch seam",
            column.name.o, other
        )),
    }
}

fn convert_iceberg_row(
    fields: &[IcebergField],
    row_idx: usize,
    row: Vec<Option<String>>,
) -> Result<Vec<Option<IcebergValue>>, String> {
    if row.len() != fields.len() {
        return Err(format!(
            "row {} has {} values but schema expects {}",
            row_idx,
            row.len(),
            fields.len()
        ));
    }

    fields
        .iter()
        .zip(row)
        .map(|(field, value)| convert_iceberg_value(field, value))
        .collect()
}

fn convert_iceberg_value(
    field: &IcebergField,
    value: Option<String>,
) -> Result<Option<IcebergValue>, String> {
    let Some(value) = value else {
        return Ok(None);
    };

    match field.data_type {
        IcebergPrimitiveType::Long => value
            .parse::<i64>()
            .map(IcebergValue::Long)
            .map(Some)
            .map_err(|e| format!("column {} expected i64-compatible text: {e}", field.name)),
        IcebergPrimitiveType::String => Ok(Some(IcebergValue::String(value))),
    }
}

/// Decode TiDB record KV pairs into ordered column values for export.
#[derive(Clone)]
pub struct ExportRowSchema {
    columns: Vec<ColumnInfo>,
    tipb_columns: Vec<tipb::ColumnInfo>,
    column_id_set: HashSet<i64>,
    pk_handle_column_id: Option<i64>,
    common_handle_column_ids: Vec<i64>,
}

impl ExportRowSchema {
    pub fn new(table_info: &TableInfo) -> Result<Self, String> {
        let all_columns = table_info
            .cols
            .clone()
            .ok_or_else(|| format!("table {} has no column metadata", table_info.name.o))?;
        let mut columns = all_columns.clone();
        columns.retain(|col| !col.hidden);
        columns.sort_by_key(|col| col.offset);

        let tipb_columns = convert_column_infos_to_tipb(&columns, table_info.pk_is_handle)
            .map_err(|e| {
                format!(
                    "failed to convert table {} columns to tipb: {e}",
                    table_info.name.o
                )
            })?;
        let pk_handle_column_id = if table_info.pk_is_handle {
            columns
                .iter()
                .find(|col| {
                    (col.field_type.flag as u32 & FieldTypeFlag::PRIMARY_KEY.bits())
                        == FieldTypeFlag::PRIMARY_KEY.bits()
                })
                .map(|col| col.id)
        } else {
            None
        };
        let common_handle_column_ids = if table_info.is_common_handle {
            primary_index_column_ids(table_info, &all_columns)?
        } else {
            Vec::new()
        };

        Ok(Self {
            column_id_set: columns.iter().map(|col| col.id).collect(),
            columns,
            tipb_columns,
            pk_handle_column_id,
            common_handle_column_ids,
        })
    }

    pub fn decode_record_key_value_as_strings(
        &self,
        key: &[u8],
        value: &[u8],
    ) -> Result<Vec<Option<String>>, String> {
        check_record_key(key).map_err(|e| format!("record key expected: {e}"))?;
        let row = cut_row(
            value.to_vec(),
            &self.column_id_set,
            self.tipb_columns.clone().into(),
        )
        .map_err(|e| format!("failed to cut row: {e}"))?;
        let common_handle = self.decode_common_handle_columns(key)?;
        let int_handle = if self.pk_handle_column_id.is_some() {
            Some(decode_int_handle(key).map_err(|e| format!("failed to decode int handle: {e}"))?)
        } else {
            None
        };

        let mut eval_ctx = EvalContext::default();
        let mut decoded = Vec::with_capacity(self.columns.len());
        for (column, tipb_column) in self.columns.iter().zip(self.tipb_columns.iter()) {
            let datum = if Some(column.id) == self.pk_handle_column_id {
                Some(int_handle_datum(
                    column,
                    int_handle.expect("pk handle must exist"),
                ))
            } else if let Some(datum) = common_handle.get(&column.id) {
                Some(datum.clone())
            } else if let Some(raw) = row.get(column.id) {
                let mut raw: BytesSlice<'_> = raw;
                Some(
                    decode_col_value(&mut raw, &mut eval_ctx, tipb_column)
                        .map_err(|e| format!("failed to decode column {}: {e}", column.name.o))?,
                )
            } else {
                None
            };
            decoded.push(datum.and_then(|datum| format_export_datum(column, datum)));
        }
        Ok(decoded)
    }

    fn decode_common_handle_columns(
        &self,
        key: &[u8],
    ) -> Result<std::collections::HashMap<i64, Datum>, String> {
        if self.common_handle_column_ids.is_empty() {
            return Ok(Default::default());
        }

        let mut handle = decode_common_handle(key)
            .map_err(|e| format!("failed to decode common handle: {e}"))?;
        let mut decoded = std::collections::HashMap::new();
        for column_id in &self.common_handle_column_ids {
            let tipb_column = self
                .tipb_columns
                .iter()
                .find(|col| col.get_column_id() == *column_id)
                .ok_or_else(|| {
                    format!("missing tipb column for common handle column {}", column_id)
                })?;
            let (raw, remaining) = datum::split_datum(handle, false)
                .map_err(|e| format!("failed to split common handle datum: {e}"))?;
            let mut raw: BytesSlice<'_> = raw;
            let datum = decode_col_value(&mut raw, &mut EvalContext::default(), tipb_column)
                .map_err(|e| format!("failed to decode common handle column {}: {e}", column_id))?;
            decoded.insert(*column_id, datum);
            handle = remaining;
        }
        Ok(decoded)
    }
}

fn primary_index_column_ids(
    table_info: &TableInfo,
    columns: &[ColumnInfo],
) -> Result<Vec<i64>, String> {
    let primary = table_info
        .index_info
        .as_ref()
        .and_then(|indexes| indexes.iter().find(|idx| idx.is_primary))
        .ok_or_else(|| {
            format!(
                "table {} is common handle but has no primary index",
                table_info.name.o
            )
        })?;

    primary
        .idx_cols
        .iter()
        .map(|idx_col| {
            let offset = usize::try_from(idx_col.offset)
                .map_err(|_| format!("invalid primary index offset {}", idx_col.offset))?;
            columns
                .get(offset)
                .map(|column| column.id)
                .ok_or_else(|| format!("primary index offset {} out of range", offset))
        })
        .collect()
}

fn int_handle_datum(column: &ColumnInfo, handle: i64) -> Datum {
    if (column.field_type.flag as u32 & FieldTypeFlag::UNSIGNED.bits())
        == FieldTypeFlag::UNSIGNED.bits()
    {
        Datum::U64(handle as u64)
    } else {
        Datum::I64(handle)
    }
}

fn format_export_datum(column: &ColumnInfo, datum: Datum) -> Option<String> {
    match datum {
        Datum::Null => None,
        Datum::I64(v) => Some(v.to_string()),
        Datum::U64(v) => Some(v.to_string()),
        Datum::F64(v) => Some(v.to_string()),
        Datum::Dur(v) => Some(v.to_string()),
        Datum::Dec(v) => Some(v.to_string()),
        Datum::Time(v) => Some(v.to_string()),
        Datum::Json(v) => Some(v.to_string()),
        Datum::Enum(v) => Some(v.to_string()),
        Datum::Set(v) => Some(v.to_string()),
        Datum::VectorFloat32(v) => Some(v.to_string()),
        Datum::Bytes(v) => Some(if is_textual_column(column) {
            String::from_utf8_lossy(&v).into_owned()
        } else {
            hex::encode(v)
        }),
        Datum::Min => Some("MIN".to_owned()),
        Datum::Max => Some("MAX".to_owned()),
    }
}

fn is_textual_column(column: &ColumnInfo) -> bool {
    match FieldTypeTp::from_i32(column.field_type.tp) {
        Some(
            FieldTypeTp::VarChar
            | FieldTypeTp::VarString
            | FieldTypeTp::String
            | FieldTypeTp::TinyBlob
            | FieldTypeTp::MediumBlob
            | FieldTypeTp::Blob
            | FieldTypeTp::LongBlob,
        ) => column.field_type.collate != "binary",
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use async_trait::async_trait;
    use cloud_encryption::MasterKey;
    use futures::executor::block_on;
    use kvengine::{
        ShardMeta, UserMeta, WRITE_CF, WriteBatch,
        dfs::{Dfs, InMemFs},
        table::sstable::BlockCache,
        test_engine::{ApplyTask, KEYSPACE_ID, new_test_engine_api_v2},
        txn_chunk_manager::{TxnChunkManager, TxnChunkManagerConfig, with_pool_size},
    };
    use schema::schema::{CiStr, FieldType, IndexColumn, IndexInfo, TableInfo};
    use tidb_query_datatype::codec::{
        Datum, datum,
        table::{append_common_handle_row_key, append_row_key, encode_row, encode_row_key},
    };
    use tikv_util::{
        codec::{bytes::encode_bytes, number::NumberEncoder},
        mpsc,
    };

    use super::*;
    use crate::snapshot_reader::{SnapshotKvScanner, new_default_snapshot_read_ctx};

    fn test_column(id: i64, offset: i64, name: &str, tp: FieldTypeTp, flag: u32) -> ColumnInfo {
        ColumnInfo {
            id,
            offset,
            name: CiStr {
                o: name.to_owned(),
                l: name.to_lowercase(),
            },
            field_type: FieldType {
                tp: tp as i32,
                flag: flag as i32,
                collate: "utf8mb4_bin".to_owned(),
                ..Default::default()
            },
            ..Default::default()
        }
    }

    fn test_table(columns: Vec<ColumnInfo>) -> TableInfo {
        TableInfo {
            id: 42,
            name: CiStr {
                o: "t".to_owned(),
                l: "t".to_owned(),
            },
            cols: Some(columns),
            ..Default::default()
        }
    }

    fn test_db(id: i64, name: &str, tables: Vec<TableInfo>) -> DbInfo {
        DbInfo {
            id,
            name: CiStr {
                o: name.to_owned(),
                l: name.to_lowercase(),
            },
            tables,
            state: schema::schema::STATE_PUBLIC,
            ..Default::default()
        }
    }

    fn test_named_table(id: i64, name: &str, columns: Vec<ColumnInfo>) -> TableInfo {
        TableInfo {
            id,
            name: CiStr {
                o: name.to_owned(),
                l: name.to_lowercase(),
            },
            cols: Some(columns),
            state: schema::schema::STATE_PUBLIC,
            ..Default::default()
        }
    }

    struct MockKvScanner {
        pairs: Vec<(Vec<u8>, Vec<u8>)>,
    }

    #[async_trait]
    impl KvScanner for MockKvScanner {
        async fn scan(
            &self,
            start: &[u8],
            end: &[u8],
            _start_ts: TimeStamp,
        ) -> Result<Vec<(Vec<u8>, Vec<u8>)>, String> {
            Ok(self
                .pairs
                .iter()
                .filter(|(key, _)| key.as_slice() >= start && key.as_slice() < end)
                .cloned()
                .collect())
        }
    }

    fn write_data(wb: WriteBatch, applier_tx: &mpsc::Sender<ApplyTask>) {
        let (result_tx, result_rx) = mpsc::bounded(1);
        applier_tx.send(ApplyTask::new_wb(wb, result_tx)).unwrap();
        result_rx.recv().unwrap().unwrap();
    }

    fn db_info_key(keyspace_id: u32, db_id: i64) -> Vec<u8> {
        let mut key = ApiV2::get_keyspace_prefix_by_id(keyspace_id);
        key.extend_from_slice(b"mDBs");
        key.extend_from_slice(&encode_bytes(format!("DB:{db_id}").as_bytes()));
        key
    }

    fn table_info_key(keyspace_id: u32, db_id: i64, table_id: i64) -> Vec<u8> {
        let mut key = ApiV2::get_keyspace_prefix_by_id(keyspace_id);
        key.push(b'm');
        key.extend_from_slice(&encode_bytes(format!("DB:{db_id}").as_bytes()));
        key.encode_u64(b'h' as u64).unwrap();
        key.extend_from_slice(&encode_bytes(format!("Table:{table_id}").as_bytes()));
        key
    }

    fn schema_pairs(keyspace_id: u32, dbs: &[DbInfo]) -> Vec<(Vec<u8>, Vec<u8>)> {
        let mut pairs = Vec::new();
        for db in dbs {
            pairs.push((
                db_info_key(keyspace_id, db.id),
                serde_json::to_vec(db).unwrap(),
            ));
            for table in &db.tables {
                pairs.push((
                    table_info_key(keyspace_id, db.id, table.id),
                    serde_json::to_vec(table).unwrap(),
                ));
            }
        }
        pairs
    }

    fn test_index_column(offset: isize, name: &str) -> IndexColumn {
        IndexColumn {
            name: CiStr {
                o: name.to_owned(),
                l: name.to_lowercase(),
            },
            offset,
            length: -1,
        }
    }

    fn test_primary_index(idx_cols: Vec<IndexColumn>) -> IndexInfo {
        IndexInfo {
            id: 1,
            idx_name: CiStr {
                o: "PRIMARY".to_owned(),
                l: "primary".to_owned(),
            },
            tbl_name: CiStr {
                o: "t".to_owned(),
                l: "t".to_owned(),
            },
            idx_cols,
            state: Default::default(),
            is_unique: true,
            is_primary: true,
            is_invisible: false,
            is_global: false,
            mv_index: None,
            vector_index: None,
            full_text_index: None,
        }
    }

    #[test]
    fn decode_row_reconstructs_pk_handle_column() {
        let table = TableInfo {
            pk_is_handle: true,
            ..test_table(vec![
                test_column(
                    1,
                    0,
                    "id",
                    FieldTypeTp::LongLong,
                    (FieldTypeFlag::PRIMARY_KEY | FieldTypeFlag::NOT_NULL).bits(),
                ),
                test_column(2, 1, "name", FieldTypeTp::VarChar, 0),
            ])
        };
        let schema = ExportRowSchema::new(&table).unwrap();
        let value = encode_row(
            &mut EvalContext::default(),
            vec![Datum::Bytes(b"alice".to_vec())],
            &[2],
        )
        .unwrap();
        let mut key = Vec::new();
        append_row_key(&mut key, 42, 7).unwrap();

        assert_eq!(
            schema
                .decode_record_key_value_as_strings(&key, &value)
                .unwrap(),
            vec![Some("7".to_owned()), Some("alice".to_owned())]
        );
    }

    #[test]
    fn decode_row_reconstructs_common_handle_columns() {
        let table = TableInfo {
            is_common_handle: true,
            index_info: Some(vec![test_primary_index(vec![
                test_index_column(0, "tenant"),
                test_index_column(1, "id"),
            ])]),
            ..test_table(vec![
                test_column(1, 0, "tenant", FieldTypeTp::VarChar, 0),
                test_column(2, 1, "id", FieldTypeTp::LongLong, 0),
                test_column(3, 2, "name", FieldTypeTp::VarChar, 0),
            ])
        };
        let schema = ExportRowSchema::new(&table).unwrap();
        let handle = datum::encode_key(
            &mut EvalContext::default(),
            &[Datum::Bytes(b"acme".to_vec()), Datum::I64(9)],
        )
        .unwrap();
        let value = encode_row(
            &mut EvalContext::default(),
            vec![Datum::Bytes(b"bob".to_vec())],
            &[3],
        )
        .unwrap();
        let mut key = Vec::new();
        append_common_handle_row_key(&mut key, 42, &handle).unwrap();

        assert_eq!(
            schema
                .decode_record_key_value_as_strings(&key, &value)
                .unwrap(),
            vec![
                Some("acme".to_owned()),
                Some("9".to_owned()),
                Some("bob".to_owned())
            ]
        );
    }

    #[test]
    fn playground_load_resolved_export_tables_from_tidb_meta() {
        let keyspace_id = 42;
        let dbs = vec![test_db(
            7,
            "Analytics",
            vec![test_named_table(
                19,
                "Orders",
                vec![test_column(1, 0, "id", FieldTypeTp::LongLong, 0)],
            )],
        )];
        let resolved = block_on(load_resolved_export_tables(
            Arc::new(MockKvScanner {
                pairs: schema_pairs(keyspace_id, &dbs),
            }),
            keyspace_id,
            TimeStamp::new(123),
            &[ExportTableTarget::new("analytics", "orders")],
        ))
        .unwrap();

        assert_eq!(resolved.len(), 1);
        assert_eq!(resolved[0].database_id, 7);
        assert_eq!(resolved[0].database_name, "Analytics");
        assert_eq!(resolved[0].table_info.id, 19);
        assert_eq!(resolved[0].table_info.name.o, "Orders");
    }

    #[test]
    fn playground_scan_table_row_key_range_from_snapshot() {
        let table_id = 42;
        let other_table_id = 43;
        let (engine, applier_tx) = new_test_engine_api_v2();
        let mut common_handle_row_key = ApiV2::get_keyspace_prefix_by_id(KEYSPACE_ID);
        let common_handle = datum::encode_key(
            &mut EvalContext::default(),
            &[Datum::Bytes(b"tenant-a".to_vec())],
        )
        .unwrap();
        append_common_handle_row_key(&mut common_handle_row_key, table_id, &common_handle).unwrap();
        let mut other_table_row_key = ApiV2::get_keyspace_prefix_by_id(KEYSPACE_ID);
        append_row_key(&mut other_table_row_key, other_table_id, 7).unwrap();

        let mut wb = WriteBatch::default();
        wb.reset(1);
        let user_meta = UserMeta::new(1, 1).to_array();
        wb.put(
            WRITE_CF,
            &common_handle_row_key,
            b"row-42",
            0,
            &user_meta,
            1,
        );
        wb.put(WRITE_CF, &other_table_row_key, b"row-43", 0, &user_meta, 1);
        write_data(wb, &applier_tx);

        let shard = engine.get_shard(1).unwrap();
        let meta = ShardMeta::new(1, &shard.new_snap_access().display());
        let dfs: Arc<dyn Dfs> = Arc::new(InMemFs::new());
        let txn_chunk_manager = TxnChunkManager::new(
            vec![],
            dfs.clone(),
            BlockCache::None,
            None,
            with_pool_size(1),
            TxnChunkManagerConfig::default(),
        );
        let scanner = SnapshotKvScanner::new(
            TimeStamp::new(1),
            engine.clone(),
            vec![meta],
            new_default_snapshot_read_ctx(dfs, MasterKey::new(&[7u8; 32]), txn_chunk_manager),
        );

        let mut broad_start = ApiV2::get_keyspace_prefix_by_id(KEYSPACE_ID);
        broad_start.extend_from_slice(&encode_row_key(table_id, i64::MIN));
        let broad_pairs = block_on(<SnapshotKvScanner as KvScanner>::scan(
            &scanner,
            &broad_start,
            &ApiV2::get_keyspace_end_by_id(KEYSPACE_ID),
            TimeStamp::new(1),
        ))
        .unwrap();

        let (start, end) = table_row_key_range(KEYSPACE_ID, table_id);
        let pairs = block_on(<SnapshotKvScanner as KvScanner>::scan(
            &scanner,
            &start,
            &end,
            TimeStamp::new(1),
        ))
        .unwrap();

        assert_eq!(
            broad_pairs,
            vec![
                (common_handle_row_key.clone(), b"row-42".to_vec()),
                (other_table_row_key, b"row-43".to_vec()),
            ]
        );
        assert_eq!(pairs, vec![(common_handle_row_key, b"row-42".to_vec())]);
    }

    #[test]
    fn playground_scan_export_table_rows_from_snapshot() {
        let read_ts = TimeStamp::new(1);
        let table_id = 42;
        let other_table_id = 43;
        let export_table = TableInfo {
            id: table_id,
            pk_is_handle: true,
            ..test_named_table(
                table_id,
                "Orders",
                vec![
                    test_column(
                        1,
                        0,
                        "id",
                        FieldTypeTp::LongLong,
                        (FieldTypeFlag::PRIMARY_KEY | FieldTypeFlag::NOT_NULL).bits(),
                    ),
                    test_column(2, 1, "name", FieldTypeTp::VarChar, 0),
                ],
            )
        };
        let other_table = TableInfo {
            id: other_table_id,
            pk_is_handle: true,
            ..test_named_table(
                other_table_id,
                "Payments",
                vec![
                    test_column(
                        1,
                        0,
                        "id",
                        FieldTypeTp::LongLong,
                        (FieldTypeFlag::PRIMARY_KEY | FieldTypeFlag::NOT_NULL).bits(),
                    ),
                    test_column(2, 1, "name", FieldTypeTp::VarChar, 0),
                ],
            )
        };
        let db = test_db(7, "Analytics", vec![export_table.clone(), other_table]);
        let (engine, applier_tx) = new_test_engine_api_v2();
        let mut export_row_key = ApiV2::get_keyspace_prefix_by_id(KEYSPACE_ID);
        append_row_key(&mut export_row_key, table_id, 7).unwrap();
        let export_row_value = encode_row(
            &mut EvalContext::default(),
            vec![Datum::Bytes(b"alice".to_vec())],
            &[2],
        )
        .unwrap();
        let mut other_row_key = ApiV2::get_keyspace_prefix_by_id(KEYSPACE_ID);
        append_row_key(&mut other_row_key, other_table_id, 9).unwrap();
        let other_row_value = encode_row(
            &mut EvalContext::default(),
            vec![Datum::Bytes(b"bob".to_vec())],
            &[2],
        )
        .unwrap();

        let mut wb = WriteBatch::default();
        wb.reset(1);
        let user_meta = UserMeta::new(read_ts.into_inner(), 1).to_array();
        for (key, value) in schema_pairs(KEYSPACE_ID, &[db]) {
            wb.put(WRITE_CF, &key, &value, 0, &user_meta, 1);
        }
        wb.put(
            WRITE_CF,
            &export_row_key,
            &export_row_value,
            0,
            &user_meta,
            1,
        );
        wb.put(WRITE_CF, &other_row_key, &other_row_value, 0, &user_meta, 1);
        write_data(wb, &applier_tx);

        let shard = engine.get_shard(1).unwrap();
        let meta = ShardMeta::new(1, &shard.new_snap_access().display());
        let dfs: Arc<dyn Dfs> = Arc::new(InMemFs::new());
        let txn_chunk_manager = TxnChunkManager::new(
            vec![],
            dfs.clone(),
            BlockCache::None,
            None,
            with_pool_size(1),
            TxnChunkManagerConfig::default(),
        );
        let scanner = SnapshotKvScanner::new(
            read_ts,
            engine.clone(),
            vec![meta],
            new_default_snapshot_read_ctx(dfs, MasterKey::new(&[7u8; 32]), txn_chunk_manager),
        );

        let resolved = block_on(load_resolved_export_tables(
            Arc::new(scanner.clone()),
            KEYSPACE_ID,
            read_ts,
            &[ExportTableTarget::new("analytics", "orders")],
        ))
        .unwrap();
        let rows = block_on(scan_export_table_rows(
            Arc::new(scanner),
            KEYSPACE_ID,
            read_ts,
            &resolved[0],
        ))
        .unwrap();

        assert_eq!(rows.column_names, vec!["id".to_owned(), "name".to_owned()]);
        assert_eq!(
            rows.rows,
            vec![vec![Some("7".to_owned()), Some("alice".to_owned())]],
        );
    }

    #[test]
    fn playground_build_iceberg_table_batch_from_export_rows() {
        let resolved = ResolvedExportTable {
            database_id: 7,
            database_name: "Analytics".to_owned(),
            table_info: TableInfo {
                pk_is_handle: true,
                ..test_named_table(
                    19,
                    "Orders",
                    vec![
                        test_column(
                            1,
                            0,
                            "id",
                            FieldTypeTp::LongLong,
                            (FieldTypeFlag::PRIMARY_KEY | FieldTypeFlag::NOT_NULL).bits(),
                        ),
                        test_column(2, 1, "name", FieldTypeTp::VarChar, 0),
                    ],
                )
            },
        };
        let batch = build_iceberg_table_batch(
            &resolved,
            ExportTableRows {
                column_names: vec!["id".to_owned(), "name".to_owned()],
                rows: vec![vec![Some("7".to_owned()), Some("alice".to_owned())]],
            },
        )
        .unwrap();

        assert_eq!(batch.database_name, "Analytics");
        assert_eq!(batch.table_name, "Orders");
        assert_eq!(
            batch.fields,
            vec![
                IcebergField {
                    name: "id".to_owned(),
                    nullable: false,
                    data_type: IcebergPrimitiveType::Long,
                },
                IcebergField {
                    name: "name".to_owned(),
                    nullable: true,
                    data_type: IcebergPrimitiveType::String,
                },
            ]
        );
        assert_eq!(
            batch.rows,
            vec![vec![
                Some(IcebergValue::Long(7)),
                Some(IcebergValue::String("alice".to_owned())),
            ]],
        );
    }

    #[test]
    fn build_iceberg_table_batch_rejects_reordered_columns() {
        let resolved = ResolvedExportTable {
            database_id: 7,
            database_name: "Analytics".to_owned(),
            table_info: TableInfo {
                pk_is_handle: true,
                ..test_named_table(
                    19,
                    "Orders",
                    vec![
                        test_column(1, 0, "id", FieldTypeTp::LongLong, 0),
                        test_column(2, 1, "name", FieldTypeTp::VarChar, 0),
                    ],
                )
            },
        };

        let err = build_iceberg_table_batch(
            &resolved,
            ExportTableRows {
                column_names: vec!["name".to_owned(), "id".to_owned()],
                rows: vec![vec![Some("alice".to_owned()), Some("7".to_owned())]],
            },
        )
        .unwrap_err();

        assert_eq!(
            err,
            "row columns [\"name\", \"id\"] do not match resolved table columns [\"id\", \"name\"]"
        );
    }

    #[test]
    fn resolve_export_tables_rejects_missing_table() {
        let err = resolve_export_tables(
            &[test_db(
                7,
                "Analytics",
                vec![test_named_table(
                    19,
                    "Orders",
                    vec![test_column(1, 0, "id", FieldTypeTp::LongLong, 0)],
                )],
            )],
            &[ExportTableTarget::new("analytics", "payments")],
        )
        .unwrap_err();

        assert_eq!(err, "table analytics.payments not found");
    }
}
