// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

#[cfg(test)]
use std::time::Instant;

use api_version::{ApiV2, KvFormat};
use collections::HashSet;
use iceberg::spec::NestedField as IcebergSpecNestedField;
use schema::schema::{ColumnInfo, DbInfo, TableInfo};
use tidb_query_datatype::codec::{Datum, table::encode_row_key_prefix};

#[cfg(test)]
use crate::row_schema::PlaygroundScanDecodeProfile;
use crate::{
    ErrorKind, Result, ResultContext,
    row_schema::{ExportRowDecoder, ExportRowSchema},
    type_codec::TypeCodec,
};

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

    pub(crate) fn normalized(&self) -> (String, String) {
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

impl ResolvedExportTable {
    /// Derive this table's relative object-store root under one caller-chosen
    /// warehouse/object-key prefix.
    pub fn table_object_key_under(
        &self,
        warehouse_root_object_key: impl AsRef<str>,
    ) -> Result<String> {
        let root = warehouse_root_object_key.as_ref();
        let database = self.database_name.to_lowercase();
        let table = self.table_info.name.o.to_lowercase();
        if root.is_empty() {
            return Err(ErrorKind::RawMessage(
                "cannot derive child object key under empty root".to_string(),
            )
            .into());
        }
        if root.starts_with('/') || root.ends_with('/') {
            return Err(ErrorKind::RawMessage(
                format_args!("cannot derive child object key from non-relative root {root}")
                    .to_string(),
            )
            .into());
        }
        if root
            .split('/')
            .chain([database.as_str(), table.as_str()])
            .any(|segment| segment.is_empty())
        {
            return Err(ErrorKind::RawMessage(
                format_args!("cannot derive child object key from non-normalized root {root}")
                    .to_string(),
            )
            .into());
        }
        Ok(format!("{root}/{database}/{table}"))
    }

    /// Turn decoded columns for this resolved table into the typed in-memory
    /// Iceberg columnar batch seam.
    pub fn build_iceberg_table_batch(&self, columns: ExportColumns) -> Result<IcebergColumnBatch> {
        let row_schema = ExportRowSchema::new(&self.table_info)?;
        let expected_column_names = row_schema.column_names();
        let actual_column_names = columns
            .columns
            .iter()
            .map(|column| column.info.name.o.clone())
            .collect::<Vec<_>>();
        if actual_column_names != expected_column_names {
            return Err(ErrorKind::RawMessage(
                format_args!(
                    "row columns {:?} do not match resolved table columns {:?}",
                    actual_column_names, expected_column_names
                )
                .to_string(),
            )
            .into());
        }

        let columns = columns
            .columns
            .into_iter()
            .map(IcebergColumn::try_from)
            .collect::<Result<Vec<_>>>()?;
        Ok(IcebergColumnBatch {
            database_name: self.database_name.clone(),
            table_name: self.table_info.name.o.clone(),
            columns,
        })
    }

    pub(crate) fn empty_export_columns(&self) -> Result<ExportColumns> {
        let row_schema = ExportRowSchema::new(&self.table_info)?;
        Ok(ExportColumns {
            columns: row_schema
                .columns
                .into_iter()
                .map(|info| ExportColumn {
                    info,
                    values: Vec::new(),
                })
                .collect(),
        })
    }

    pub(crate) fn decode_columns(
        &self,
        row_schema: ExportRowSchema,
        pairs: Vec<(Vec<u8>, Vec<u8>)>,
    ) -> Result<ExportColumns> {
        let mut columns = ExportColumns::from_schema_with_capacity(&row_schema, pairs.len());
        let mut row_decoder = row_schema.into_decoder();
        for (key, value) in pairs {
            columns.push_visible_key_value_with_decoder(&mut row_decoder, &key, &value)?;
        }
        Ok(columns)
    }
}

/// One table's decoded values, kept column-by-column in export column order.
#[derive(Clone, Debug)]
pub struct ExportColumns {
    pub columns: Vec<ExportColumn>,
}

impl ExportColumns {
    pub(crate) fn from_schema_with_capacity(
        row_schema: &ExportRowSchema,
        row_capacity: usize,
    ) -> Self {
        Self {
            columns: row_schema
                .columns
                .iter()
                .cloned()
                .map(|info| ExportColumn {
                    info,
                    values: Vec::with_capacity(row_capacity),
                })
                .collect(),
        }
    }

    pub(crate) fn push_visible_key_value_with_decoder(
        &mut self,
        row_decoder: &mut ExportRowDecoder,
        key: &[u8],
        value: &[u8],
    ) -> Result<()> {
        let (_, inner_key) = ApiV2::strip_keyspace(key)
            .with_context("failed to strip keyspace prefix from row key")?;
        row_decoder.append_record_key_value_to_columns(inner_key, value, self)
    }

    #[cfg(test)]
    pub(crate) fn push_visible_key_value_for_playground_profile(
        &mut self,
        row_decoder: &mut ExportRowDecoder,
        key: &[u8],
        value: &[u8],
        profile: &mut PlaygroundScanDecodeProfile,
    ) -> Result<()> {
        let callback_started = Instant::now();
        profile.row_count += 1;
        profile.key_bytes += key.len() as u64;
        profile.value_bytes += value.len() as u64;

        let strip_started = Instant::now();
        let (_, inner_key) = ApiV2::strip_keyspace(key)
            .with_context("failed to strip keyspace prefix from row key")?;
        profile.keyspace_strip_elapsed += strip_started.elapsed();

        row_decoder.append_record_key_value_to_columns_for_playground_profile(
            inner_key, value, self, profile,
        )?;
        profile.callback_elapsed += callback_started.elapsed();
        Ok(())
    }

    pub(crate) fn is_empty(&self) -> bool {
        match self.columns.first() {
            Some(column) => column.values.is_empty(),
            None => true,
        }
    }
}

#[derive(Clone, Debug)]
pub struct ExportColumn {
    pub info: ColumnInfo,
    pub values: Vec<Datum>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct IcebergColumn {
    pub field: IcebergSpecNestedField,
    pub values: Vec<Datum>,
}

impl TryFrom<ExportColumn> for IcebergColumn {
    type Error = crate::Error;

    fn try_from(column: ExportColumn) -> std::result::Result<Self, Self::Error> {
        let ExportColumn { info, values } = column;
        Ok(Self {
            field: TypeCodec::iceberg_field(&info)?,
            values,
        })
    }
}

/// One resolved table, re-expressed as an Iceberg-facing columnar batch.
#[derive(Clone, Debug, PartialEq)]
pub struct IcebergColumnBatch {
    pub database_name: String,
    pub table_name: String,
    pub columns: Vec<IcebergColumn>,
}

impl IcebergColumnBatch {
    pub(crate) fn row_count(&self) -> usize {
        self.columns.first().map_or(0, |column| column.values.len())
    }

    /// Reassign this batch's field ids to the canonical numbering used when an
    /// Iceberg library creates a brand-new table from scratch.
    ///
    /// Today this export seam only emits top-level primitive columns, so the
    /// canonical numbering is simply the table column order starting at 1.
    /// Callers that need Parquet bytes and new-table metadata to agree should
    /// run this once, then reuse the returned batch for both paths.
    pub fn with_fresh_field_ids(&self) -> Result<Self> {
        self.clone().into_fresh_field_ids()
    }

    pub(crate) fn into_fresh_field_ids(self) -> Result<Self> {
        let database_name = self.database_name;
        let table_name = self.table_name;
        let table_label = format!("{database_name}.{table_name}");
        let columns = self
            .columns
            .into_iter()
            .enumerate()
            .map(|(field_idx, column)| {
                Ok(IcebergColumn {
                    field: IcebergSpecNestedField {
                        id: i32::try_from(field_idx + 1).with_context(format_args!(
                            "too many iceberg fields in {table_label} to assign fresh ids"
                        ))?,
                        ..column.field
                    },
                    values: column.values,
                })
            })
            .collect::<Result<Vec<_>>>()?;
        Ok(Self {
            database_name,
            table_name,
            columns,
        })
    }
}

pub(crate) fn validate_columnar_shape(columns: &[IcebergColumn]) -> Result<()> {
    if columns
        .iter()
        .all(|c| c.values.len() == columns.first().map_or(0, |column| column.values.len()))
    {
        Ok(())
    } else {
        Err(ErrorKind::RawMessage("invalid column batch shape".to_string()).into())
    }
}

/// The half-open key range that covers one table's TiDB record keys.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct TableRowKeyRange {
    start: Vec<u8>,
    end: Vec<u8>,
}

impl TableRowKeyRange {
    pub(crate) fn new(keyspace_id: u32, table_id: i64) -> Self {
        let mut start = ApiV2::get_keyspace_prefix_by_id(keyspace_id);
        start.extend_from_slice(&encode_row_key_prefix(table_id));
        let end = if let Some(last_non_ff) = start.iter().rposition(|byte| *byte != u8::MAX) {
            let mut next = start[..last_non_ff].to_vec();
            next.push(start[last_non_ff] + 1);
            next
        } else {
            Vec::new()
        };
        Self { start, end }
    }

    pub(crate) fn from_bounds(start: Vec<u8>, end: Vec<u8>) -> Self {
        Self { start, end }
    }

    pub(crate) fn start(&self) -> &[u8] {
        &self.start
    }

    pub(crate) fn end(&self) -> &[u8] {
        &self.end
    }

    #[cfg(test)]
    pub(crate) fn into_bounds(self) -> (Vec<u8>, Vec<u8>) {
        (self.start, self.end)
    }
}

pub(crate) trait ExportTableResolver {
    fn resolve_export_tables(
        &self,
        targets: &[ExportTableTarget],
    ) -> Result<Vec<ResolvedExportTable>>;
}

impl ExportTableResolver for [DbInfo] {
    fn resolve_export_tables(
        &self,
        targets: &[ExportTableTarget],
    ) -> Result<Vec<ResolvedExportTable>> {
        let mut seen_targets = HashSet::default();
        let mut resolved = Vec::with_capacity(targets.len());
        for target in targets {
            let normalized = target.normalized();
            if !seen_targets.insert(normalized.clone()) {
                return Err(ErrorKind::DuplicateTarget {
                    database: target.database.clone(),
                    table: target.table.clone(),
                }
                .into());
            }

            let database = self
                .iter()
                .find(|db| db.name.l == normalized.0)
                .ok_or_else(|| ErrorKind::NotFound {
                    entity: "database",
                    name: target.database.clone(),
                })?;
            let table_info = database
                .tables
                .iter()
                .find(|table| table.name.l == normalized.1)
                .ok_or_else(|| ErrorKind::NotFound {
                    entity: "table",
                    name: format!("{}.{}", target.database, target.table),
                })?;
            resolved.push(ResolvedExportTable {
                database_id: database.id,
                database_name: database.name.o.clone(),
                table_info: table_info.clone(),
            });
        }
        Ok(resolved)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use ::parquet::{
        basic::{LogicalType as ParquetLogicalType, TimeUnit as ParquetTimeUnit},
        file::reader::{FileReader, SerializedFileReader},
        record::RowAccessor,
    };
    use api_version::ApiV2;
    use chrono::NaiveDateTime;
    use futures::executor::block_on;
    use iceberg::spec::{PrimitiveType as IcebergSpecPrimitiveType, Type as IcebergSpecType};
    use schema::load_schema;
    use tidb_query_datatype::{FieldTypeFlag, FieldTypeTp, codec::Datum, expr::EvalContext};
    use txn_types::TimeStamp;

    use super::*;
    use crate::test_util::*;

    #[test]
    fn load_resolved_export_tables_from_tidb_meta() {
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
        let loaded = block_on(load_schema(
            Arc::new(MockKvScanner {
                pairs: schema_pairs(keyspace_id, &dbs),
            }),
            &ApiV2::get_keyspace_prefix_by_id(keyspace_id),
            TimeStamp::new(123),
        ))
        .unwrap();
        let resolved = loaded
            .as_slice()
            .resolve_export_tables(&[ExportTableTarget::new("analytics", "orders")])
            .unwrap();

        assert_eq!(resolved.len(), 1);
        assert_eq!(resolved[0].database_id, 7);
        assert_eq!(resolved[0].database_name, "Analytics");
        assert_eq!(resolved[0].table_info.id, 19);
        assert_eq!(resolved[0].table_info.name.o, "Orders");
    }

    #[test]
    fn resolved_table_object_key_under_appends_normalized_names() {
        let table = ResolvedExportTable {
            database_id: 7,
            database_name: "Analytics".to_owned(),
            table_info: test_named_table(
                42,
                "Orders",
                vec![test_column(1, 0, "id", FieldTypeTp::LongLong, 0)],
            ),
        };

        assert_eq!(
            table.table_object_key_under("warehouse/exports").unwrap(),
            "warehouse/exports/analytics/orders"
        );
        table
            .table_object_key_under("warehouse//exports")
            .unwrap_err();
    }

    #[test]
    fn build_iceberg_table_batch_maps_time_columns_to_timestamp_micros() {
        let table = ResolvedExportTable {
            database_id: 7,
            database_name: "tpcc".to_owned(),
            table_info: test_named_table(
                42,
                "orders",
                vec![
                    test_column(
                        1,
                        0,
                        "o_id",
                        FieldTypeTp::LongLong,
                        FieldTypeFlag::NOT_NULL.bits(),
                    ),
                    test_column(
                        2,
                        1,
                        "o_entry_d",
                        FieldTypeTp::DateTime,
                        FieldTypeFlag::NOT_NULL.bits(),
                    ),
                    test_column(
                        3,
                        2,
                        "o_modified_at",
                        FieldTypeTp::Timestamp,
                        FieldTypeFlag::NOT_NULL.bits(),
                    ),
                ],
            ),
        };
        let datetime = tidb_query_datatype::codec::mysql::Time::parse_datetime(
            &mut EvalContext::default(),
            "2024-04-20 13:14:15.123456",
            6,
            false,
        )
        .unwrap();
        let table_columns = table.table_info.cols.as_ref().unwrap();
        let rows = ExportColumns {
            columns: vec![
                export_column(table_columns[0].clone(), vec![Datum::I64(1)]),
                export_column(table_columns[1].clone(), vec![Datum::Time(datetime)]),
                export_column(table_columns[2].clone(), vec![Datum::Time(datetime)]),
            ],
        };

        let batch = table.build_iceberg_table_batch(rows).unwrap();
        let fresh = batch.with_fresh_field_ids().unwrap();
        let parquet = fresh.encode_parquet_bytes().unwrap();
        let reader = SerializedFileReader::new(parquet.bytes.clone()).unwrap();
        let schema_fields = reader.metadata().file_metadata().schema().get_fields();
        let row = reader.get_row_iter(None).unwrap().next().unwrap().unwrap();
        let expected_micros =
            NaiveDateTime::parse_from_str("2024-04-20 13:14:15.123456", "%Y-%m-%d %H:%M:%S%.f")
                .unwrap()
                .and_utc()
                .timestamp_micros();

        for field_idx in [1, 2] {
            assert_eq!(
                batch.columns[field_idx].field.field_type.as_ref(),
                &IcebergSpecType::Primitive(IcebergSpecPrimitiveType::Timestamp)
            );
            assert_eq!(batch.columns[field_idx].values[0], Datum::Time(datetime));
            assert_eq!(
                row.get_timestamp_micros(field_idx).unwrap(),
                expected_micros
            );
            assert_eq!(
                schema_fields[field_idx].get_basic_info().logical_type(),
                Some(ParquetLogicalType::Timestamp {
                    is_adjusted_to_u_t_c: false,
                    unit: ParquetTimeUnit::MICROS(Default::default()),
                })
            );
        }
    }

    #[test]
    fn build_iceberg_table_batch_from_export_columns() {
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
                        test_column(2, 1, "tax", FieldTypeTp::NewDecimal, 0),
                        test_column(3, 2, "name", FieldTypeTp::VarChar, 0),
                    ],
                )
            },
        };
        let table_columns = resolved.table_info.cols.as_ref().unwrap();
        let batch = resolved
            .build_iceberg_table_batch(ExportColumns {
                columns: vec![
                    export_column(table_columns[0].clone(), vec![Datum::I64(7)]),
                    export_column(
                        table_columns[1].clone(),
                        vec![Datum::Dec("0.0725".parse().unwrap())],
                    ),
                    export_column(
                        table_columns[2].clone(),
                        vec![Datum::Bytes(b"alice".to_vec())],
                    ),
                ],
            })
            .unwrap();

        assert_eq!(batch.database_name, "Analytics");
        assert_eq!(batch.table_name, "Orders");
        assert_eq!(
            iceberg_fields(&batch),
            vec![
                test_iceberg_field(1, "id", true, IcebergSpecPrimitiveType::Long),
                test_iceberg_field(2, "tax", false, IcebergSpecPrimitiveType::String),
                test_iceberg_field(3, "name", false, IcebergSpecPrimitiveType::String),
            ]
        );
        assert_eq!(batch.row_count(), 1);
        assert_eq!(batch.columns[0].values, vec![Datum::I64(7)]);
        assert_eq!(
            batch.columns[1].values,
            vec![Datum::Dec("0.0725".parse().unwrap())]
        );
        assert_eq!(
            batch.columns[2].values,
            vec![Datum::Bytes(b"alice".to_vec())]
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

        let table_columns = resolved.table_info.cols.as_ref().unwrap();
        let err = resolved
            .build_iceberg_table_batch(ExportColumns {
                columns: vec![
                    export_column(
                        table_columns[1].clone(),
                        vec![Datum::Bytes(b"alice".to_vec())],
                    ),
                    export_column(table_columns[0].clone(), vec![Datum::I64(7)]),
                ],
            })
            .unwrap_err();

        assert_eq!(
            err.to_string(),
            "row columns [\"name\", \"id\"] do not match resolved table columns [\"id\", \"name\"]"
        );
    }

    #[test]
    fn resolve_export_tables_rejects_missing_table() {
        let loaded = vec![test_db(
            7,
            "Analytics",
            vec![test_named_table(
                19,
                "Orders",
                vec![test_column(1, 0, "id", FieldTypeTp::LongLong, 0)],
            )],
        )];
        let err = loaded
            .as_slice()
            .resolve_export_tables(&[ExportTableTarget::new("analytics", "payments")])
            .unwrap_err();

        assert_eq!(err.to_string(), "table analytics.payments not found");
    }
}
