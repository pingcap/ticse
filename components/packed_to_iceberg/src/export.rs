// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::collections::HashSet;

use api_version::ApiV2;
use iceberg::spec::NestedField as IcebergSpecNestedField;
use schema::schema::{ColumnInfo, TableInfo};
use tidb_query_datatype::codec::{
    Datum,
    table::{encode_row_key, encode_row_key_prefix},
};

use crate::{
    ErrorKind, Result, ResultContext, iceberg_files::metadata::ObjectLocation,
    row_schema::TiDbSchema, type_codec::tidb_to_iceberg,
};

/// A resolved export target with the concrete TiDB table metadata.
#[derive(Clone, Debug)]
pub struct ResolvedExportTable {
    pub database_id: i64,
    pub database_name: String,
    pub table_info: TableInfo,
    pub column_filter: ExportColumnFilter,
}

/// Column projection applied when decoding and publishing a resolved table.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ExportColumnFilter {
    included_column_ids: Option<Vec<i64>>,
}

impl Default for ExportColumnFilter {
    fn default() -> Self {
        Self::all()
    }
}

impl ExportColumnFilter {
    /// Export every visible TiDB column.
    pub fn all() -> Self {
        Self {
            included_column_ids: None,
        }
    }

    /// Export only the visible TiDB columns with these column IDs.
    ///
    /// The output order still follows the table schema order, not the input ID
    /// order. Hidden columns are never exported.
    pub fn include_column_ids(column_ids: impl IntoIterator<Item = i64>) -> Result<Self> {
        let column_ids = column_ids.into_iter().collect::<Vec<_>>();
        validate_included_column_ids(&column_ids)?;
        Ok(Self {
            included_column_ids: Some(column_ids),
        })
    }

    pub(crate) fn apply_to_visible_columns(
        &self,
        table_info: &TableInfo,
        columns: Vec<ColumnInfo>,
    ) -> Result<Vec<ColumnInfo>> {
        let Some(column_ids) = &self.included_column_ids else {
            return Ok(columns);
        };
        let wanted = column_ids.iter().copied().collect::<HashSet<_>>();
        let filtered = columns
            .into_iter()
            .filter(|column| wanted.contains(&column.id))
            .collect::<Vec<_>>();
        let found = filtered
            .iter()
            .map(|column| column.id)
            .collect::<HashSet<_>>();
        let missing = column_ids
            .iter()
            .copied()
            .filter(|column_id| !found.contains(column_id))
            .collect::<Vec<_>>();
        if !missing.is_empty() {
            return Err(ErrorKind::RawMessage(
                format_args!(
                    "column filter for table {} references missing visible column id(s) {:?}",
                    table_info.name.o, missing
                )
                .to_string(),
            )
            .into());
        }
        Ok(filtered)
    }
}

fn validate_included_column_ids(column_ids: &[i64]) -> Result<()> {
    if column_ids.is_empty() {
        return Err(ErrorKind::RawMessage(
            "column filter must include at least one column".to_string(),
        )
        .into());
    }
    let mut seen = HashSet::with_capacity(column_ids.len());
    for column_id in column_ids {
        if !seen.insert(*column_id) {
            return Err(ErrorKind::RawMessage(
                format_args!("column filter contains duplicate column id {column_id}").to_string(),
            )
            .into());
        }
    }
    Ok(())
}

impl ResolvedExportTable {
    /// Return a copy of this table with a validated column projection.
    pub fn with_column_filter(mut self, column_filter: ExportColumnFilter) -> Result<Self> {
        self.column_filter = column_filter;
        self.row_schema()?;
        Ok(self)
    }

    /// Return a copy of this table that exports only the selected column IDs.
    pub fn with_column_ids(self, column_ids: impl IntoIterator<Item = i64>) -> Result<Self> {
        self.with_column_filter(ExportColumnFilter::include_column_ids(column_ids)?)
    }

    pub(crate) fn row_schema(&self) -> Result<TiDbSchema> {
        TiDbSchema::new_with_column_filter(&self.table_info, &self.column_filter)
    }

    /// Derive this table's object-store root under one verified warehouse root.
    pub(crate) fn table_location_under(
        &self,
        warehouse_root: &ObjectLocation,
    ) -> Result<ObjectLocation> {
        let database = self.database_name.to_lowercase();
        let table = self.table_info.name.o.to_lowercase();
        warehouse_root.child_segments([database.as_str(), table.as_str()])
    }

    /// Turn decoded columns for this resolved table into the typed in-memory
    /// Iceberg columnar batch seam.
    pub fn build_iceberg_table_batch(&self, columns: ExportColumns) -> Result<IcebergColumnBatch> {
        let row_schema = self.row_schema()?;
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
        let row_schema = self.row_schema()?;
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
}

/// One table's decoded values, kept column-by-column in export column order.
#[derive(Clone, Debug)]
pub struct ExportColumns {
    pub columns: Vec<ExportColumn>,
}

impl ExportColumns {
    pub(crate) fn from_schema_with_capacity(row_schema: &TiDbSchema, row_capacity: usize) -> Self {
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

    pub(crate) fn append_decoded_batch(&mut self, batch: ExportColumns) -> Result<usize> {
        if self.columns.len() != batch.columns.len() {
            return Err(ErrorKind::RawMessage(
                format_args!(
                    "cannot append decoded batch with {} columns into {} columns",
                    batch.columns.len(),
                    self.columns.len()
                )
                .to_string(),
            )
            .into());
        }
        let row_count = batch
            .columns
            .first()
            .map(|column| column.values.len())
            .unwrap_or(0);
        for (dest, src) in self.columns.iter().zip(&batch.columns) {
            if dest.info.id != src.info.id {
                return Err(ErrorKind::RawMessage(
                    format_args!(
                        "cannot append decoded column {} into {}",
                        src.info.name.o, dest.info.name.o
                    )
                    .to_string(),
                )
                .into());
            }
            if src.values.len() != row_count {
                return Err(ErrorKind::RawMessage(
                    format_args!(
                        "decoded column {} has {} row(s), expected {row_count}",
                        src.info.name.o,
                        src.values.len()
                    )
                    .to_string(),
                )
                .into());
            }
        }
        for (dest, src) in self.columns.iter_mut().zip(batch.columns) {
            dest.values.extend(src.values);
        }
        Ok(row_count)
    }

    pub(crate) fn logical_data_size(&self) -> usize {
        self.columns
            .iter()
            .flat_map(|column| &column.values)
            .map(datum_logical_data_size)
            .fold(0usize, usize::saturating_add)
    }

    pub(crate) fn row_count(&self) -> usize {
        self.columns
            .first()
            .map(|column| column.values.len())
            .unwrap_or(0)
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.row_count() == 0
    }
}

fn datum_logical_data_size(datum: &Datum) -> usize {
    match datum {
        Datum::Null | Datum::Min | Datum::Max => 1,
        Datum::I64(_) | Datum::U64(_) | Datum::F64(_) | Datum::Dur(_) => 8,
        Datum::Bytes(bytes) => bytes.len(),
        Datum::Dec(decimal) => std::mem::size_of_val(decimal),
        Datum::Time(time) => std::mem::size_of_val(time),
        Datum::Json(json) => std::mem::size_of_val(json),
        Datum::VectorFloat32(vector) => std::mem::size_of_val(vector),
        Datum::Enum(value) => value.name().len() + 8,
        Datum::Set(value) => std::mem::size_of_val(value),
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
            field: tidb_to_iceberg::iceberg_field(&info)?,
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

    pub(crate) fn for_table(keyspace_id: u32, table_info: &TableInfo) -> Self {
        if table_info.is_common_handle {
            return Self::new(keyspace_id, table_info.id);
        }
        let mut start = ApiV2::get_keyspace_prefix_by_id(keyspace_id);
        start.extend_from_slice(&encode_row_key(table_info.id, i64::MIN));
        let mut end = ApiV2::get_keyspace_prefix_by_id(keyspace_id);
        end.extend_from_slice(&encode_row_key(table_info.id, i64::MAX));
        end.push(0);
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

#[cfg(test)]
mod tests {
    use chrono::NaiveDateTime;
    use iceberg::spec::{PrimitiveType as IcebergSpecPrimitiveType, Type as IcebergSpecType};
    use parquet::{
        basic::{LogicalType as ParquetLogicalType, TimeUnit as ParquetTimeUnit},
        file::reader::{FileReader, SerializedFileReader},
        record::RowAccessor,
    };
    use tidb_query_datatype::{FieldTypeFlag, FieldTypeTp, codec::Datum, expr::EvalContext};

    use super::*;
    use crate::test_util::*;

    #[test]
    fn resolved_table_location_under_appends_normalized_names() {
        let table = ResolvedExportTable {
            database_id: 7,
            database_name: "Analytics".to_owned(),
            table_info: test_named_table(
                42,
                "Orders",
                vec![test_column(1, 0, "id", FieldTypeTp::LongLong, 0)],
            ),
            column_filter: Default::default(),
        };
        let warehouse_root =
            ObjectLocation::from_s3_key("mock-bucket", "warehouse/exports").unwrap();

        let location = table.table_location_under(&warehouse_root).unwrap();

        assert_eq!(location.key(), "warehouse/exports/analytics/orders");
        assert_eq!(
            location.location(),
            "s3://mock-bucket/warehouse/exports/analytics/orders"
        );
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
            column_filter: Default::default(),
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
        let mut resolved = ResolvedExportTable {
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
            column_filter: Default::default(),
        };
        let tax_column = resolved
            .table_info
            .cols
            .as_mut()
            .unwrap()
            .get_mut(1)
            .unwrap();
        tax_column.field_type.flen = 12;
        tax_column.field_type.decimal = 4;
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
                test_iceberg_field(
                    2,
                    "tax",
                    false,
                    IcebergSpecPrimitiveType::Decimal {
                        precision: 12,
                        scale: 4,
                    },
                ),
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
            column_filter: Default::default(),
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
}
