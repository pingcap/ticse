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
    ErrorKind, PackedExportTableSchema, Result, ResultContext,
    iceberg_files::metadata::ObjectLocation,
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
        PackedExportTableSchema::new(&self)?;
        Ok(self)
    }

    /// Return a copy of this table that exports only the selected column IDs.
    pub fn with_column_ids(self, column_ids: impl IntoIterator<Item = i64>) -> Result<Self> {
        self.with_column_filter(ExportColumnFilter::include_column_ids(column_ids)?)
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
}

#[derive(Clone, Debug, PartialEq)]
pub struct IcebergColumn {
    pub field: IcebergSpecNestedField,
    pub values: Vec<Datum>,
}

/// One resolved table, re-expressed as an Iceberg-facing columnar batch.
#[derive(Clone, Debug, PartialEq)]
pub struct IcebergColumnBatch {
    pub database_name: String,
    pub table_name: String,
    pub columns: Vec<IcebergColumn>,
}

impl IcebergColumnBatch {
    #[allow(dead_code)]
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
    use tidb_query_datatype::FieldTypeTp;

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
}
