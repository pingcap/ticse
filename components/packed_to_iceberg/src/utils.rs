// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::collections::HashSet;

use api_version::ApiV2;
use bytes::Buf;
use kvengine::ShardMeta;
use schema::schema::{ColumnInfo, TableInfo};
use tidb_query_datatype::codec::table::{encode_row_key, encode_row_key_prefix};

use crate::{ErrorKind, PackedExportTableSchema, Result, iceberg_files::metadata::ObjectLocation};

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
    included_column_names: Option<Vec<String>>,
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
            included_column_names: None,
        }
    }

    /// Export only the visible TiDB columns with these column names.
    ///
    /// The output order still follows the table schema order, not the input
    /// name order. Hidden columns are never exported.
    pub fn include_column_names<S>(column_names: impl IntoIterator<Item = S>) -> Result<Self>
    where
        S: Into<String>,
    {
        let column_names = column_names.into_iter().map(Into::into).collect::<Vec<_>>();
        if column_names.is_empty() {
            return Err(ErrorKind::RawMessage(
                "column filter must include at least one column".to_string(),
            )
            .into());
        }
        let mut seen = HashSet::with_capacity(column_names.len());
        for column_name in &column_names {
            if !seen.insert(column_name.as_str()) {
                return Err(ErrorKind::RawMessage(
                    format_args!("column filter contains duplicate column name {column_name}")
                        .to_string(),
                )
                .into());
            }
        }
        Ok(Self {
            included_column_names: Some(column_names),
        })
    }

    pub(crate) fn apply_to_visible_columns(
        &self,
        table_info: &TableInfo,
        columns: Vec<ColumnInfo>,
    ) -> Result<Vec<ColumnInfo>> {
        let Some(column_names) = &self.included_column_names else {
            return Ok(columns);
        };
        let wanted = column_names
            .iter()
            .map(|name| name.as_str())
            .collect::<HashSet<_>>();
        let filtered = columns
            .into_iter()
            .filter(|column| wanted.contains(column.name.o.as_str()))
            .collect::<Vec<_>>();
        let found = filtered
            .iter()
            .map(|column| column.name.o.as_str())
            .collect::<HashSet<_>>();
        let missing = column_names
            .iter()
            .filter(|column_name| !found.contains(column_name.as_str()))
            .collect::<Vec<_>>();
        if !missing.is_empty() {
            return Err(ErrorKind::RawMessage(
                format_args!(
                    "column filter for table {} references missing visible column name(s) {:?}",
                    table_info.name.o, missing
                )
                .to_string(),
            )
            .into());
        }
        Ok(filtered)
    }
}

impl ResolvedExportTable {
    /// Return a copy of this table with a validated column projection.
    pub fn with_column_filter(mut self, column_filter: ExportColumnFilter) -> Result<Self> {
        self.column_filter = column_filter;
        PackedExportTableSchema::new(&self)?;
        Ok(self)
    }

    /// Return a copy of this table that exports only the selected column names.
    pub fn with_column_names<S>(self, column_names: impl IntoIterator<Item = S>) -> Result<Self>
    where
        S: Into<String>,
    {
        self.with_column_filter(ExportColumnFilter::include_column_names(column_names)?)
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

/// The half-open key range that covers one table's TiDB record keys.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Range {
    start: Vec<u8>,
    end: Vec<u8>,
}

/// Borrowed view of one half-open key range.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct RangeRef<'a> {
    start: &'a [u8],
    end: &'a [u8],
}

impl<'a> RangeRef<'a> {
    pub(crate) fn new(start: &'a [u8], end: &'a [u8]) -> Self {
        Self { start, end }
    }

    pub(crate) fn start(self) -> &'a [u8] {
        self.start
    }

    pub(crate) fn end(self) -> &'a [u8] {
        self.end
    }

    pub(crate) fn is_empty(self) -> bool {
        self.start >= self.end
    }

    pub(crate) fn to_owned(self) -> Range {
        Range::from_bounds(self.start.to_vec(), self.end.to_vec())
    }
}

impl Range {
    pub(crate) fn of(keyspace_id: u32, table_id: i64) -> Self {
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

    pub(crate) fn of_table(keyspace_id: u32, table_info: &TableInfo) -> Self {
        if table_info.is_common_handle {
            return Self::of(keyspace_id, table_info.id);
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

    pub(crate) fn as_range_ref(&self) -> RangeRef<'_> {
        RangeRef::new(&self.start, &self.end)
    }

    #[cfg(test)]
    pub(crate) fn into_bounds(self) -> (Vec<u8>, Vec<u8>) {
        (self.start, self.end)
    }
}

pub(crate) fn shard_scan_ranges_with_metas(
    shard_metas: &[ShardMeta],
    range: &Range,
) -> Vec<(ShardMeta, Range)> {
    let range = range.as_range_ref();
    overlapping_shard_metas(shard_metas, range)
        .filter_map(|meta| {
            let start = meta.range.outer_start.chunk().max(range.start());
            let end = meta.range.outer_end.chunk().min(range.end());
            (start < end).then(|| (meta.clone(), RangeRef::new(start, end).to_owned()))
        })
        .collect()
}

pub(crate) fn overlapping_shard_metas<'a>(
    metas: &'a [ShardMeta],
    range: RangeRef<'a>,
) -> impl Iterator<Item = &'a ShardMeta> + 'a {
    let idx = if range.is_empty() {
        metas.len()
    } else {
        metas.partition_point(|meta| meta.range.outer_end.chunk() <= range.start())
    };
    metas[idx..]
        .iter()
        .take_while(move |meta| meta.range.outer_start.chunk() < range.end())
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
