// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

#[cfg(test)]
use std::time::Instant;

use api_version::{ApiV2, KvFormat};
use collections::HashSet;
use iceberg::spec::NestedField as IcebergSpecNestedField;
use schema::schema::{ColumnInfo, DbInfo, TableInfo};
use tidb_query_datatype::{
    FieldTypeFlag, FieldTypeTp,
    codec::{Datum, datum::INT_FLAG, table::encode_row_key_prefix},
};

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

/// A row-key split plan derived from real visible keys in one packed table.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PackedExportTableSplitPlan {
    /// Database name from the resolved TiDB schema.
    pub database_name: String,
    /// Table name from the resolved TiDB schema.
    pub table_name: String,
    /// Number of shard-aligned table ranges considered by the planner.
    pub shard_count: usize,
    /// Desired maximum row count for each planned subrange.
    pub target_rows_per_range: u64,
    /// Total visible rows counted while planning the ranges.
    pub row_count: u64,
    /// Non-overlapping half-open row-key ranges that cover all visible rows.
    pub ranges: Vec<PackedExportRowKeyRange>,
}

impl PackedExportTableSplitPlan {
    pub(crate) fn new(
        database_name: String,
        table_name: String,
        shard_count: usize,
        target_rows_per_range: u64,
        ranges: Vec<PackedExportRowKeyRange>,
    ) -> Self {
        let row_count = ranges.iter().map(|range| range.row_count).sum();
        Self {
            database_name,
            table_name,
            shard_count,
            target_rows_per_range,
            row_count,
            ranges,
        }
    }
}

/// One planned half-open row-key range within a shard-aligned table range.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PackedExportRowKeyRange {
    /// Zero-based shard scan range index from the table's shard-aligned scan.
    pub shard_index: usize,
    /// Zero-based split index within this shard scan range.
    pub split_index: usize,
    /// Inclusive lower row-key bound.
    pub start_key: Vec<u8>,
    /// Exclusive upper row-key bound.
    pub end_key: Vec<u8>,
    /// Visible rows counted in this planned range.
    pub row_count: u64,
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
        self.push_row(row_decoder.decode_record_key_value(inner_key, value)?)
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

        let row = row_decoder
            .decode_record_key_value_for_playground_profile(inner_key, value, profile)?;
        let append_started = Instant::now();
        self.push_row_for_playground_profile(row, profile)?;
        profile.column_append_elapsed += append_started.elapsed();
        profile.callback_elapsed += callback_started.elapsed();
        Ok(())
    }

    #[cfg(test)]
    fn push_row_for_playground_profile(
        &mut self,
        row: Vec<Datum>,
        profile: &mut PlaygroundScanDecodeProfile,
    ) -> Result<()> {
        let shape_check_started = Instant::now();
        self.validate_row_shape(&row)?;
        profile.column_append_shape_check_elapsed += shape_check_started.elapsed();

        let value_push_started = Instant::now();
        self.push_checked_row(row);
        profile.column_append_value_push_elapsed += value_push_started.elapsed();
        Ok(())
    }

    fn push_row(&mut self, row: Vec<Datum>) -> Result<()> {
        self.validate_row_shape(&row)?;
        self.push_checked_row(row);
        Ok(())
    }

    fn validate_row_shape(&self, row: &[Datum]) -> Result<()> {
        if row.len() != self.columns.len() {
            return Err(ErrorKind::RawMessage(
                format_args!(
                    "decoded row has {} values but export batch has {} columns",
                    row.len(),
                    self.columns.len()
                )
                .to_string(),
            )
            .into());
        }
        Ok(())
    }

    fn push_checked_row(&mut self, row: Vec<Datum>) {
        for (column, value) in self.columns.iter_mut().zip(row) {
            column.values.push(value);
        }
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

/// One no-prepass lexicographic split inside a shard-bounded table row-key
/// range.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct PackedExportByteSplitRange {
    pub(crate) shard_index: usize,
    pub(crate) split_index: usize,
    pub(crate) start_key: Vec<u8>,
    pub(crate) end_key: Vec<u8>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum PackedExportRowKeyKind {
    IntHandle,
    CommonHandle,
    /// A common handle whose first primary-index column is a signed integer,
    /// so TiDB row keys begin with `INT_FLAG + ordered i64` after the table
    /// row prefix.
    CommonHandleFirstInt,
}

impl PackedExportRowKeyKind {
    pub(crate) fn from_table_info(table_info: &TableInfo) -> Self {
        if !table_info.is_common_handle {
            return Self::IntHandle;
        }
        if common_handle_first_column_uses_int_flag(table_info) {
            Self::CommonHandleFirstInt
        } else {
            Self::CommonHandle
        }
    }

    fn is_common_handle(self) -> bool {
        matches!(self, Self::CommonHandle | Self::CommonHandleFirstInt)
    }

    fn can_infer_full_prefix_zero_lower(self) -> bool {
        matches!(self, Self::IntHandle | Self::CommonHandleFirstInt)
    }
}

fn common_handle_first_column_uses_int_flag(table_info: &TableInfo) -> bool {
    let Some(columns) = &table_info.cols else {
        return false;
    };
    let Some(primary) = table_info
        .index_info
        .as_ref()
        .and_then(|indexes| indexes.iter().find(|index| index.is_primary))
    else {
        return false;
    };
    let Some(first_column) = primary.idx_cols.first() else {
        return false;
    };
    let Ok(offset) = usize::try_from(first_column.offset) else {
        return false;
    };
    columns.get(offset).is_some_and(|column| {
        signed_integer_field_type(column.field_type.tp, column.field_type.flag)
    })
}

fn signed_integer_field_type(tp: i32, flag: i32) -> bool {
    let unsigned = (flag as u32 & FieldTypeFlag::UNSIGNED.bits()) == FieldTypeFlag::UNSIGNED.bits();
    !unsigned
        && matches!(
            FieldTypeTp::from_i32(tp),
            Some(
                FieldTypeTp::Tiny
                    | FieldTypeTp::Short
                    | FieldTypeTp::Long
                    | FieldTypeTp::LongLong
                    | FieldTypeTp::Int24
                    | FieldTypeTp::Year
            )
        )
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

pub(crate) fn byte_split_table_row_key_ranges(
    table_range: &TableRowKeyRange,
    shard_ranges: &[TableRowKeyRange],
    ranges_per_shard: usize,
    row_key_kind: PackedExportRowKeyKind,
) -> Result<Vec<PackedExportByteSplitRange>> {
    if ranges_per_shard == 0 {
        return Err(ErrorKind::RawMessage(
            "byte split ranges_per_shard must be positive".to_string(),
        )
        .into());
    }
    let mut ranges = Vec::new();
    let mut previous_exact_int_span = None;
    for (shard_index, shard_range) in shard_ranges.iter().enumerate() {
        let split_points = byte_split_points_for_shard(
            table_range.start(),
            shard_range,
            ranges_per_shard - 1,
            row_key_kind,
            previous_exact_int_span,
        )?;
        if let Some(span) = exact_first_int_span(table_range.start(), shard_range, row_key_kind) {
            previous_exact_int_span = Some(span);
        }
        push_byte_split_ranges(&mut ranges, shard_index, shard_range, split_points);
    }
    Ok(ranges)
}

fn push_byte_split_ranges(
    ranges: &mut Vec<PackedExportByteSplitRange>,
    shard_index: usize,
    shard_range: &TableRowKeyRange,
    split_points: Vec<Vec<u8>>,
) {
    let mut start_key = shard_range.start().to_vec();
    for (split_index, end_key) in split_points
        .into_iter()
        .chain(std::iter::once(shard_range.end().to_vec()))
        .enumerate()
    {
        ranges.push(PackedExportByteSplitRange {
            shard_index,
            split_index,
            start_key: std::mem::replace(&mut start_key, end_key.clone()),
            end_key,
        });
    }
}

fn byte_split_points_for_shard(
    table_prefix: &[u8],
    shard_range: &TableRowKeyRange,
    max_split_points: usize,
    row_key_kind: PackedExportRowKeyKind,
    previous_exact_int_span: Option<u64>,
) -> Result<Vec<Vec<u8>>> {
    let points = row_key_int_split_points(
        table_prefix,
        shard_range,
        max_split_points,
        row_key_kind,
        previous_exact_int_span,
    );
    if !points.is_empty() {
        return Ok(points);
    }
    lexicographic_byte_split_points(shard_range.start(), shard_range.end(), max_split_points)
}

// TiDB datum::INT_FLAG stores i64 as sign-flipped big-endian bytes, so
// logical zero is the first ordinary positive handle boundary.
const ORDERED_I64_ZERO: u64 = 0x8000_0000_0000_0000;
const INT_HANDLE_PAYLOAD_LEN: usize = 8;
const INT_HANDLE_POSITIVE_WINDOW_PER_RANGE: u64 = 1_000_000;

// Prefer splitting inside the first integer payload when shard bounds expose
// it. This avoids empty ranges before the datum flag/prefix while keeping the
// plan no-prepass: all inputs are table and shard bounds.
fn row_key_int_split_points(
    table_prefix: &[u8],
    shard_range: &TableRowKeyRange,
    max_split_points: usize,
    row_key_kind: PackedExportRowKeyKind,
    previous_exact_span: Option<u64>,
) -> Vec<Vec<u8>> {
    if max_split_points == 0 {
        return Vec::new();
    }
    let Some(lower) = first_int_lower(table_prefix, shard_range.start(), row_key_kind) else {
        return Vec::new();
    };
    let Some(upper) = first_int_upper(
        table_prefix,
        shard_range,
        row_key_kind,
        previous_exact_span,
        max_split_points,
    ) else {
        return Vec::new();
    };
    let key_prefix = first_int_key_prefix(table_prefix, row_key_kind);
    ordered_u64_split_points(&key_prefix, lower, upper, max_split_points)
        .into_iter()
        .filter(|point| {
            shard_range.start() < point.as_slice() && point.as_slice() < shard_range.end()
        })
        .collect()
}

fn first_int_lower(
    table_prefix: &[u8],
    start: &[u8],
    row_key_kind: PackedExportRowKeyKind,
) -> Option<u64> {
    if start == table_prefix && row_key_kind.can_infer_full_prefix_zero_lower() {
        return Some(ORDERED_I64_ZERO);
    }
    read_first_int_payload(table_prefix, start, row_key_kind)
}

fn first_int_upper(
    table_prefix: &[u8],
    shard_range: &TableRowKeyRange,
    row_key_kind: PackedExportRowKeyKind,
    previous_exact_span: Option<u64>,
    max_split_points: usize,
) -> Option<u64> {
    if let Some(upper) = read_first_int_payload(table_prefix, shard_range.end(), row_key_kind) {
        return Some(upper);
    }
    if shard_range.end().starts_with(table_prefix) {
        return None;
    }
    let lower = first_int_tail_lower(table_prefix, shard_range, row_key_kind)?;
    match row_key_kind {
        PackedExportRowKeyKind::CommonHandle | PackedExportRowKeyKind::CommonHandleFirstInt => {
            common_handle_tail_upper(lower, previous_exact_span)
        }
        PackedExportRowKeyKind::IntHandle => int_handle_tail_upper(
            lower,
            previous_exact_span,
            max_split_points.saturating_add(1),
        ),
    }
}

fn first_int_tail_lower(
    table_prefix: &[u8],
    shard_range: &TableRowKeyRange,
    row_key_kind: PackedExportRowKeyKind,
) -> Option<u64> {
    if shard_range.start() == table_prefix && row_key_kind.can_infer_full_prefix_zero_lower() {
        return Some(ORDERED_I64_ZERO);
    }
    read_first_int_payload(table_prefix, shard_range.start(), row_key_kind)
}

fn exact_first_int_span(
    table_prefix: &[u8],
    shard_range: &TableRowKeyRange,
    row_key_kind: PackedExportRowKeyKind,
) -> Option<u64> {
    let lower = first_int_lower(table_prefix, shard_range.start(), row_key_kind)?;
    let upper = read_first_int_payload(table_prefix, shard_range.end(), row_key_kind)?;
    upper.checked_sub(lower).filter(|span| *span > 1)
}

fn read_first_int_payload(
    table_prefix: &[u8],
    key: &[u8],
    row_key_kind: PackedExportRowKeyKind,
) -> Option<u64> {
    let payload_start = match row_key_kind {
        PackedExportRowKeyKind::CommonHandle | PackedExportRowKeyKind::CommonHandleFirstInt => {
            common_handle_int_payload_start(table_prefix, key)?
        }
        PackedExportRowKeyKind::IntHandle => int_handle_payload_start(table_prefix, key)?,
    };
    let payload_end = payload_start + INT_HANDLE_PAYLOAD_LEN;
    let payload = key.get(payload_start..payload_end)?.try_into().ok()?;
    Some(u64::from_be_bytes(payload))
}

fn common_handle_int_payload_start(table_prefix: &[u8], key: &[u8]) -> Option<usize> {
    if !key.starts_with(table_prefix) || key.get(table_prefix.len()).copied() != Some(INT_FLAG) {
        return None;
    }
    Some(table_prefix.len() + 1)
}

fn int_handle_payload_start(table_prefix: &[u8], key: &[u8]) -> Option<usize> {
    key.starts_with(table_prefix).then_some(table_prefix.len())
}

fn first_int_key_prefix(table_prefix: &[u8], row_key_kind: PackedExportRowKeyKind) -> Vec<u8> {
    let mut key_prefix = table_prefix.to_vec();
    if row_key_kind.is_common_handle() {
        key_prefix.push(INT_FLAG);
    }
    key_prefix
}

fn common_handle_tail_upper(lower: u64, previous_exact_span: Option<u64>) -> Option<u64> {
    if let Some(span) = previous_exact_span.filter(|span| *span > 1) {
        return lower.checked_add(span);
    }
    let low_byte_tail = 0x100 - (lower & 0xff);
    lower.checked_add(low_byte_tail.max(4))
}

fn int_handle_tail_upper(
    lower: u64,
    previous_exact_span: Option<u64>,
    target_range_count: usize,
) -> Option<u64> {
    if let Some(span) = previous_exact_span.filter(|span| *span > 1) {
        return lower.checked_add(span);
    }
    let range_count = u64::try_from(target_range_count).ok()?;
    let span = range_count.checked_mul(INT_HANDLE_POSITIVE_WINDOW_PER_RANGE)?;
    lower.checked_add(span)
}

fn ordered_u64_split_points(
    key_prefix: &[u8],
    lower_exclusive: u64,
    upper_exclusive: u64,
    max_split_points: usize,
) -> Vec<Vec<u8>> {
    let Some(available) = upper_exclusive
        .checked_sub(lower_exclusive)
        .and_then(|span| span.checked_sub(1))
    else {
        return Vec::new();
    };
    let wanted = max_split_points.min(usize::try_from(available).unwrap_or(usize::MAX));
    (1..=wanted)
        .map(|ordinal| {
            let position = (ordinal as u128) * (u128::from(available) + 1) / (wanted as u128 + 1);
            let encoded = lower_exclusive + u64::try_from(position).unwrap();
            let mut point = Vec::with_capacity(key_prefix.len() + INT_HANDLE_PAYLOAD_LEN);
            point.extend_from_slice(key_prefix);
            point.extend_from_slice(&encoded.to_be_bytes());
            point
        })
        .collect()
}

fn lexicographic_byte_split_points(
    start: &[u8],
    end: &[u8],
    max_split_points: usize,
) -> Result<Vec<Vec<u8>>> {
    if start >= end {
        return Err(
            ErrorKind::RawMessage("cannot byte-split an empty key range".to_string()).into(),
        );
    }
    if max_split_points == 0 {
        return Ok(Vec::new());
    }

    let prefix_len = common_prefix_len(start, end);
    let Some(upper_byte) = end.get(prefix_len).copied() else {
        return Ok(Vec::new());
    };
    let Some(first_candidate) = first_split_candidate_byte(start.get(prefix_len).copied()) else {
        return Ok(Vec::new());
    };
    let Some(last_candidate) = last_split_candidate_byte(end, prefix_len, upper_byte) else {
        return Ok(Vec::new());
    };
    if first_candidate > last_candidate {
        return Ok(Vec::new());
    }

    let prefix = &start[..prefix_len];
    let available = usize::from(last_candidate - first_candidate) + 1;
    let wanted = max_split_points.min(available);
    let mut points = Vec::with_capacity(wanted);
    for split_ordinal in 1..=wanted {
        let position = split_ordinal * (available + 1) / (wanted + 1);
        let offset =
            u8::try_from(position - 1).with_context("failed to choose byte split point offset")?;
        let candidate_byte = first_candidate.checked_add(offset).ok_or_else(|| {
            ErrorKind::RawMessage("failed to choose byte split point byte".to_string())
        })?;
        let mut point = prefix.to_vec();
        point.push(candidate_byte);
        if start < point.as_slice() && point.as_slice() < end {
            points.push(point);
        }
    }
    Ok(points)
}

fn common_prefix_len(left: &[u8], right: &[u8]) -> usize {
    left.iter()
        .zip(right)
        .take_while(|(left, right)| left == right)
        .count()
}

fn first_split_candidate_byte(lower_byte: Option<u8>) -> Option<u8> {
    match lower_byte {
        Some(byte) => byte.checked_add(1),
        None => Some(0),
    }
}

fn last_split_candidate_byte(end: &[u8], prefix_len: usize, upper_byte: u8) -> Option<u8> {
    if end.len() > prefix_len + 1 {
        Some(upper_byte)
    } else {
        upper_byte.checked_sub(1)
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
