// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::sync::Arc;
#[cfg(test)]
use std::time::{Duration, Instant};

use collections::HashSet;
use schema::schema::{ColumnInfo, TableInfo, convert_column_infos_to_tipb};
use tidb_query_datatype::{
    FieldTypeFlag,
    codec::{
        Datum, datum,
        table::{
            PREFIX_LEN, check_record_key, cut_row_from_slice, decode_col_value, decode_int_handle,
        },
    },
    expr::EvalContext,
};
use tikv_util::codec::BytesSlice;

use crate::{ErrorKind, Result};

/// Decode TiDB record KV pairs into ordered column values for export.
#[derive(Clone)]
pub struct ExportRowSchema {
    pub(crate) columns: Vec<ColumnInfo>,
    tipb_columns: Arc<[tipb::ColumnInfo]>,
    column_id_set: HashSet<i64>,
    pk_handle_column_id: Option<i64>,
    common_handle_columns: Vec<CommonHandleColumn>,
}

#[derive(Clone)]
struct CommonHandleColumn {
    id: i64,
    tipb_index: usize,
}

struct CommonHandleDatums {
    datums: Vec<Datum>,
}

impl CommonHandleDatums {
    fn with_capacity(capacity: usize) -> Self {
        Self {
            datums: Vec::with_capacity(capacity),
        }
    }

    fn clear(&mut self) {
        self.datums.clear();
    }

    fn push(&mut self, datum: Datum) {
        self.datums.push(datum);
    }

    fn get(&self, columns: &[CommonHandleColumn], column_id: i64) -> Option<&Datum> {
        columns
            .iter()
            .zip(self.datums.iter())
            .find_map(|(column, datum)| (column.id == column_id).then_some(datum))
    }
}

struct RowDecodeScratch {
    eval_ctx: EvalContext,
    common_handle: CommonHandleDatums,
}

impl RowDecodeScratch {
    fn new(common_handle_capacity: usize) -> Self {
        Self {
            eval_ctx: EvalContext::default(),
            common_handle: CommonHandleDatums::with_capacity(common_handle_capacity),
        }
    }

    fn prepare_next_row(&mut self) {
        self.common_handle.clear();
        self.eval_ctx.warnings.warning_cnt = 0;
        self.eval_ctx.warnings.warnings.clear();
    }
}

/// Stateful row decoder that reuses per-row decode scratch inside one scan.
pub(crate) struct ExportRowDecoder {
    schema: ExportRowSchema,
    scratch: RowDecodeScratch,
}

impl ExportRowDecoder {
    fn new(schema: ExportRowSchema) -> Self {
        let common_handle_capacity = schema.common_handle_columns.len();
        Self {
            schema,
            scratch: RowDecodeScratch::new(common_handle_capacity),
        }
    }

    pub(crate) fn schema(&self) -> &ExportRowSchema {
        &self.schema
    }

    pub(crate) fn decode_record_key_value(
        &mut self,
        key: &[u8],
        value: &[u8],
    ) -> Result<Vec<Datum>> {
        self.schema
            .decode_record_key_value_with_scratch(key, value, &mut self.scratch)
    }

    #[cfg(test)]
    pub(crate) fn decode_record_key_value_for_playground_profile(
        &mut self,
        key: &[u8],
        value: &[u8],
        profile: &mut PlaygroundScanDecodeProfile,
    ) -> Result<Vec<Datum>> {
        self.schema
            .decode_record_key_value_for_playground_profile_with_scratch(
                key,
                value,
                profile,
                &mut self.scratch,
            )
    }
}

/// Test-only CPU timing buckets for a bounded real table scan/decode probe.
#[cfg(test)]
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct PlaygroundScanDecodeProfile {
    pub(crate) row_count: u64,
    pub(crate) key_bytes: u64,
    pub(crate) value_bytes: u64,
    pub(crate) scanner_elapsed: Duration,
    pub(crate) callback_elapsed: Duration,
    pub(crate) keyspace_strip_elapsed: Duration,
    pub(crate) record_key_check_elapsed: Duration,
    pub(crate) row_value_cut_elapsed: Duration,
    pub(crate) row_value_cut_setup_elapsed: Duration,
    pub(crate) row_value_cut_call_elapsed: Duration,
    pub(crate) common_handle_decode_elapsed: Duration,
    pub(crate) int_handle_decode_elapsed: Duration,
    pub(crate) column_materialize_elapsed: Duration,
    pub(crate) column_value_decode_elapsed: Duration,
    pub(crate) column_append_elapsed: Duration,
}

#[cfg(test)]
impl PlaygroundScanDecodeProfile {
    pub(crate) fn scanner_outside_callback_elapsed(&self) -> Duration {
        self.scanner_elapsed.saturating_sub(self.callback_elapsed)
    }

    pub(crate) fn column_materialize_overhead_elapsed(&self) -> Duration {
        self.column_materialize_elapsed
            .saturating_sub(self.column_value_decode_elapsed)
    }
}

impl ExportRowSchema {
    pub fn new(table_info: &TableInfo) -> Result<Self> {
        let all_columns = table_info.cols.clone().ok_or_else(|| {
            ErrorKind::RawMessage(
                format_args!("table {} has no column metadata", table_info.name.o).to_string(),
            )
        })?;
        let mut columns = all_columns.clone();
        columns.retain(|col| !col.hidden);
        columns.sort_by_key(|col| col.offset);

        let tipb_columns: Arc<[tipb::ColumnInfo]> =
            convert_column_infos_to_tipb(&columns, table_info.pk_is_handle)
                .map_err(|e| {
                    ErrorKind::RawMessage(
                        format_args!(
                            "failed to convert table {} columns to tipb: {e}",
                            table_info.name.o
                        )
                        .to_string(),
                    )
                })?
                .into();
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
        let common_handle_columns = if table_info.is_common_handle {
            table_info
                .primary_index_column_ids(&all_columns)?
                .into_iter()
                .map(|column_id| {
                    let tipb_index = tipb_columns
                        .iter()
                        .position(|col| col.get_column_id() == column_id)
                        .ok_or_else(|| {
                            ErrorKind::RawMessage(
                                format_args!(
                                    "missing tipb column for common handle column {}",
                                    column_id
                                )
                                .to_string(),
                            )
                        })?;
                    Ok(CommonHandleColumn {
                        id: column_id,
                        tipb_index,
                    })
                })
                .collect::<Result<Vec<_>>>()?
        } else {
            Vec::new()
        };

        Ok(Self {
            column_id_set: columns.iter().map(|col| col.id).collect(),
            columns,
            tipb_columns,
            pk_handle_column_id,
            common_handle_columns,
        })
    }

    pub(crate) fn into_decoder(self) -> ExportRowDecoder {
        ExportRowDecoder::new(self)
    }

    pub fn decode_record_key_value(&self, key: &[u8], value: &[u8]) -> Result<Vec<Datum>> {
        let mut scratch = RowDecodeScratch::new(self.common_handle_columns.len());
        self.decode_record_key_value_with_scratch(key, value, &mut scratch)
    }

    fn decode_record_key_value_with_scratch(
        &self,
        key: &[u8],
        value: &[u8],
        scratch: &mut RowDecodeScratch,
    ) -> Result<Vec<Datum>> {
        scratch.prepare_next_row();
        check_record_key(key).map_err(|e| {
            ErrorKind::RawMessage(format_args!("record key expected: {e}").to_string())
        })?;
        let row = cut_row_from_slice(value, &self.column_id_set, self.tipb_columns.clone())
            .map_err(|e| {
                ErrorKind::RawMessage(format_args!("failed to cut row: {e}").to_string())
            })?;
        self.decode_common_handle_columns(key, scratch)?;
        let int_handle = if self.pk_handle_column_id.is_some() {
            Some(decode_int_handle(key).map_err(|e| {
                ErrorKind::RawMessage(format_args!("failed to decode int handle: {e}").to_string())
            })?)
        } else {
            None
        };

        self.materialize_decoded_row(row, scratch, int_handle)
    }

    #[cfg(test)]
    fn decode_record_key_value_for_playground_profile_with_scratch(
        &self,
        key: &[u8],
        value: &[u8],
        profile: &mut PlaygroundScanDecodeProfile,
        scratch: &mut RowDecodeScratch,
    ) -> Result<Vec<Datum>> {
        scratch.prepare_next_row();
        let record_key_started = Instant::now();
        check_record_key(key).map_err(|e| {
            ErrorKind::RawMessage(format_args!("record key expected: {e}").to_string())
        })?;
        profile.record_key_check_elapsed += record_key_started.elapsed();

        let cut_started = Instant::now();
        let setup_started = Instant::now();
        let tipb_columns = self.tipb_columns.clone();
        profile.row_value_cut_setup_elapsed += setup_started.elapsed();
        let call_started = Instant::now();
        let row = cut_row_from_slice(value, &self.column_id_set, tipb_columns).map_err(|e| {
            ErrorKind::RawMessage(format_args!("failed to cut row: {e}").to_string())
        })?;
        profile.row_value_cut_call_elapsed += call_started.elapsed();
        profile.row_value_cut_elapsed += cut_started.elapsed();

        let common_handle_started = Instant::now();
        self.decode_common_handle_columns(key, scratch)?;
        profile.common_handle_decode_elapsed += common_handle_started.elapsed();

        let int_handle_started = Instant::now();
        let int_handle = if self.pk_handle_column_id.is_some() {
            Some(decode_int_handle(key).map_err(|e| {
                ErrorKind::RawMessage(format_args!("failed to decode int handle: {e}").to_string())
            })?)
        } else {
            None
        };
        profile.int_handle_decode_elapsed += int_handle_started.elapsed();

        self.materialize_decoded_row_for_playground_profile(row, scratch, int_handle, profile)
    }

    fn materialize_decoded_row(
        &self,
        row: tidb_query_datatype::codec::table::RowColsDict,
        scratch: &mut RowDecodeScratch,
        int_handle: Option<i64>,
    ) -> Result<Vec<Datum>> {
        let mut decoded = Vec::with_capacity(self.columns.len());
        for (column, tipb_column) in self.columns.iter().zip(self.tipb_columns.iter()) {
            let datum = if Some(column.id) == self.pk_handle_column_id {
                Some(column.int_handle_datum(int_handle.expect("pk handle must exist")))
            } else if let Some(datum) = scratch
                .common_handle
                .get(&self.common_handle_columns, column.id)
            {
                Some(datum.clone())
            } else if let Some(raw) = row.get(column.id) {
                let mut raw: BytesSlice<'_> = raw;
                Some(
                    decode_col_value(&mut raw, &mut scratch.eval_ctx, tipb_column).map_err(
                        |e| {
                            ErrorKind::RawMessage(
                                format_args!("failed to decode column {}: {e}", column.name.o)
                                    .to_string(),
                            )
                        },
                    )?,
                )
            } else {
                None
            };
            decoded.push(datum.unwrap_or(Datum::Null));
        }
        Ok(decoded)
    }

    #[cfg(test)]
    fn materialize_decoded_row_for_playground_profile(
        &self,
        row: tidb_query_datatype::codec::table::RowColsDict,
        scratch: &mut RowDecodeScratch,
        int_handle: Option<i64>,
        profile: &mut PlaygroundScanDecodeProfile,
    ) -> Result<Vec<Datum>> {
        let materialize_started = Instant::now();
        let mut decoded = Vec::with_capacity(self.columns.len());
        for (column, tipb_column) in self.columns.iter().zip(self.tipb_columns.iter()) {
            let datum = if Some(column.id) == self.pk_handle_column_id {
                Some(column.int_handle_datum(int_handle.expect("pk handle must exist")))
            } else if let Some(datum) = scratch
                .common_handle
                .get(&self.common_handle_columns, column.id)
            {
                Some(datum.clone())
            } else if let Some(raw) = row.get(column.id) {
                let mut raw: BytesSlice<'_> = raw;
                let decode_started = Instant::now();
                let datum = decode_col_value(&mut raw, &mut scratch.eval_ctx, tipb_column)
                    .map_err(|e| {
                        ErrorKind::RawMessage(
                            format_args!("failed to decode column {}: {e}", column.name.o)
                                .to_string(),
                        )
                    })?;
                profile.column_value_decode_elapsed += decode_started.elapsed();
                Some(datum)
            } else {
                None
            };
            decoded.push(datum.unwrap_or(Datum::Null));
        }
        profile.column_materialize_elapsed += materialize_started.elapsed();
        Ok(decoded)
    }

    pub(crate) fn column_names(&self) -> Vec<String> {
        self.columns
            .iter()
            .map(|column| column.name.o.clone())
            .collect()
    }

    fn decode_common_handle_columns(
        &self,
        key: &[u8],
        scratch: &mut RowDecodeScratch,
    ) -> Result<()> {
        if self.common_handle_columns.is_empty() {
            return Ok(());
        }

        // `decode_record_key_value_with_scratch` checks the record key before
        // this call. Avoid repeating that validation for every common-handle row.
        let mut handle = &key[PREFIX_LEN..];
        for handle_column in &self.common_handle_columns {
            let tipb_column = &self.tipb_columns[handle_column.tipb_index];
            let (raw, remaining) = datum::split_datum(handle, false).map_err(|e| {
                ErrorKind::RawMessage(
                    format_args!("failed to split common handle datum: {e}").to_string(),
                )
            })?;
            let mut raw: BytesSlice<'_> = raw;
            let datum =
                decode_col_value(&mut raw, &mut scratch.eval_ctx, tipb_column).map_err(|e| {
                    ErrorKind::RawMessage(
                        format_args!(
                            "failed to decode common handle column {}: {e}",
                            handle_column.id
                        )
                        .to_string(),
                    )
                })?;
            scratch.common_handle.push(datum);
            handle = remaining;
        }
        Ok(())
    }
}

trait TableInfoExportExt {
    fn primary_index_column_ids(&self, columns: &[ColumnInfo]) -> Result<Vec<i64>>;
}

impl TableInfoExportExt for TableInfo {
    fn primary_index_column_ids(&self, columns: &[ColumnInfo]) -> Result<Vec<i64>> {
        let primary = self
            .index_info
            .as_ref()
            .and_then(|indexes| indexes.iter().find(|idx| idx.is_primary))
            .ok_or_else(|| {
                ErrorKind::RawMessage(
                    format_args!(
                        "table {} is common handle but has no primary index",
                        self.name.o
                    )
                    .to_string(),
                )
            })?;

        primary
            .idx_cols
            .iter()
            .map(|idx_col| {
                let offset = usize::try_from(idx_col.offset).map_err(|_| {
                    ErrorKind::RawMessage(
                        format_args!("invalid primary index offset {}", idx_col.offset).to_string(),
                    )
                })?;
                columns.get(offset).map(|column| column.id).ok_or_else(|| {
                    ErrorKind::RawMessage(
                        format_args!("primary index offset {} out of range", offset).to_string(),
                    )
                    .into()
                })
            })
            .collect()
    }
}

trait ColumnInfoExportExt {
    fn int_handle_datum(&self, handle: i64) -> Datum;
}

impl ColumnInfoExportExt for ColumnInfo {
    fn int_handle_datum(&self, handle: i64) -> Datum {
        if (self.field_type.flag as u32 & FieldTypeFlag::UNSIGNED.bits())
            == FieldTypeFlag::UNSIGNED.bits()
        {
            Datum::U64(handle as u64)
        } else {
            Datum::I64(handle)
        }
    }
}
