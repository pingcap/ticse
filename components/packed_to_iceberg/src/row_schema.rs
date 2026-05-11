// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::sync::Arc;
#[cfg(test)]
use std::time::{Duration, Instant};

#[cfg(test)]
const MATERIALIZE_DETAIL_PROFILE_SAMPLE_STRIDE: u64 = 4096;

use collections::HashSet;
use schema::schema::{ColumnInfo, TableInfo, convert_column_infos_to_tipb};
use tidb_query_datatype::{
    FieldTypeAccessor, FieldTypeFlag, FieldTypeTp,
    codec::{
        Datum,
        datum::{self, DatumDecoder},
        mysql::{Duration as MysqlDuration, Enum as MysqlEnum, Set as MysqlSet, Time, TimeType},
        row::v2::{CODEC_VERSION as ROW_V2_CODEC_VERSION, RowSlice, V1CompatibleEncoder},
        table::{PREFIX_LEN, RowColsDict, check_record_key, cut_row_from_slice, decode_int_handle},
    },
    expr::EvalContext,
};
use tikv_util::{buffer_vec::BufferVec, codec::BytesSlice};

use crate::{ErrorKind, Result, export::ExportColumns};

/// Decode TiDB record KV pairs into ordered column values for export.
#[derive(Clone)]
pub struct ExportRowSchema {
    pub(crate) columns: Vec<ColumnInfo>,
    tipb_columns: Arc<[tipb::ColumnInfo]>,
    column_id_set: HashSet<i64>,
    pk_handle_column_id: Option<i64>,
    common_handle_columns: Vec<CommonHandleColumn>,
    column_sources: Vec<ExportColumnSource>,
}

#[derive(Clone)]
struct CommonHandleColumn {
    id: i64,
    output_index: usize,
    tipb_index: usize,
}

#[derive(Clone)]
enum ExportColumnSource {
    IntHandle {
        output_index: usize,
    },
    CommonHandle {
        handle_index: usize,
    },
    RowValue {
        output_index: usize,
        tipb_index: usize,
        column_id: i64,
    },
}

impl ExportColumnSource {
    #[cfg(test)]
    fn is_row_value(&self) -> bool {
        matches!(self, ExportColumnSource::RowValue { .. })
    }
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

    #[inline]
    fn get(&self, index: usize) -> Option<&Datum> {
        self.datums.get(index)
    }
}

struct RowDecodeScratch {
    eval_ctx: EvalContext,
    common_handle: CommonHandleDatums,
    v2_datum_buffer: Vec<u8>,
}

impl RowDecodeScratch {
    fn new(common_handle_capacity: usize) -> Self {
        Self {
            eval_ctx: EvalContext::default(),
            common_handle: CommonHandleDatums::with_capacity(common_handle_capacity),
            v2_datum_buffer: Vec::new(),
        }
    }

    fn prepare_next_row(&mut self) {
        self.common_handle.clear();
        self.v2_datum_buffer.clear();
        self.eval_ctx.warnings.warning_cnt = 0;
        self.eval_ctx.warnings.warnings.clear();
    }
}

// Row-format-v2 can be decoded column-by-column from borrowed row bytes;
// row-format-v1 keeps the owned dictionary path because its slices point into
// the owned row buffer.
enum RowValueSource<'a> {
    V1(RowColsDict),
    V2(RowSlice<'a>),
}

#[cfg(test)]
enum RowValueBytes<'a> {
    V1(BytesSlice<'a>),
    V2(&'a [u8]),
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

    pub(crate) fn append_record_key_value_to_columns(
        &mut self,
        key: &[u8],
        value: &[u8],
        columns: &mut ExportColumns,
    ) -> Result<()> {
        self.schema.append_record_key_value_to_columns_with_scratch(
            key,
            value,
            &mut self.scratch,
            columns,
        )
    }

    #[cfg(test)]
    pub(crate) fn append_record_key_value_to_columns_for_playground_profile(
        &mut self,
        key: &[u8],
        value: &[u8],
        columns: &mut ExportColumns,
        profile: &mut PlaygroundScanDecodeProfile,
    ) -> Result<()> {
        self.schema
            .append_record_key_value_to_columns_for_playground_profile_with_scratch(
                key,
                value,
                columns,
                profile,
                &mut self.scratch,
            )
    }
}

/// Amount of per-row decode instrumentation used by the real TPCC playground.
#[cfg(test)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum PlaygroundScanDecodeProfileMode {
    Detailed,
    OuterOnly,
}

#[cfg(test)]
impl Default for PlaygroundScanDecodeProfileMode {
    fn default() -> Self {
        Self::Detailed
    }
}

#[cfg(test)]
impl PlaygroundScanDecodeProfileMode {
    pub(crate) fn label(self) -> &'static str {
        match self {
            Self::Detailed => "detailed",
            Self::OuterOnly => "outer_only",
        }
    }

    fn records_inner_materialize_detail(self) -> bool {
        matches!(self, Self::Detailed)
    }
}

/// Test-only CPU timing buckets for a bounded real table scan/decode probe.
#[cfg(test)]
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct PlaygroundScanDecodeProfile {
    pub(crate) mode: PlaygroundScanDecodeProfileMode,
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
    pub(crate) row_cols_dict_get_elapsed: Duration,
    pub(crate) column_value_decode_elapsed: Duration,
    pub(crate) row_value_v2_conversion_sampled_elapsed: Duration,
    pub(crate) row_value_v2_conversion_sampled_values: u64,
    pub(crate) row_value_v2_conversion_values: u64,
    pub(crate) row_value_datum_decode_sampled_elapsed: Duration,
    pub(crate) row_value_datum_decode_sampled_values: u64,
    pub(crate) row_value_datum_decode_values: u64,
    pub(crate) common_handle_materialize_sampled_elapsed: Duration,
    pub(crate) common_handle_materialize_sampled_values: u64,
    pub(crate) common_handle_materialize_values: u64,
    pub(crate) int_handle_materialize_sampled_elapsed: Duration,
    pub(crate) int_handle_materialize_sampled_values: u64,
    pub(crate) int_handle_materialize_values: u64,
    pub(crate) column_direct_push_sampled_elapsed: Duration,
    pub(crate) column_direct_push_sampled_values: u64,
    pub(crate) column_direct_push_values: u64,
    pub(crate) row_value_direct_push_sampled_elapsed: Duration,
    pub(crate) row_value_direct_push_sampled_values: u64,
    pub(crate) row_value_direct_push_values: u64,
    pub(crate) handle_direct_push_sampled_elapsed: Duration,
    pub(crate) handle_direct_push_sampled_values: u64,
    pub(crate) handle_direct_push_values: u64,
    pub(crate) column_append_elapsed: Duration,
    pub(crate) column_append_shape_check_elapsed: Duration,
    pub(crate) column_append_value_push_elapsed: Duration,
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

    pub(crate) fn column_materialize_non_lookup_overhead_elapsed(&self) -> Duration {
        self.column_materialize_overhead_elapsed()
            .saturating_sub(self.row_cols_dict_get_elapsed)
    }

    pub(crate) fn row_value_v2_conversion_estimated_elapsed(&self) -> Duration {
        scaled_profile_duration(
            self.row_value_v2_conversion_sampled_elapsed,
            self.row_value_v2_conversion_values,
            self.row_value_v2_conversion_sampled_values,
        )
    }

    pub(crate) fn row_value_datum_decode_estimated_elapsed(&self) -> Duration {
        scaled_profile_duration(
            self.row_value_datum_decode_sampled_elapsed,
            self.row_value_datum_decode_values,
            self.row_value_datum_decode_sampled_values,
        )
    }

    pub(crate) fn column_value_decode_unattributed_elapsed(&self) -> Duration {
        self.column_value_decode_elapsed
            .saturating_sub(self.row_value_v2_conversion_estimated_elapsed())
            .saturating_sub(self.row_value_datum_decode_estimated_elapsed())
    }

    pub(crate) fn common_handle_materialize_estimated_elapsed(&self) -> Duration {
        scaled_profile_duration(
            self.common_handle_materialize_sampled_elapsed,
            self.common_handle_materialize_values,
            self.common_handle_materialize_sampled_values,
        )
    }

    pub(crate) fn int_handle_materialize_estimated_elapsed(&self) -> Duration {
        scaled_profile_duration(
            self.int_handle_materialize_sampled_elapsed,
            self.int_handle_materialize_values,
            self.int_handle_materialize_sampled_values,
        )
    }

    pub(crate) fn handle_materialize_estimated_elapsed(&self) -> Duration {
        self.common_handle_materialize_estimated_elapsed()
            .saturating_add(self.int_handle_materialize_estimated_elapsed())
    }

    pub(crate) fn column_direct_push_estimated_elapsed(&self) -> Duration {
        scaled_profile_duration(
            self.column_direct_push_sampled_elapsed,
            self.column_direct_push_values,
            self.column_direct_push_sampled_values,
        )
    }

    pub(crate) fn row_value_direct_push_estimated_elapsed(&self) -> Duration {
        scaled_profile_duration(
            self.row_value_direct_push_sampled_elapsed,
            self.row_value_direct_push_values,
            self.row_value_direct_push_sampled_values,
        )
    }

    pub(crate) fn handle_direct_push_estimated_elapsed(&self) -> Duration {
        scaled_profile_duration(
            self.handle_direct_push_sampled_elapsed,
            self.handle_direct_push_values,
            self.handle_direct_push_sampled_values,
        )
    }

    pub(crate) fn materialize_unattributed_after_direct_push_estimate_elapsed(&self) -> Duration {
        self.column_materialize_non_lookup_overhead_elapsed()
            .saturating_sub(self.column_direct_push_estimated_elapsed())
    }

    pub(crate) fn materialize_control_flow_estimated_elapsed(&self) -> Duration {
        self.materialize_unattributed_after_direct_push_estimate_elapsed()
            .saturating_sub(self.handle_materialize_estimated_elapsed())
    }

    pub(crate) fn records_inner_materialize_detail(&self) -> bool {
        self.mode.records_inner_materialize_detail()
    }

    fn should_sample_materialize_detail(&self) -> bool {
        self.records_inner_materialize_detail()
            && self.row_count % MATERIALIZE_DETAIL_PROFILE_SAMPLE_STRIDE == 0
    }

    fn record_direct_push_value(&mut self, source: &ExportColumnSource) {
        self.column_direct_push_values += 1;
        if source.is_row_value() {
            self.row_value_direct_push_values += 1;
        } else {
            self.handle_direct_push_values += 1;
        }
    }

    fn record_direct_push_sample(&mut self, source: &ExportColumnSource, elapsed: Duration) {
        self.column_direct_push_sampled_elapsed += elapsed;
        self.column_direct_push_sampled_values += 1;
        if source.is_row_value() {
            self.row_value_direct_push_sampled_elapsed += elapsed;
            self.row_value_direct_push_sampled_values += 1;
        } else {
            self.handle_direct_push_sampled_elapsed += elapsed;
            self.handle_direct_push_sampled_values += 1;
        }
    }

    pub(crate) fn column_append_other_overhead_elapsed(&self) -> Duration {
        self.column_append_elapsed
            .saturating_sub(self.column_append_shape_check_elapsed)
            .saturating_sub(self.column_append_value_push_elapsed)
    }
}

#[cfg(test)]
fn scaled_profile_duration(elapsed: Duration, numerator: u64, denominator: u64) -> Duration {
    if numerator == 0 || denominator == 0 {
        return Duration::ZERO;
    }
    let nanos = elapsed.as_nanos().saturating_mul(numerator as u128) / denominator as u128;
    Duration::from_nanos(nanos.min(u64::MAX as u128) as u64)
}

#[cfg(test)]
fn profile_timer_overhead() -> Duration {
    let started = Instant::now();
    started.elapsed()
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
                    let output_index = columns
                        .iter()
                        .position(|col| col.id == column_id)
                        .ok_or_else(|| {
                            ErrorKind::RawMessage(
                                format_args!(
                                    "missing visible column for common handle column {}",
                                    column_id
                                )
                                .to_string(),
                            )
                        })?;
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
                        output_index,
                        tipb_index,
                    })
                })
                .collect::<Result<Vec<_>>>()?
        } else {
            Vec::new()
        };
        let column_sources = Self::build_column_sources(
            &columns,
            &tipb_columns,
            pk_handle_column_id,
            &common_handle_columns,
        )?;

        Ok(Self {
            column_id_set: columns.iter().map(|col| col.id).collect(),
            columns,
            tipb_columns,
            pk_handle_column_id,
            common_handle_columns,
            column_sources,
        })
    }

    fn build_column_sources(
        columns: &[ColumnInfo],
        tipb_columns: &[tipb::ColumnInfo],
        pk_handle_column_id: Option<i64>,
        common_handle_columns: &[CommonHandleColumn],
    ) -> Result<Vec<ExportColumnSource>> {
        columns
            .iter()
            .enumerate()
            .map(|(output_index, column)| {
                if Some(column.id) == pk_handle_column_id {
                    return Ok(ExportColumnSource::IntHandle { output_index });
                }
                if let Some(handle_index) = common_handle_columns
                    .iter()
                    .position(|handle_column| handle_column.id == column.id)
                {
                    return Ok(ExportColumnSource::CommonHandle { handle_index });
                }
                let tipb_index = tipb_columns
                    .iter()
                    .position(|tipb_column| tipb_column.get_column_id() == column.id)
                    .ok_or_else(|| {
                        ErrorKind::RawMessage(
                            format_args!("missing tipb column for column {}", column.name.o)
                                .to_string(),
                        )
                    })?;
                Ok(ExportColumnSource::RowValue {
                    output_index,
                    tipb_index,
                    column_id: column.id,
                })
            })
            .collect()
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
        let row = self.row_value_source(value)?;
        self.decode_common_handle_columns(key, scratch)?;
        let int_handle = self.decode_int_handle_if_needed(key)?;

        self.materialize_decoded_row(row, scratch, int_handle)
    }

    fn append_record_key_value_to_columns_with_scratch(
        &self,
        key: &[u8],
        value: &[u8],
        scratch: &mut RowDecodeScratch,
        columns: &mut ExportColumns,
    ) -> Result<()> {
        scratch.prepare_next_row();
        check_record_key(key).map_err(|e| {
            ErrorKind::RawMessage(format_args!("record key expected: {e}").to_string())
        })?;
        let row = self.row_value_source(value)?;
        self.decode_common_handle_columns(key, scratch)?;
        let int_handle = self.decode_int_handle_if_needed(key)?;

        self.append_decoded_row(row, scratch, int_handle, columns)
    }

    fn decode_int_handle_if_needed(&self, key: &[u8]) -> Result<Option<i64>> {
        if self.pk_handle_column_id.is_none() {
            return Ok(None);
        }
        decode_int_handle(key).map(Some).map_err(|e| {
            ErrorKind::RawMessage(format_args!("failed to decode int handle: {e}").to_string())
                .into()
        })
    }

    #[cfg(test)]
    fn append_record_key_value_to_columns_for_playground_profile_with_scratch(
        &self,
        key: &[u8],
        value: &[u8],
        columns: &mut ExportColumns,
        profile: &mut PlaygroundScanDecodeProfile,
        scratch: &mut RowDecodeScratch,
    ) -> Result<()> {
        scratch.prepare_next_row();
        let record_key_started = Instant::now();
        check_record_key(key).map_err(|e| {
            ErrorKind::RawMessage(format_args!("record key expected: {e}").to_string())
        })?;
        profile.record_key_check_elapsed += record_key_started.elapsed();

        let cut_started = Instant::now();
        let setup_started = Instant::now();
        profile.row_value_cut_setup_elapsed += setup_started.elapsed();
        let call_started = Instant::now();
        let row = self.row_value_source(value)?;
        profile.row_value_cut_call_elapsed += call_started.elapsed();
        profile.row_value_cut_elapsed += cut_started.elapsed();

        let common_handle_started = Instant::now();
        self.decode_common_handle_columns(key, scratch)?;
        profile.common_handle_decode_elapsed += common_handle_started.elapsed();

        let int_handle_started = Instant::now();
        let int_handle = self.decode_int_handle_if_needed(key)?;
        profile.int_handle_decode_elapsed += int_handle_started.elapsed();

        if profile.records_inner_materialize_detail() {
            self.append_decoded_row_for_playground_profile(
                row, scratch, int_handle, columns, profile,
            )
        } else {
            self.append_decoded_row_for_playground_outer_profile(
                row, scratch, int_handle, columns, profile,
            )
        }
    }

    fn row_value_source<'a>(&self, value: &'a [u8]) -> Result<RowValueSource<'a>> {
        if value.first() == Some(&ROW_V2_CODEC_VERSION) {
            return RowSlice::from_bytes(value)
                .map(RowValueSource::V2)
                .map_err(|e| {
                    ErrorKind::RawMessage(format_args!("failed to cut row: {e}").to_string()).into()
                });
        }
        cut_row_from_slice(value, &self.column_id_set, self.tipb_columns.clone())
            .map(RowValueSource::V1)
            .map_err(|e| {
                ErrorKind::RawMessage(format_args!("failed to cut row: {e}").to_string()).into()
            })
    }

    fn materialize_decoded_row(
        &self,
        row: RowValueSource<'_>,
        scratch: &mut RowDecodeScratch,
        int_handle: Option<i64>,
    ) -> Result<Vec<Datum>> {
        let mut decoded = Vec::with_capacity(self.column_sources.len());
        for source in &self.column_sources {
            decoded.push(self.materialize_column_source(&row, scratch, int_handle, source)?);
        }
        Ok(decoded)
    }

    fn append_decoded_row(
        &self,
        row: RowValueSource<'_>,
        scratch: &mut RowDecodeScratch,
        int_handle: Option<i64>,
        columns: &mut ExportColumns,
    ) -> Result<()> {
        self.validate_export_columns_shape(columns)?;
        let mut appended_columns = 0;
        let result = (|| {
            for (destination_index, source) in self.column_sources.iter().enumerate() {
                let datum = self.materialize_column_source(&row, scratch, int_handle, source)?;
                columns.columns[destination_index].values.push(datum);
                appended_columns += 1;
            }
            Ok(())
        })();
        if result.is_err() {
            rollback_appended_columns(columns, appended_columns);
        }
        result
    }

    fn validate_export_columns_shape(&self, columns: &ExportColumns) -> Result<()> {
        if columns.columns.len() != self.column_sources.len() {
            return Err(ErrorKind::RawMessage(
                format_args!(
                    "decoded row has {} values but export batch has {} columns",
                    self.column_sources.len(),
                    columns.columns.len()
                )
                .to_string(),
            )
            .into());
        }
        Ok(())
    }

    #[inline]
    fn materialize_column_source(
        &self,
        row: &RowValueSource<'_>,
        scratch: &mut RowDecodeScratch,
        int_handle: Option<i64>,
        source: &ExportColumnSource,
    ) -> Result<Datum> {
        match source {
            ExportColumnSource::IntHandle { output_index } => {
                let column = &self.columns[*output_index];
                Ok(column.int_handle_datum(int_handle.expect("pk handle must exist")))
            }
            ExportColumnSource::CommonHandle { handle_index } => {
                self.common_handle_datum(scratch, *handle_index)
            }
            ExportColumnSource::RowValue {
                output_index,
                tipb_index,
                column_id,
            } => self.materialize_row_value_column(
                row,
                scratch,
                *output_index,
                *tipb_index,
                *column_id,
            ),
        }
    }

    #[inline]
    fn materialize_row_value_column(
        &self,
        row: &RowValueSource<'_>,
        scratch: &mut RowDecodeScratch,
        output_index: usize,
        tipb_index: usize,
        column_id: i64,
    ) -> Result<Datum> {
        match row {
            RowValueSource::V1(row) => match row.get(column_id) {
                Some(raw) => self.decode_row_value_column(raw, scratch, output_index, tipb_index),
                None => Ok(Datum::Null),
            },
            RowValueSource::V2(row) => self.materialize_v2_row_value_column(
                row,
                scratch,
                output_index,
                tipb_index,
                column_id,
            ),
        }
    }

    #[inline]
    fn materialize_v2_row_value_column(
        &self,
        row: &RowSlice<'_>,
        scratch: &mut RowDecodeScratch,
        output_index: usize,
        tipb_index: usize,
        column_id: i64,
    ) -> Result<Datum> {
        match self.v2_row_value_column(row, output_index, column_id)? {
            Some(raw) => self.decode_v2_row_value_column(raw, scratch, output_index, tipb_index),
            None => Ok(Datum::Null),
        }
    }

    #[inline]
    fn v2_row_value_column<'a>(
        &self,
        row: &'a RowSlice<'_>,
        output_index: usize,
        column_id: i64,
    ) -> Result<Option<&'a [u8]>> {
        row.get(column_id).map_err(|e| {
            ErrorKind::RawMessage(
                format_args!(
                    "failed to find row-format-v2 column {}: {e}",
                    self.columns[output_index].name.o
                )
                .to_string(),
            )
            .into()
        })
    }

    #[inline]
    fn common_handle_datum(
        &self,
        scratch: &RowDecodeScratch,
        handle_index: usize,
    ) -> Result<Datum> {
        scratch
            .common_handle
            .get(handle_index)
            .cloned()
            .ok_or_else(|| {
                ErrorKind::RawMessage(
                    format_args!("missing decoded common handle datum at index {handle_index}")
                        .to_string(),
                )
                .into()
            })
    }

    #[inline]
    fn decode_row_value_column(
        &self,
        raw: BytesSlice<'_>,
        scratch: &mut RowDecodeScratch,
        output_index: usize,
        tipb_index: usize,
    ) -> Result<Datum> {
        self.decode_v1_compatible_row_value_column(
            raw,
            &mut scratch.eval_ctx,
            output_index,
            tipb_index,
        )
    }

    #[inline]
    fn decode_v2_row_value_column(
        &self,
        raw: &[u8],
        scratch: &mut RowDecodeScratch,
        output_index: usize,
        tipb_index: usize,
    ) -> Result<Datum> {
        self.fill_v2_datum_buffer(raw, scratch, output_index, tipb_index)?;
        let raw = scratch.v2_datum_buffer.as_slice();
        self.decode_v1_compatible_row_value_column(
            raw,
            &mut scratch.eval_ctx,
            output_index,
            tipb_index,
        )
    }

    #[inline]
    fn fill_v2_datum_buffer(
        &self,
        raw: &[u8],
        scratch: &mut RowDecodeScratch,
        output_index: usize,
        tipb_index: usize,
    ) -> Result<()> {
        scratch.v2_datum_buffer.clear();
        scratch
            .v2_datum_buffer
            .write_v2_as_datum(raw, &self.tipb_columns[tipb_index])
            .map_err(|e| {
                ErrorKind::RawMessage(
                    format_args!(
                        "failed to convert row-format-v2 column {}: {e}",
                        self.columns[output_index].name.o
                    )
                    .to_string(),
                )
            })?;
        Ok(())
    }

    #[cfg(test)]
    #[inline]
    fn decode_row_value_column_for_playground_profile(
        &self,
        raw: BytesSlice<'_>,
        scratch: &mut RowDecodeScratch,
        output_index: usize,
        tipb_index: usize,
        profile: &mut PlaygroundScanDecodeProfile,
    ) -> Result<Datum> {
        profile.row_value_datum_decode_values += 1;
        if !profile.should_sample_materialize_detail() {
            return self.decode_row_value_column(raw, scratch, output_index, tipb_index);
        }

        let timer_overhead = profile_timer_overhead();
        let started = Instant::now();
        let result = self.decode_row_value_column(raw, scratch, output_index, tipb_index);
        profile.row_value_datum_decode_sampled_elapsed +=
            started.elapsed().saturating_sub(timer_overhead);
        profile.row_value_datum_decode_sampled_values += 1;
        result
    }

    #[cfg(test)]
    #[inline]
    fn decode_v2_row_value_column_for_playground_profile(
        &self,
        raw: &[u8],
        scratch: &mut RowDecodeScratch,
        output_index: usize,
        tipb_index: usize,
        profile: &mut PlaygroundScanDecodeProfile,
    ) -> Result<Datum> {
        profile.row_value_v2_conversion_values += 1;
        profile.row_value_datum_decode_values += 1;
        if !profile.should_sample_materialize_detail() {
            return self.decode_v2_row_value_column(raw, scratch, output_index, tipb_index);
        }

        let convert_timer_overhead = profile_timer_overhead();
        let convert_started = Instant::now();
        let convert_result = self.fill_v2_datum_buffer(raw, scratch, output_index, tipb_index);
        profile.row_value_v2_conversion_sampled_elapsed += convert_started
            .elapsed()
            .saturating_sub(convert_timer_overhead);
        profile.row_value_v2_conversion_sampled_values += 1;
        convert_result?;

        let raw = scratch.v2_datum_buffer.as_slice();
        let decode_timer_overhead = profile_timer_overhead();
        let decode_started = Instant::now();
        let result = self.decode_v1_compatible_row_value_column(
            raw,
            &mut scratch.eval_ctx,
            output_index,
            tipb_index,
        );
        profile.row_value_datum_decode_sampled_elapsed += decode_started
            .elapsed()
            .saturating_sub(decode_timer_overhead);
        profile.row_value_datum_decode_sampled_values += 1;
        result
    }

    #[inline]
    fn decode_v1_compatible_row_value_column(
        &self,
        mut raw: BytesSlice<'_>,
        eval_ctx: &mut EvalContext,
        output_index: usize,
        tipb_index: usize,
    ) -> Result<Datum> {
        let datum = raw
            .read_datum()
            .map_err(|e| self.decode_column_error(output_index, e))?;
        self.unflatten_row_value_datum(datum, eval_ctx, output_index, tipb_index)
    }

    fn unflatten_row_value_datum(
        &self,
        datum: Datum,
        eval_ctx: &mut EvalContext,
        output_index: usize,
        tipb_index: usize,
    ) -> Result<Datum> {
        if matches!(datum, Datum::Null) {
            return Ok(datum);
        }

        let field_type = &self.tipb_columns[tipb_index];
        match field_type.tp() {
            FieldTypeTp::Float => Ok(Datum::F64(f64::from(datum.f64() as f32))),
            FieldTypeTp::Date | FieldTypeTp::NewDate => Time::from_packed_u64(
                eval_ctx,
                datum.u64(),
                TimeType::Date,
                field_type.decimal() as i8,
            )
            .map(Datum::Time)
            .map_err(|e| self.decode_column_error(output_index, e)),
            FieldTypeTp::DateTime => Time::from_packed_u64(
                eval_ctx,
                datum.u64(),
                TimeType::DateTime,
                field_type.decimal() as i8,
            )
            .map(Datum::Time)
            .map_err(|e| self.decode_column_error(output_index, e)),
            FieldTypeTp::Timestamp => Time::from_packed_u64(
                eval_ctx,
                datum.u64(),
                TimeType::Timestamp,
                field_type.decimal() as i8,
            )
            .map(Datum::Time)
            .map_err(|e| self.decode_column_error(output_index, e)),
            FieldTypeTp::Duration => {
                MysqlDuration::from_nanos(datum.i64(), field_type.decimal() as i8)
                    .map(Datum::Dur)
                    .map_err(|e| self.decode_column_error(output_index, e))
            }
            FieldTypeTp::Enum => self.enum_datum(datum, output_index, tipb_index),
            FieldTypeTp::Set => Ok(self.set_datum(datum, tipb_index)),
            FieldTypeTp::Bit
            | FieldTypeTp::Tiny
            | FieldTypeTp::Short
            | FieldTypeTp::Year
            | FieldTypeTp::Int24
            | FieldTypeTp::Long
            | FieldTypeTp::LongLong
            | FieldTypeTp::Double
            | FieldTypeTp::TinyBlob
            | FieldTypeTp::MediumBlob
            | FieldTypeTp::Blob
            | FieldTypeTp::LongBlob
            | FieldTypeTp::VarChar
            | FieldTypeTp::VarString
            | FieldTypeTp::String
            | FieldTypeTp::NewDecimal
            | FieldTypeTp::Json
            | FieldTypeTp::Geometry
            | FieldTypeTp::TiDbVectorFloat32
            | FieldTypeTp::Null
            | FieldTypeTp::Unspecified => Ok(datum),
        }
    }

    fn enum_datum(&self, datum: Datum, output_index: usize, tipb_index: usize) -> Result<Datum> {
        let value = datum.u64();
        let elems = self.tipb_columns[tipb_index].get_elems();
        let name = if value == 0 {
            Vec::new()
        } else {
            let offset = usize::try_from(value - 1).map_err(|e| {
                ErrorKind::RawMessage(
                    format_args!(
                        "failed to decode column {} enum value {value}: {e}",
                        self.columns[output_index].name.o
                    )
                    .to_string(),
                )
            })?;
            elems
                .get(offset)
                .map(|name| name.as_bytes().to_vec())
                .ok_or_else(|| {
                    ErrorKind::RawMessage(
                        format_args!(
                            "failed to decode column {} enum value {value}: only {} element(s) are defined",
                            self.columns[output_index].name.o,
                            elems.len()
                        )
                        .to_string(),
                    )
                })?
        };
        Ok(Datum::Enum(MysqlEnum::new(name, value)))
    }

    fn set_datum(&self, datum: Datum, tipb_index: usize) -> Datum {
        let mut values = BufferVec::new();
        for value in self.tipb_columns[tipb_index].get_elems() {
            values.push(value.as_str());
        }
        Datum::Set(MysqlSet::new(Arc::new(values), datum.u64()))
    }

    fn decode_column_error(
        &self,
        output_index: usize,
        error: impl std::fmt::Display,
    ) -> crate::Error {
        ErrorKind::RawMessage(
            format_args!(
                "failed to decode column {}: {error}",
                self.columns[output_index].name.o
            )
            .to_string(),
        )
        .into()
    }

    #[cfg(test)]
    fn append_decoded_row_for_playground_outer_profile(
        &self,
        row: RowValueSource<'_>,
        scratch: &mut RowDecodeScratch,
        int_handle: Option<i64>,
        columns: &mut ExportColumns,
        profile: &mut PlaygroundScanDecodeProfile,
    ) -> Result<()> {
        let shape_check_started = Instant::now();
        let shape_result = self.validate_export_columns_shape(columns);
        let shape_check_elapsed = shape_check_started.elapsed();
        profile.column_append_shape_check_elapsed += shape_check_elapsed;
        profile.column_append_elapsed += shape_check_elapsed;
        shape_result?;

        let mut appended_columns = 0;
        let materialize_started = Instant::now();
        let result = (|| {
            for (destination_index, source) in self.column_sources.iter().enumerate() {
                let datum = self.materialize_column_source(&row, scratch, int_handle, source)?;
                columns.columns[destination_index].values.push(datum);
                appended_columns += 1;
            }
            Ok(())
        })();
        profile.column_materialize_elapsed += materialize_started.elapsed();
        if result.is_err() {
            rollback_appended_columns(columns, appended_columns);
        }
        result
    }

    #[cfg(test)]
    fn append_decoded_row_for_playground_profile(
        &self,
        row: RowValueSource<'_>,
        scratch: &mut RowDecodeScratch,
        int_handle: Option<i64>,
        columns: &mut ExportColumns,
        profile: &mut PlaygroundScanDecodeProfile,
    ) -> Result<()> {
        let shape_check_started = Instant::now();
        let shape_result = self.validate_export_columns_shape(columns);
        let shape_check_elapsed = shape_check_started.elapsed();
        profile.column_append_shape_check_elapsed += shape_check_elapsed;
        profile.column_append_elapsed += shape_check_elapsed;
        shape_result?;

        let mut appended_columns = 0;
        let should_sample_materialize_detail = profile.should_sample_materialize_detail();
        let materialize_started = Instant::now();
        let result = (|| {
            for (destination_index, source) in self.column_sources.iter().enumerate() {
                let datum = self.materialize_column_source_for_playground_profile(
                    &row, scratch, int_handle, source, profile,
                )?;
                profile.record_direct_push_value(source);
                if should_sample_materialize_detail {
                    let timer_overhead = profile_timer_overhead();
                    let push_started = Instant::now();
                    columns.columns[destination_index].values.push(datum);
                    profile.record_direct_push_sample(
                        source,
                        push_started.elapsed().saturating_sub(timer_overhead),
                    );
                } else {
                    columns.columns[destination_index].values.push(datum);
                }
                appended_columns += 1;
            }
            Ok(())
        })();
        profile.column_materialize_elapsed += materialize_started.elapsed();
        if result.is_err() {
            rollback_appended_columns(columns, appended_columns);
        }
        result
    }

    #[cfg(test)]
    #[inline]
    fn lookup_row_value_for_playground_profile<'a>(
        &self,
        row: &'a RowValueSource<'_>,
        output_index: usize,
        column_id: i64,
    ) -> Result<Option<RowValueBytes<'a>>> {
        match row {
            RowValueSource::V1(row) => Ok(row.get(column_id).map(RowValueBytes::V1)),
            RowValueSource::V2(row) => Ok(self
                .v2_row_value_column(row, output_index, column_id)?
                .map(RowValueBytes::V2)),
        }
    }

    #[cfg(test)]
    #[inline]
    fn materialize_column_source_for_playground_profile(
        &self,
        row: &RowValueSource<'_>,
        scratch: &mut RowDecodeScratch,
        int_handle: Option<i64>,
        source: &ExportColumnSource,
        profile: &mut PlaygroundScanDecodeProfile,
    ) -> Result<Datum> {
        match source {
            ExportColumnSource::RowValue {
                output_index,
                tipb_index,
                column_id,
            } => {
                let lookup_started = Instant::now();
                let raw =
                    self.lookup_row_value_for_playground_profile(row, *output_index, *column_id)?;
                profile.row_cols_dict_get_elapsed += lookup_started.elapsed();
                match raw {
                    Some(RowValueBytes::V1(raw)) => {
                        let decode_started = Instant::now();
                        let datum = self.decode_row_value_column_for_playground_profile(
                            raw,
                            scratch,
                            *output_index,
                            *tipb_index,
                            profile,
                        )?;
                        profile.column_value_decode_elapsed += decode_started.elapsed();
                        Ok(datum)
                    }
                    Some(RowValueBytes::V2(raw)) => {
                        let decode_started = Instant::now();
                        let datum = self.decode_v2_row_value_column_for_playground_profile(
                            raw,
                            scratch,
                            *output_index,
                            *tipb_index,
                            profile,
                        )?;
                        profile.column_value_decode_elapsed += decode_started.elapsed();
                        Ok(datum)
                    }
                    None => Ok(Datum::Null),
                }
            }
            ExportColumnSource::CommonHandle { .. } => self
                .materialize_common_handle_for_playground_profile(
                    row, scratch, int_handle, source, profile,
                ),
            ExportColumnSource::IntHandle { .. } => self
                .materialize_int_handle_for_playground_profile(
                    row, scratch, int_handle, source, profile,
                ),
        }
    }

    #[cfg(test)]
    #[inline]
    fn materialize_common_handle_for_playground_profile(
        &self,
        row: &RowValueSource<'_>,
        scratch: &mut RowDecodeScratch,
        int_handle: Option<i64>,
        source: &ExportColumnSource,
        profile: &mut PlaygroundScanDecodeProfile,
    ) -> Result<Datum> {
        profile.common_handle_materialize_values += 1;
        self.materialize_handle_for_playground_profile(row, scratch, int_handle, source, profile)
    }

    #[cfg(test)]
    #[inline]
    fn materialize_int_handle_for_playground_profile(
        &self,
        row: &RowValueSource<'_>,
        scratch: &mut RowDecodeScratch,
        int_handle: Option<i64>,
        source: &ExportColumnSource,
        profile: &mut PlaygroundScanDecodeProfile,
    ) -> Result<Datum> {
        profile.int_handle_materialize_values += 1;
        self.materialize_handle_for_playground_profile(row, scratch, int_handle, source, profile)
    }

    #[cfg(test)]
    #[inline]
    fn materialize_handle_for_playground_profile(
        &self,
        row: &RowValueSource<'_>,
        scratch: &mut RowDecodeScratch,
        int_handle: Option<i64>,
        source: &ExportColumnSource,
        profile: &mut PlaygroundScanDecodeProfile,
    ) -> Result<Datum> {
        if !profile.should_sample_materialize_detail() {
            return self.materialize_column_source(row, scratch, int_handle, source);
        }

        let timer_overhead = profile_timer_overhead();
        let started = Instant::now();
        let result = self.materialize_column_source(row, scratch, int_handle, source);
        let elapsed = started.elapsed().saturating_sub(timer_overhead);
        match source {
            ExportColumnSource::CommonHandle { .. } => {
                profile.common_handle_materialize_sampled_elapsed += elapsed;
                profile.common_handle_materialize_sampled_values += 1;
            }
            ExportColumnSource::IntHandle { .. } => {
                profile.int_handle_materialize_sampled_elapsed += elapsed;
                profile.int_handle_materialize_sampled_values += 1;
            }
            ExportColumnSource::RowValue { .. } => {}
        }
        result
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
            let (raw, remaining) = datum::split_datum(handle, false).map_err(|e| {
                ErrorKind::RawMessage(
                    format_args!("failed to split common handle datum: {e}").to_string(),
                )
            })?;
            let mut raw: BytesSlice<'_> = raw;
            let datum = raw.read_datum().map_err(|e| {
                ErrorKind::RawMessage(
                    format_args!(
                        "failed to decode common handle column {}: {e}",
                        handle_column.id
                    )
                    .to_string(),
                )
            })?;
            let datum = self.unflatten_row_value_datum(
                datum,
                &mut scratch.eval_ctx,
                handle_column.output_index,
                handle_column.tipb_index,
            )?;
            scratch.common_handle.push(datum);
            handle = remaining;
        }
        Ok(())
    }
}

fn rollback_appended_columns(columns: &mut ExportColumns, appended_columns: usize) {
    for column in columns.columns.iter_mut().take(appended_columns) {
        column.values.pop();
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

#[cfg(test)]
mod tests {
    use tidb_query_datatype::{
        FieldTypeFlag, FieldTypeTp,
        codec::{
            Datum,
            data_type::ScalarValue,
            datum,
            row::v2::encoder_for_test::Column as RowV2Column,
            table::{append_common_handle_row_key, append_row_key, encode_row},
        },
        expr::EvalContext,
    };

    use super::*;
    use crate::{ExportColumns, test_util::*};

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
            schema.decode_record_key_value(&key, &value).unwrap(),
            vec![Datum::I64(7), Datum::Bytes(b"alice".to_vec())]
        );
    }

    #[test]
    fn decode_row_reconstructs_row_format_v2_values() {
        let pk_flag = FieldTypeFlag::PRIMARY_KEY.bits();
        let table = TableInfo {
            pk_is_handle: true,
            ..test_table(vec![
                test_column(1, 0, "id", FieldTypeTp::LongLong, pk_flag),
                test_column(2, 1, "name", FieldTypeTp::VarChar, 0),
                test_column(3, 2, "quantity", FieldTypeTp::LongLong, 0),
                test_column(4, 3, "note", FieldTypeTp::VarChar, 0),
                test_column(5, 4, "missing", FieldTypeTp::VarChar, 0),
            ])
        };
        let schema = ExportRowSchema::new(&table).unwrap();
        let value = encode_row_v2_for_test(vec![
            RowV2Column::new(2, "alice").with_tp(FieldTypeTp::VarChar),
            RowV2Column::new(3, 17).with_tp(FieldTypeTp::LongLong),
            RowV2Column::new(4, ScalarValue::Bytes(None)).with_tp(FieldTypeTp::VarChar),
        ]);
        let mut key = Vec::new();
        append_row_key(&mut key, 42, 7).unwrap();

        assert_eq!(
            schema.decode_record_key_value(&key, &value).unwrap(),
            vec![
                Datum::I64(7),
                Datum::Bytes(b"alice".to_vec()),
                Datum::I64(17),
                Datum::Null,
                Datum::Null,
            ]
        );
    }

    fn row_append_rollback_test_table() -> TableInfo {
        TableInfo {
            pk_is_handle: true,
            ..test_table(vec![
                test_column(
                    1,
                    0,
                    "id",
                    FieldTypeTp::LongLong,
                    FieldTypeFlag::PRIMARY_KEY.bits(),
                ),
                test_column(2, 1, "name", FieldTypeTp::VarChar, 0),
                test_column(3, 2, "unsupported", FieldTypeTp::Enum, 0),
            ])
        }
    }

    #[test]
    fn direct_row_append_rolls_back_partial_values_on_decode_error() {
        let table = row_append_rollback_test_table();
        let row_schema = ExportRowSchema::new(&table).unwrap();
        let mut columns = ExportColumns::from_schema_with_capacity(&row_schema, 2);
        let mut row_decoder = row_schema.into_decoder();

        columns
            .push_visible_key_value_with_decoder(
                &mut row_decoder,
                &visible_test_row_key(1),
                &encode_row_v1_for_test(vec![Datum::Bytes(b"ok".to_vec())], &[2]),
            )
            .unwrap();

        let bad_row =
            encode_row_v1_for_test(vec![Datum::Bytes(b"bad".to_vec()), Datum::I64(1)], &[2, 3]);
        columns
            .push_visible_key_value_with_decoder(
                &mut row_decoder,
                &visible_test_row_key(2),
                &bad_row,
            )
            .unwrap_err();

        assert_eq!(columns.columns[0].values, vec![Datum::I64(1)]);
        assert_eq!(
            columns.columns[1].values,
            vec![Datum::Bytes(b"ok".to_vec())]
        );
        assert_eq!(columns.columns[2].values, vec![Datum::Null]);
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
            schema.decode_record_key_value(&key, &value).unwrap(),
            vec![
                Datum::Bytes(b"acme".to_vec()),
                Datum::I64(9),
                Datum::Bytes(b"bob".to_vec())
            ]
        );
    }
}
