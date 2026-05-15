// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::{Duration, Instant},
};

use api_version::{ApiV2, KvFormat};
use arrow_array::{
    ArrayRef, RecordBatch,
    builder::{
        ArrayBuilder, BooleanBuilder, Date32Builder, Decimal128Builder, Float32Builder,
        Float64Builder, Int64Builder, LargeBinaryBuilder, StringBuilder,
        TimestampMicrosecondBuilder, make_builder,
    },
};
use arrow_schema::DataType as ArrowDataType;
use async_trait::async_trait;
use iceberg::{
    arrow::schema_to_arrow_schema,
    spec::{
        DataContentType as IcebergSpecDataContentType, DataFile as IcebergSpecDataFile,
        DataFileBuilder as IcebergSpecDataFileBuilder, DataFileFormat as IcebergSpecDataFileFormat,
        Struct as IcebergSpecStruct,
    },
};
use kvengine::{ShardMeta, SnapAccess, dfs::FileType};
use kvproto::coprocessor::KeyRange;
use rfstore::store::RegionSnapshot;
use tidb_query_common::storage::Storage;
use tidb_query_datatype::{
    codec::{Datum, table},
    expr::{EvalConfig, EvalContext},
};
use tidb_query_executors::{
    BatchTableScanExecutor,
    interface::{BatchExecuteResult, BatchExecutor},
};
use tikv::{coprocessor::dag::TikvStorage, storage::txn::CloudStore};
use tokio::sync::mpsc;
use txn_types::{TimeStamp, TsSet};

use super::metadata::{IcebergTableLocation, ObjectLocation};
use crate::{
    ErrorKind, IcebergColumn, IcebergColumnBatch, IcebergDataFileFacts, PackedExportTableSchema,
    ParquetDatumExpectation, ResolvedExportTable, Result, ResultContext,
    context::{PackedExportIo, PackedExportMemoryConfig},
    export::{TableRowKeyRange, validate_columnar_shape},
    type_codec::arrow::{
        ArrowColumnCodec, date_days_since_epoch, datetime_micros, decimal_unscaled_i128,
        integer_out_of_range, invalid_decimal_value, required_field_null, unexpected_datum,
    },
};

/// Async sink for decoded row batches emitted by the table-scan decoder.
#[async_trait]
pub(crate) trait DecodedColumnBatchVisitor {
    /// Return the next decoder batch size.
    fn next_decode_batch_rows(&mut self) -> usize;

    /// Handle one decoded batch; return `false` to stop the scan early.
    async fn visit_decoded_column_batch(&mut self, batch: DecodedColumnBatch) -> Result<bool>;
}

/// One decoded table batch, kept column-by-column in export column order.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct DecodedColumnBatch {
    columns: Vec<Vec<Datum>>,
}

impl DecodedColumnBatch {
    pub(crate) fn with_capacity(column_count: usize, row_capacity: usize) -> Self {
        Self {
            columns: (0..column_count)
                .map(|_| Vec::with_capacity(row_capacity))
                .collect(),
        }
    }

    /// Return the number of decoded columns in this batch.
    pub(crate) fn column_count(&self) -> usize {
        self.columns.len()
    }

    /// Return decoded datum columns in export order.
    pub(crate) fn columns(&self) -> &[Vec<Datum>] {
        &self.columns
    }

    pub(crate) fn into_columns(self) -> Vec<Vec<Datum>> {
        self.columns
    }

    /// Return the decoded row count, inferred from the first column.
    pub(crate) fn row_count(&self) -> usize {
        self.columns.first().map(Vec::len).unwrap_or(0)
    }

    pub(crate) fn push(&mut self, column_index: usize, datum: Datum) {
        self.columns[column_index].push(datum);
    }

    pub(crate) fn pop_from_first_columns(&mut self, appended_columns: usize) {
        for column in self.columns.iter_mut().take(appended_columns) {
            column.pop();
        }
    }
}

impl IcebergDataFileFacts {
    /// Promote these persisted object facts into the first metadata-facing
    /// Iceberg data-file description once a fully qualified file location is
    /// known.
    pub fn describe_at_location(&self, location: impl Into<String>) -> Result<IcebergSpecDataFile> {
        let location = location.into();
        if location.is_empty() {
            return Err(ErrorKind::EmptyIcebergValue {
                name: "iceberg data file location",
            }
            .into());
        }

        let record_count = u64::try_from(self.row_count).with_context(format_args!(
            "failed to report iceberg record count for {}",
            self.object_key
        ))?;
        build_iceberg_data_file_descriptor(&location, record_count, self.file_size_bytes)
    }
}

fn build_iceberg_data_file_descriptor(
    location: &str,
    record_count: u64,
    file_size_bytes: u64,
) -> Result<IcebergSpecDataFile> {
    IcebergSpecDataFileBuilder::default()
        .content(IcebergSpecDataContentType::Data)
        .file_path(location.to_owned())
        .file_format(IcebergSpecDataFileFormat::Parquet)
        .partition(IcebergSpecStruct::empty())
        .record_count(record_count)
        .file_size_in_bytes(file_size_bytes)
        .build()
        .map_err(|e| {
            ErrorKind::InvalidIcebergOperation {
                operation: "build iceberg data file",
                reason: format_args!("{location}: {e}").to_string(),
            }
            .into()
        })
}

/// One Arrow record batch plus the immutable table schema it belongs to.
#[derive(Clone, Debug)]
pub(crate) struct PackedArrowBatch {
    schema: Arc<PackedExportTableSchema>,
    record_batch: RecordBatch,
}

impl PackedArrowBatch {
    pub(crate) fn schema(&self) -> &Arc<PackedExportTableSchema> {
        &self.schema
    }

    pub(crate) fn record_batch(&self) -> &RecordBatch {
        &self.record_batch
    }

    pub(crate) fn row_count(&self) -> usize {
        self.record_batch.num_rows()
    }
}

/// Convert a legacy IcebergColumnBatch to an Arrow RecordBatch. The streamed
/// export path builds Arrow arrays during scan and does not use this helper.
pub(crate) fn record_batch_from_iceberg_columns(batch: &IcebergColumnBatch) -> Result<RecordBatch> {
    validate_columnar_shape(&batch.columns)?;
    let iceberg_schema = batch.to_iceberg_schema()?;
    let arrow_schema = Arc::new(
        schema_to_arrow_schema(&iceberg_schema)
            .with_context("failed to convert Iceberg schema to Arrow schema")?,
    );
    let arrays = batch
        .columns
        .iter()
        .zip(arrow_schema.fields().iter())
        .map(|(column, field)| array_from_iceberg_column(column, field))
        .collect::<Result<Vec<_>>>()?;
    RecordBatch::try_new(arrow_schema, arrays)
        .with_context("failed to build Arrow record batch from Iceberg column batch")
}

fn array_from_iceberg_column(
    column: &IcebergColumn,
    field: &arrow_schema::Field,
) -> Result<ArrayRef> {
    let codec = ArrowColumnCodec::from_arrow_field(field)?;
    let mut builder = ArrowColumnBuilder::new(codec, column.values.len());
    builder.append_values(0, &column.values)?;
    Ok(builder.finish())
}

/// Incremental columnar builder that receives decoded TiDB datum columns during
/// scan.
pub(crate) struct ArrowColumnBuilder {
    codec: ArrowColumnCodec,
    builder: Box<dyn ArrayBuilder>,
}

impl ArrowColumnBuilder {
    fn new(codec: ArrowColumnCodec, row_capacity: usize) -> Self {
        let builder = make_builder(codec.data_type(), row_capacity);
        Self { codec, builder }
    }

    fn append_values(&mut self, row_base: usize, values: &[Datum]) -> Result<()> {
        match self.codec.data_type().clone() {
            ArrowDataType::Boolean => {
                let column_name = self.codec.column_name().to_owned();
                let required = self.codec.required();
                let builder =
                    downcast_builder_mut::<BooleanBuilder>(self.builder.as_mut(), "boolean")?;
                for (row_offset, value) in values.iter().enumerate() {
                    let row_idx = row_base + row_offset;
                    if append_null_if_needed(&column_name, required, row_idx, value, || {
                        builder.append_null()
                    })? {
                        continue;
                    }
                    match value {
                        Datum::I64(0) | Datum::U64(0) => builder.append_value(false),
                        Datum::I64(1) | Datum::U64(1) => builder.append_value(true),
                        other => {
                            return Err(unexpected_datum(
                                &column_name,
                                row_idx,
                                ParquetDatumExpectation::Boolean,
                                other,
                            ));
                        }
                    }
                }
                Ok(())
            }
            ArrowDataType::Int64 => {
                let column_name = self.codec.column_name().to_owned();
                let required = self.codec.required();
                let builder = downcast_builder_mut::<Int64Builder>(self.builder.as_mut(), "int64")?;
                for (row_offset, value) in values.iter().enumerate() {
                    let row_idx = row_base + row_offset;
                    if append_null_if_needed(&column_name, required, row_idx, value, || {
                        builder.append_null()
                    })? {
                        continue;
                    }
                    match value {
                        Datum::I64(value) => builder.append_value(*value),
                        Datum::U64(value) => builder
                            .append_value(i64::try_from(*value).map_err(|_| {
                                integer_out_of_range(&column_name, row_idx, *value)
                            })?),
                        Datum::Dur(value) => builder.append_value(value.to_nanos()),
                        other => {
                            return Err(unexpected_datum(
                                &column_name,
                                row_idx,
                                ParquetDatumExpectation::Integer,
                                other,
                            ));
                        }
                    }
                }
                Ok(())
            }
            ArrowDataType::Float32 => {
                let column_name = self.codec.column_name().to_owned();
                let required = self.codec.required();
                let builder =
                    downcast_builder_mut::<Float32Builder>(self.builder.as_mut(), "float32")?;
                for (row_offset, value) in values.iter().enumerate() {
                    let row_idx = row_base + row_offset;
                    if append_null_if_needed(&column_name, required, row_idx, value, || {
                        builder.append_null()
                    })? {
                        continue;
                    }
                    match value {
                        Datum::F64(value) => builder.append_value(*value as f32),
                        other => {
                            return Err(unexpected_datum(
                                &column_name,
                                row_idx,
                                ParquetDatumExpectation::Floating,
                                other,
                            ));
                        }
                    }
                }
                Ok(())
            }
            ArrowDataType::Float64 => {
                let column_name = self.codec.column_name().to_owned();
                let required = self.codec.required();
                let builder =
                    downcast_builder_mut::<Float64Builder>(self.builder.as_mut(), "float64")?;
                for (row_offset, value) in values.iter().enumerate() {
                    let row_idx = row_base + row_offset;
                    if append_null_if_needed(&column_name, required, row_idx, value, || {
                        builder.append_null()
                    })? {
                        continue;
                    }
                    match value {
                        Datum::F64(value) => builder.append_value(*value),
                        other => {
                            return Err(unexpected_datum(
                                &column_name,
                                row_idx,
                                ParquetDatumExpectation::Floating,
                                other,
                            ));
                        }
                    }
                }
                Ok(())
            }
            ArrowDataType::Date32 => {
                let column_name = self.codec.column_name().to_owned();
                let required = self.codec.required();
                let builder =
                    downcast_builder_mut::<Date32Builder>(self.builder.as_mut(), "date32")?;
                for (row_offset, value) in values.iter().enumerate() {
                    let row_idx = row_base + row_offset;
                    if append_null_if_needed(&column_name, required, row_idx, value, || {
                        builder.append_null()
                    })? {
                        continue;
                    }
                    match value {
                        Datum::Time(value) => builder.append_value(date_days_since_epoch(
                            &column_name,
                            row_idx,
                            *value,
                        )?),
                        other => {
                            return Err(unexpected_datum(
                                &column_name,
                                row_idx,
                                ParquetDatumExpectation::Date,
                                other,
                            ));
                        }
                    }
                }
                Ok(())
            }
            ArrowDataType::Timestamp(arrow_schema::TimeUnit::Microsecond, timezone)
                if timezone.is_none() =>
            {
                let column_name = self.codec.column_name().to_owned();
                let required = self.codec.required();
                let builder = downcast_builder_mut::<TimestampMicrosecondBuilder>(
                    self.builder.as_mut(),
                    "timestamp-micros",
                )?;
                for (row_offset, value) in values.iter().enumerate() {
                    let row_idx = row_base + row_offset;
                    if append_null_if_needed(&column_name, required, row_idx, value, || {
                        builder.append_null()
                    })? {
                        continue;
                    }
                    match value {
                        Datum::Time(value) => {
                            builder.append_value(datetime_micros(&column_name, row_idx, *value)?)
                        }
                        other => {
                            return Err(unexpected_datum(
                                &column_name,
                                row_idx,
                                ParquetDatumExpectation::Datetime,
                                other,
                            ));
                        }
                    }
                }
                Ok(())
            }
            ArrowDataType::Utf8 => {
                let column_name = self.codec.column_name().to_owned();
                let required = self.codec.required();
                let builder = downcast_builder_mut::<StringBuilder>(self.builder.as_mut(), "utf8")?;
                for (row_offset, value) in values.iter().enumerate() {
                    let row_idx = row_base + row_offset;
                    if append_null_if_needed(&column_name, required, row_idx, value, || {
                        builder.append_null()
                    })? {
                        continue;
                    }
                    append_string_compatible(builder, &column_name, row_idx, value)?;
                }
                Ok(())
            }
            ArrowDataType::LargeBinary => {
                let column_name = self.codec.column_name().to_owned();
                let required = self.codec.required();
                let builder = downcast_builder_mut::<LargeBinaryBuilder>(
                    self.builder.as_mut(),
                    "large-binary",
                )?;
                for (row_offset, value) in values.iter().enumerate() {
                    let row_idx = row_base + row_offset;
                    if append_null_if_needed(&column_name, required, row_idx, value, || {
                        builder.append_null()
                    })? {
                        continue;
                    }
                    match value {
                        Datum::Bytes(value) => builder.append_value(value.as_slice()),
                        other => {
                            return Err(unexpected_datum(
                                &column_name,
                                row_idx,
                                ParquetDatumExpectation::BinaryCompatible,
                                other,
                            ));
                        }
                    }
                }
                Ok(())
            }
            ArrowDataType::Decimal128(precision, scale) => {
                let column_name = self.codec.column_name().to_owned();
                let required = self.codec.required();
                let builder =
                    downcast_builder_mut::<Decimal128Builder>(self.builder.as_mut(), "decimal128")?;
                for (row_offset, value) in values.iter().enumerate() {
                    let row_idx = row_base + row_offset;
                    if append_null_if_needed(&column_name, required, row_idx, value, || {
                        builder.append_null()
                    })? {
                        continue;
                    }
                    match value {
                        Datum::Dec(value) => builder.append_value(decimal_unscaled_i128(
                            &column_name,
                            row_idx,
                            value,
                            precision.into(),
                            u32::try_from(scale).map_err(|_| {
                                invalid_decimal_value(
                                    &column_name,
                                    row_idx,
                                    value,
                                    "scale cannot be negative",
                                )
                            })?,
                        )?),
                        other => {
                            return Err(unexpected_datum(
                                &column_name,
                                row_idx,
                                ParquetDatumExpectation::Decimal,
                                other,
                            ));
                        }
                    }
                }
                Ok(())
            }
            other => Err(ErrorKind::RawMessage(
                format_args!(
                    "column {} has unsupported Arrow type {other:?} for packed Iceberg export",
                    self.codec.column_name()
                )
                .to_string(),
            )
            .into()),
        }
    }

    fn finish(&mut self) -> ArrayRef {
        self.builder.finish()
    }
}

fn append_null_if_needed(
    column_name: &str,
    required: bool,
    row_idx: usize,
    value: &Datum,
    append_null: impl FnOnce(),
) -> Result<bool> {
    if !matches!(value, Datum::Null) {
        return Ok(false);
    }
    if required {
        return Err(required_field_null(column_name, row_idx));
    }
    append_null();
    Ok(true)
}

fn append_string_compatible(
    builder: &mut StringBuilder,
    column_name: &str,
    row_idx: usize,
    value: &Datum,
) -> Result<()> {
    match value {
        Datum::I64(value) => builder.append_value(value.to_string()),
        Datum::U64(value) => builder.append_value(value.to_string()),
        Datum::F64(value) => builder.append_value(value.to_string()),
        Datum::Dur(value) => builder.append_value(value.to_string()),
        Datum::Bytes(value) => builder.append_value(String::from_utf8_lossy(value)),
        Datum::Dec(value) => builder.append_value(value.to_string()),
        Datum::Time(value) => builder.append_value(value.to_string()),
        Datum::Json(value) => builder.append_value(value.to_string()),
        Datum::VectorFloat32(value) => builder.append_value(value.to_string()),
        Datum::Enum(value) => builder.append_value(value.to_string()),
        Datum::Set(value) => builder.append_value(value.to_string()),
        other => {
            return Err(unexpected_datum(
                column_name,
                row_idx,
                ParquetDatumExpectation::StringCompatible,
                other,
            ));
        }
    }
    Ok(())
}

fn downcast_builder_mut<'a, T: 'static>(
    builder: &'a mut dyn ArrayBuilder,
    expected: &'static str,
) -> Result<&'a mut T> {
    builder
        .as_any_mut()
        .downcast_mut::<T>()
        .ok_or_else(|| builder_mismatch(expected))
}

fn builder_mismatch(expected: &'static str) -> crate::Error {
    ErrorKind::RawMessage(
        format_args!("internal Arrow column builder mismatch while appending {expected}")
            .to_string(),
    )
    .into()
}

pub(crate) struct ArrowRecordBatchBuilder {
    schema: Arc<PackedExportTableSchema>,
    builders: Vec<ArrowColumnBuilder>,
    row_count: usize,
}

impl ArrowRecordBatchBuilder {
    pub(crate) fn is_empty(&self) -> bool {
        self.row_count == 0
    }

    pub(crate) fn append_columns(&mut self, columns: DecodedColumnBatch) -> Result<usize> {
        if columns.column_count() != self.schema.arrow_codecs().len() {
            return Err(ErrorKind::RawMessage(
                format_args!(
                    "decoded batch has {} columns but packed export schema for {}.{} has {} columns",
                    columns.column_count(),
                    self.schema.database_name(),
                    self.schema.table_name(),
                    self.schema.arrow_codecs().len(),
                )
                .to_string(),
            )
            .into());
        }

        let batch_row_count = columns.row_count();
        for (column_idx, values) in columns.columns().iter().enumerate() {
            if values.len() != batch_row_count {
                return Err(ErrorKind::RawMessage(
                    format_args!(
                        "decoded column {} at index {column_idx} has {} row(s), expected {batch_row_count}",
                        self.schema.column_name(column_idx),
                        values.len()
                    )
                    .to_string(),
                )
                .into());
            }
        }

        let row_base = self.row_count;
        for (column_idx, values) in columns.into_columns().into_iter().enumerate() {
            self.builders[column_idx].append_values(row_base, &values)?;
        }
        self.row_count += batch_row_count;
        Ok(batch_row_count)
    }

    pub(crate) fn finish(mut self) -> Result<PackedArrowBatch> {
        let arrays = self
            .builders
            .iter_mut()
            .map(|builder| builder.finish())
            .collect::<Vec<ArrayRef>>();
        let record_batch =
            RecordBatch::try_new(self.schema.arrow_schema(), arrays).with_context(format_args!(
                "failed to build Arrow record batch for {}.{}",
                self.schema.database_name(),
                self.schema.table_name()
            ))?;
        Ok(PackedArrowBatch {
            schema: self.schema,
            record_batch,
        })
    }
}

fn new_snapshot_tikv_storage(
    read_ts: TimeStamp,
    snap: SnapAccess,
) -> TikvStorage<CloudStore<RegionSnapshot>> {
    let snapshot = RegionSnapshot::from_snapshot(snap, None, None);
    let store = CloudStore::new(snapshot, read_ts.into_inner(), TsSet::All, false);
    TikvStorage::new(store, false)
}

fn key_range_from_bounds(start: &[u8], end: &[u8]) -> KeyRange {
    let mut range = KeyRange::default();
    range.set_start(start.to_vec());
    range.set_end(end.to_vec());
    range
}

fn rollback_appended_columns(columns: &mut DecodedColumnBatch, appended_columns: usize) {
    columns.pop_from_first_columns(appended_columns);
}

pub(crate) const DATA_FILE_DECODE_BATCH_ROWS: usize = 8192;

// Same estimate as native_br: 16MB / (16MB - typical 360KB table meta).
const TABLE_SIZE_MULTIPLIER: f64 = 1.022;

/// Timing facts for one shard batch that became one Iceberg Parquet data file.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PackedExportDataFileTiming {
    /// Monotonic part number under the Iceberg table's `data/` prefix.
    pub part_index: usize,
    /// Zero-based shard scan range index that produced this shard batch.
    pub shard_index: usize,
    /// Rows written into this Parquet data file.
    pub row_count: u64,
    /// Encoded Parquet payload size in bytes.
    pub parquet_bytes: u64,
    /// Time spent scanning visible KV pairs and decoding them into columns.
    pub scan_decode_elapsed: Duration,
    /// Time spent encoding this shard batch into Parquet bytes.
    pub parquet_encode_elapsed: Duration,
    /// Time spent writing the Parquet bytes to DFS/object storage.
    pub dfs_write_elapsed: Duration,
}

/// Progress event emitted after the data-file pipeline receives a decoded shard
/// batch.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DataFileScannedBatchEvent {
    /// Zero-based shard scan range index that produced this shard batch.
    pub shard_index: usize,
    /// Rows decoded into the pending shard batch.
    pub row_count: u64,
    /// Time spent scanning visible KV pairs and decoding them into columns.
    pub scan_decode_elapsed: Duration,
}

/// Event emitted by the streamed packed-snapshot data-file pipeline.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum DataFilePipelineEvent {
    /// A shard scan produced one decoded shard batch and queued it for writing.
    ScannedBatch(DataFileScannedBatchEvent),
    /// A shard scan task finished.
    ScanTaskFinished {
        /// Zero-based shard scan range index.
        shard_index: usize,
    },
    /// One shard batch was encoded and written as a Parquet data file.
    DataFileWritten(PackedExportDataFileTiming),
}

impl DataFilePipelineEvent {
    /// Return data-file timing facts for write-completion events.
    pub fn data_file_timing(&self) -> Option<&PackedExportDataFileTiming> {
        match self {
            Self::DataFileWritten(timing) => Some(timing),
            Self::ScannedBatch(_) | Self::ScanTaskFinished { .. } => None,
        }
    }
}

pub(super) struct ScannedDataBatch {
    batch: PackedArrowBatch,
    row_count: u64,
    scan_decode_elapsed: Duration,
    _memory: DataFileMemoryReservation,
}

pub(super) struct DataFilePartResult {
    part_idx: usize,
    descriptor: IcebergSpecDataFile,
    timing: PackedExportDataFileTiming,
}

pub(super) struct DataFileDescriptors {
    pub(super) descriptors: Vec<IcebergSpecDataFile>,
}

pub(crate) async fn scan_table_arrow_batch(
    io: Arc<PackedExportIo>,
    read_ts: TimeStamp,
    table: ResolvedExportTable,
    shard_ranges: Vec<(ShardMeta, TableRowKeyRange)>,
) -> Result<PackedArrowBatch> {
    let table_schema = Arc::new(PackedExportTableSchema::new(&table)?);
    let mut builder = ShardScanStream::new_record_batch_builder(
        table_schema.clone(),
        DATA_FILE_DECODE_BATCH_ROWS,
    );
    for (meta, range) in shard_ranges {
        let Some(snapshot_range) = io.open_shard_snapshot_range(meta, &range).await? else {
            continue;
        };
        ShardScanStream::visit_snapshot_range_decoded_batches(
            &table_schema,
            read_ts,
            snapshot_range.snap,
            &snapshot_range.start,
            &snapshot_range.end,
            &mut ArrowBuilderVisitor {
                builder: &mut builder,
            },
        )
        .await?;
    }
    builder.finish()
}

struct ArrowBuilderVisitor<'a> {
    builder: &'a mut ArrowRecordBatchBuilder,
}

#[async_trait]
impl DecodedColumnBatchVisitor for ArrowBuilderVisitor<'_> {
    fn next_decode_batch_rows(&mut self) -> usize {
        DATA_FILE_DECODE_BATCH_ROWS
    }

    async fn visit_decoded_column_batch(&mut self, batch: DecodedColumnBatch) -> Result<bool> {
        self.builder.append_columns(batch)?;
        Ok(true)
    }
}

struct ShardScanTask {
    shard_idx: usize,
    meta: ShardMeta,
    range: TableRowKeyRange,
}

pub(super) struct ScannedShardBatch {
    shard_idx: usize,
    shard_id: u64,
    shard_data_sequence: u64,
    scanned: ScannedDataBatch,
}

/// Stateful batch builder for one shard-aligned snapshot pass.
///
/// Keeping one pass per shard avoids reopening the same shard snapshot and
/// publishes each non-empty shard as one data file.
struct ShardScanStream {
    schema: Arc<PackedExportTableSchema>,
    shard_idx: usize,
    shard_id: u64,
    shard_data_sequence: u64,
    sender: mpsc::UnboundedSender<Result<ScannedShardBatch>>,
    builder: ArrowRecordBatchBuilder,
    memory_budget: DataFileMemoryBudget,
    snap_memory: Option<DataFileMemoryReservation>,
}

impl ShardScanStream {
    fn new(
        schema: Arc<PackedExportTableSchema>,
        shard_idx: usize,
        shard_id: u64,
        shard_data_sequence: u64,
        sender: mpsc::UnboundedSender<Result<ScannedShardBatch>>,
        memory_budget: DataFileMemoryBudget,
        snap_memory: DataFileMemoryReservation,
    ) -> Self {
        let builder = Self::new_record_batch_builder(schema.clone(), DATA_FILE_DECODE_BATCH_ROWS);
        Self {
            schema,
            shard_idx,
            shard_id,
            shard_data_sequence,
            sender,
            builder,
            memory_budget,
            snap_memory: Some(snap_memory),
        }
    }

    fn new_record_batch_builder(
        schema: Arc<PackedExportTableSchema>,
        row_capacity: usize,
    ) -> ArrowRecordBatchBuilder {
        let builders = schema
            .arrow_codecs()
            .iter()
            .cloned()
            .map(|codec| ArrowColumnBuilder::new(codec, row_capacity))
            .collect::<Vec<_>>();
        ArrowRecordBatchBuilder {
            schema,
            builders,
            row_count: 0,
        }
    }

    fn empty_arrow_batch(schema: Arc<PackedExportTableSchema>) -> Result<PackedArrowBatch> {
        Self::new_record_batch_builder(schema, 0).finish()
    }

    async fn scan_range(
        mut self,
        read_ts: txn_types::TimeStamp,
        snapshot_range: Option<crate::snapshot_reader::PackedSnapshotRange>,
    ) -> Result<bool> {
        let scan_started = Instant::now();
        if let Some(snapshot_range) = snapshot_range {
            let crate::snapshot_reader::PackedSnapshotRange { snap, start, end } = snapshot_range;
            let schema = self.schema.clone();
            let mut visitor = ShardScanBatchVisitor { stream: &mut self };
            Self::visit_snapshot_range_decoded_batches(
                &schema,
                read_ts,
                snap,
                &start,
                &end,
                &mut visitor,
            )
            .await?;
        }
        drop(self.snap_memory.take());
        self.finish(scan_started.elapsed()).await
    }

    async fn visit_snapshot_range_decoded_batches(
        schema: &PackedExportTableSchema,
        read_ts: TimeStamp,
        snap: SnapAccess,
        start: &[u8],
        end: &[u8],
        visitor: &mut impl DecodedColumnBatchVisitor,
    ) -> Result<usize> {
        tikv_util::init_task_local(async {
            let storage = new_snapshot_tikv_storage(read_ts, snap);
            let range = key_range_from_bounds(start, end);
            Self::visit_storage_range_decoded_batches::<ApiV2, _>(
                schema, storage, range, None, visitor,
            )
            .await
        })
        .await
    }

    async fn visit_storage_range_decoded_batches<F: KvFormat, S: Storage>(
        schema: &PackedExportTableSchema,
        storage: S,
        range: KeyRange,
        expected_rows: Option<usize>,
        visitor: &mut impl DecodedColumnBatchVisitor,
    ) -> Result<usize> {
        let table_scan_request = Self::build_table_scan(schema);
        let mut executor = BatchTableScanExecutor::<_, F>::new(
            storage,
            Arc::new(EvalConfig::default()),
            table_scan_request,
            vec![range],
            None,
            None,
        )
        .map_err(|e| {
            ErrorKind::RawMessage(
                format_args!("failed to build table scan decoder: {e}").to_string(),
            )
        })?;

        let mut appended_rows = 0;
        loop {
            let batch_rows = visitor.next_decode_batch_rows();
            if batch_rows == 0 {
                return Err(ErrorKind::RawMessage(
                    "table scan decode batch size must be positive".to_string(),
                )
                .into());
            }
            let result = executor.next_batch(batch_rows).await;
            let mut batch_columns =
                DecodedColumnBatch::with_capacity(schema.column_count(), result.logical_rows.len());
            let batch_appended_rows =
                match Self::append_decoded_batch_result(schema, &result, &mut batch_columns) {
                    Ok(rows) => rows,
                    Err(err) => {
                        let partial_rows = batch_columns.row_count();
                        if partial_rows > 0 {
                            visitor.visit_decoded_column_batch(batch_columns).await?;
                        }
                        return Err(err);
                    }
                };
            appended_rows += batch_appended_rows;
            if batch_appended_rows > 0 && !visitor.visit_decoded_column_batch(batch_columns).await?
            {
                return Ok(appended_rows);
            }
            match result.is_drained {
                Ok(status) if status.stop() => {
                    if let Some(expected_rows) = expected_rows {
                        if appended_rows != expected_rows {
                            return Err(ErrorKind::RawMessage(
                                format_args!(
                                    "decoded {appended_rows} row(s) from {expected_rows} KV pair(s)"
                                )
                                .to_string(),
                            )
                            .into());
                        }
                    }
                    return Ok(appended_rows);
                }
                Ok(_) => {}
                Err(e) => {
                    return Err(ErrorKind::RawMessage(
                        format_args!("failed to decode table scan rows: {e}").to_string(),
                    )
                    .into());
                }
            }
        }
    }

    fn build_table_scan(schema: &PackedExportTableSchema) -> tipb::TableScan {
        let mut table_scan = tipb::TableScan::default();
        table_scan.set_columns(schema.tipb_columns().cloned().collect::<Vec<_>>().into());
        table_scan.set_primary_column_ids(schema.primary_column_ids().to_vec());
        table_scan.set_primary_prefix_column_ids(schema.primary_prefix_column_ids().to_vec());
        table_scan
    }

    fn append_decoded_batch_result(
        schema: &PackedExportTableSchema,
        result: &BatchExecuteResult,
        columns: &mut DecodedColumnBatch,
    ) -> Result<usize> {
        let physical_columns = result.physical_columns.as_slice();
        if physical_columns.len() != schema.column_count() {
            return Err(ErrorKind::RawMessage(
                format_args!(
                    "decoded batch has {} physical columns but export schema has {} columns",
                    physical_columns.len(),
                    schema.column_count()
                )
                .to_string(),
            )
            .into());
        }

        let mut eval_ctx = EvalContext::default();
        let mut value_buf = Vec::new();
        let mut appended_rows = 0;
        for row_index in &result.logical_rows {
            let mut appended_columns = 0;
            let row_result: Result<()> = (|| {
                for (column_index, column_info) in schema.tipb_columns().enumerate() {
                    value_buf.clear();
                    physical_columns[column_index]
                        .encode(*row_index, column_info, &mut eval_ctx, &mut value_buf)
                        .map_err(|e| Self::decode_column_error(schema, column_index, e))?;
                    let mut raw = value_buf.as_slice();
                    let datum = table::decode_col_value(&mut raw, &mut eval_ctx, column_info)
                        .map_err(|e| Self::decode_column_error(schema, column_index, e))?;
                    columns.push(column_index, datum);
                    appended_columns += 1;
                }
                Ok(())
            })();
            if row_result.is_err() {
                rollback_appended_columns(columns, appended_columns);
            }
            row_result?;
            appended_rows += 1;
        }
        Ok(appended_rows)
    }

    fn decode_column_error(
        schema: &PackedExportTableSchema,
        output_index: usize,
        error: impl std::fmt::Display,
    ) -> crate::Error {
        ErrorKind::RawMessage(
            format_args!(
                "failed to decode column {}: {error}",
                schema.column_name(output_index)
            )
            .to_string(),
        )
        .into()
    }

    async fn finish(self, scan_decode_elapsed: Duration) -> Result<bool> {
        let Self {
            schema,
            shard_idx,
            shard_id,
            shard_data_sequence,
            sender,
            builder,
            memory_budget,
            snap_memory: _,
        } = self;

        if builder.is_empty() {
            return Ok(true);
        }
        let batch = builder.finish()?;
        let row_count = u64::try_from(batch.row_count()).with_context(format_args!(
            "failed to report row count for {}.{} data file shard batch",
            schema.database_name(),
            schema.table_name()
        ))?;
        let memory = memory_budget.reserve(arrow_batch_memory_bytes(&batch));
        let scanned = ScannedDataBatch {
            batch,
            row_count,
            scan_decode_elapsed,
            _memory: memory,
        };
        let sent = send_scan_batch(
            &sender,
            Ok(ScannedShardBatch {
                shard_idx,
                shard_id,
                shard_data_sequence,
                scanned,
            }),
        );
        Ok(sent)
    }
}

struct ShardScanBatchVisitor<'a> {
    stream: &'a mut ShardScanStream,
}

#[async_trait]
impl DecodedColumnBatchVisitor for ShardScanBatchVisitor<'_> {
    fn next_decode_batch_rows(&mut self) -> usize {
        DATA_FILE_DECODE_BATCH_ROWS
    }

    async fn visit_decoded_column_batch(&mut self, batch: DecodedColumnBatch) -> Result<bool> {
        self.stream.builder.append_columns(batch)?;
        Ok(true)
    }
}

fn send_scan_batch(
    sender: &mpsc::UnboundedSender<Result<ScannedShardBatch>>,
    batch: Result<ScannedShardBatch>,
) -> bool {
    sender.send(batch).is_ok()
}

async fn write_data_file_part_task(
    io: Arc<PackedExportIo>,
    data_location: ObjectLocation,
    part_idx: usize,
    shard_idx: usize,
    scanned: ScannedDataBatch,
) -> Result<DataFilePartResult> {
    let encode_started = Instant::now();
    let parquet = scanned.batch.encode_parquet_bytes()?;
    let parquet_encode_elapsed = encode_started.elapsed();
    let write_started = Instant::now();
    let parquet_facts = io
        .write_parquet_object(&parquet, data_location.key())
        .await?;
    let dfs_write_elapsed = write_started.elapsed();

    let timing = PackedExportDataFileTiming {
        part_index: part_idx,
        shard_index: shard_idx,
        row_count: scanned.row_count,
        parquet_bytes: parquet_facts.file_size_bytes,
        scan_decode_elapsed: scanned.scan_decode_elapsed,
        parquet_encode_elapsed,
        dfs_write_elapsed,
    };

    Ok(DataFilePartResult {
        part_idx: timing.part_index,
        descriptor: parquet_facts.describe_at_location(data_location.location())?,
        timing,
    })
}

fn data_file_descriptors_from_results(mut results: Vec<DataFilePartResult>) -> DataFileDescriptors {
    results.sort_by_key(|result| result.part_idx);
    let descriptors = results
        .into_iter()
        .map(|result| result.descriptor)
        .collect();
    DataFileDescriptors { descriptors }
}

fn data_file_join_error(error: tokio::task::JoinError) -> crate::Error {
    ErrorKind::RawMessage(format_args!("data file encode/write worker failed: {error}").to_string())
        .into()
}

fn data_file_scan_join_error(error: tokio::task::JoinError) -> crate::Error {
    ErrorKind::RawMessage(format_args!("data file scan worker failed: {error}").to_string()).into()
}

#[derive(Clone)]
struct DataFileMemoryBudget {
    inner: Arc<DataFileMemoryBudgetInner>,
}

struct DataFileMemoryBudgetInner {
    budget_bytes: usize,
    read_task_spawn_threshold: f64,
    in_use_bytes: AtomicUsize,
}

struct DataFileMemoryReservation {
    budget: DataFileMemoryBudget,
    bytes: usize,
}

impl DataFileMemoryBudget {
    fn new(config: PackedExportMemoryConfig) -> Self {
        Self {
            inner: Arc::new(DataFileMemoryBudgetInner {
                budget_bytes: config.memory_budget_bytes,
                read_task_spawn_threshold: config.read_task_spawn_threshold,
                in_use_bytes: AtomicUsize::new(0),
            }),
        }
    }

    fn reserve(&self, bytes: usize) -> DataFileMemoryReservation {
        let _ =
            self.inner
                .in_use_bytes
                .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |current| {
                    Some(current.saturating_add(bytes))
                });
        DataFileMemoryReservation {
            budget: self.clone(),
            bytes,
        }
    }

    fn can_spawn_read_task(&self) -> bool {
        self.in_use_bytes() <= self.read_task_spawn_threshold_bytes()
    }

    fn in_use_bytes(&self) -> usize {
        self.inner.in_use_bytes.load(Ordering::Relaxed)
    }

    fn read_task_spawn_threshold_bytes(&self) -> usize {
        ((self.inner.budget_bytes as f64) * self.inner.read_task_spawn_threshold) as usize
    }

    fn release(&self, bytes: usize) {
        let _ =
            self.inner
                .in_use_bytes
                .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |current| {
                    Some(current.saturating_sub(bytes))
                });
    }
}

impl Drop for DataFileMemoryReservation {
    fn drop(&mut self) {
        self.budget.release(self.bytes);
    }
}

fn estimated_shard_memory_bytes(meta: &ShardMeta) -> usize {
    meta.all_files()
        .values()
        .map(|file| match file.file_type {
            FileType::Sst if file.is_l0_sst_with_size() => file.l0_size as usize,
            FileType::Sst => (file.table_meta_off as f64 * TABLE_SIZE_MULTIPLIER) as usize,
            FileType::Blob => file.table_meta_off as usize,
            _ => 0,
        })
        .fold(0usize, usize::saturating_add)
}

fn arrow_batch_memory_bytes(batch: &PackedArrowBatch) -> usize {
    batch.record_batch().get_array_memory_size()
}

#[derive(Clone)]
pub(super) struct DataFilePipelineConfig {
    pub(super) read_ts: txn_types::TimeStamp,
    pub(super) cluster_id: u64,
    pub(super) memory_config: PackedExportMemoryConfig,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DataFilePipelineState {
    /// Shard scan tasks waiting to be started.
    pub scan_tasks_remaining: usize,
    /// Shard scan tasks currently running.
    pub scan_tasks_in_flight: usize,
}

enum DataFilePipelineWorkEvent {
    ScannedBatch(ScannedShardBatch),
    ScanTaskFinished { shard_index: usize },
    DataFileWritten(DataFilePartResult),
}

impl DataFilePipelineWorkEvent {
    fn progress_event(&self) -> DataFilePipelineEvent {
        match self {
            Self::ScannedBatch(batch) => {
                DataFilePipelineEvent::ScannedBatch(DataFileScannedBatchEvent {
                    shard_index: batch.shard_idx,
                    row_count: batch.scanned.row_count,
                    scan_decode_elapsed: batch.scanned.scan_decode_elapsed,
                })
            }
            Self::ScanTaskFinished { shard_index } => DataFilePipelineEvent::ScanTaskFinished {
                shard_index: *shard_index,
            },
            Self::DataFileWritten(result) => {
                DataFilePipelineEvent::DataFileWritten(result.timing.clone())
            }
        }
    }
}

pub(super) type DataFilePipelineHook<'a> =
    dyn FnMut(&DataFilePipelineState, &DataFilePipelineEvent) + Send + 'a;

pub(super) struct DataFilePipeline<'a> {
    config: DataFilePipelineConfig,
    hook: Option<Box<DataFilePipelineHook<'a>>>,

    table_root: IcebergTableLocation,
    /// Immutable table schema shared by scan batches, Arrow record batches,
    /// Parquet writers, and Iceberg metadata.
    schema: Arc<PackedExportTableSchema>,

    scan: DataFileScanStage,
    write: DataFileWriteStage,
}

impl<'a> DataFilePipeline<'a> {
    pub(super) fn new(
        io: Arc<PackedExportIo>,
        config: DataFilePipelineConfig,
        table_root: IcebergTableLocation,
        schema: Arc<PackedExportTableSchema>,
    ) -> Self {
        let write = DataFileWriteStage::new(io.clone(), table_root.clone(), config.cluster_id);
        let scan = DataFileScanStage::new(io, config.read_ts, schema.clone(), config.memory_config);
        Self {
            config,
            hook: None,
            table_root,
            schema,
            scan,
            write,
        }
    }

    pub(super) fn with_hook(
        mut self,
        hook: impl FnMut(&DataFilePipelineState, &DataFilePipelineEvent) + Send + 'a,
    ) -> Self {
        self.hook = Some(Box::new(hook));
        self
    }

    pub(super) fn with_shard_scan_tasks(
        mut self,
        shard_metas: &[ShardMeta],
        table_range: &TableRowKeyRange,
    ) -> Self {
        let scan_tasks = crate::snapshot_reader::clipped_shard_scan_ranges(
            shard_metas,
            table_range.start(),
            table_range.end(),
        )
        .into_iter()
        .enumerate()
        .map(|(shard_idx, (meta, start, end))| ShardScanTask {
            shard_idx,
            meta,
            range: TableRowKeyRange::from_bounds(start, end),
        })
        .collect::<std::collections::VecDeque<_>>();
        self.scan.set_tasks(scan_tasks);
        self
    }

    pub(super) async fn run(mut self) -> Result<DataFileDescriptors> {
        self.scan.spawn_ready_tasks()?;

        while self.has_pending_work() {
            if self.scan.is_idle() {
                self.scan.close_receiver();
            }

            if let Some(event) = self.next_event().await? {
                self.handle_event(event).await?;
                self.scan.spawn_ready_tasks()?;
            }
        }

        let mut published = data_file_descriptors_from_results(self.write.take_results());
        if published.descriptors.is_empty() {
            let data_location = self
                .table_root
                .data_location_for_placeholder(self.config.cluster_id);
            published.descriptors.push(
                write_empty_data_file(self.write.io.clone(), data_location, self.schema.clone())
                    .await?,
            );
        }
        Ok(published)
    }

    fn runtime_state(&self) -> DataFilePipelineState {
        DataFilePipelineState {
            scan_tasks_remaining: self.scan.tasks.len(),
            scan_tasks_in_flight: self.scan.join_set.len(),
        }
    }

    fn has_pending_work(&self) -> bool {
        self.scan.has_pending_work() || self.write.has_pending_work()
    }

    async fn next_event(&mut self) -> Result<Option<DataFilePipelineWorkEvent>> {
        tokio::select! {
            joined = self.scan.join_set.join_next(), if !self.scan.join_set.is_empty() => {
                let shard_index = joined
                    .expect("scan join set is non-empty")
                    .map_err(data_file_scan_join_error)??;
                Ok(Some(DataFilePipelineWorkEvent::ScanTaskFinished { shard_index }))
            }
            joined = self.write.join_set.join_next(), if !self.write.join_set.is_empty() => {
                let write_result = joined
                    .expect("write join set is non-empty")
                    .map_err(data_file_join_error)??;
                Ok(Some(DataFilePipelineWorkEvent::DataFileWritten(write_result)))
            }
            scanned = self.scan.receiver.recv(), if self.scan.receiver_open => {
                match scanned {
                    Some(Ok(batch)) => Ok(Some(DataFilePipelineWorkEvent::ScannedBatch(batch))),
                    Some(Err(err)) => Err(err),
                    None => {
                        if !self.scan.is_idle() {
                            return Err(crate::Error::from(ErrorKind::RawMessage(
                                "data file scan channel closed before scan workers finished".to_string(),
                            )));
                        }
                        self.scan.receiver_open = false;
                        Ok(None)
                    }
                }
            }
        }
    }

    async fn handle_event(&mut self, event: DataFilePipelineWorkEvent) -> Result<()> {
        self.emit_hook(&event);
        match event {
            DataFilePipelineWorkEvent::ScannedBatch(scanned) => {
                self.write.spawn_write_task(scanned);
                Ok(())
            }
            DataFilePipelineWorkEvent::ScanTaskFinished { .. } => Ok(()),
            DataFilePipelineWorkEvent::DataFileWritten(write_result) => {
                self.write.record_result(write_result);
                Ok(())
            }
        }
    }

    fn emit_hook(&mut self, event: &DataFilePipelineWorkEvent) {
        if self.hook.is_none() {
            return;
        }
        let state = self.runtime_state();
        let event = event.progress_event();
        if let Some(hook) = self.hook.as_mut() {
            hook(&state, &event);
        }
    }
}

struct DataFileScanStage {
    io: Arc<PackedExportIo>,
    read_ts: txn_types::TimeStamp,
    schema: Arc<PackedExportTableSchema>,
    memory_budget: DataFileMemoryBudget,

    tasks: std::collections::VecDeque<ShardScanTask>,
    sender: mpsc::UnboundedSender<Result<ScannedShardBatch>>,
    receiver: mpsc::UnboundedReceiver<Result<ScannedShardBatch>>,
    join_set: tokio::task::JoinSet<Result<usize>>,
    receiver_open: bool,
}

impl DataFileScanStage {
    fn new(
        io: Arc<PackedExportIo>,
        read_ts: txn_types::TimeStamp,
        schema: Arc<PackedExportTableSchema>,
        memory_config: PackedExportMemoryConfig,
    ) -> Self {
        let (sender, receiver) = mpsc::unbounded_channel();
        Self {
            io,
            read_ts,
            schema,
            memory_budget: DataFileMemoryBudget::new(memory_config),
            tasks: std::collections::VecDeque::new(),
            sender,
            receiver,
            join_set: tokio::task::JoinSet::new(),
            receiver_open: true,
        }
    }

    fn set_tasks(&mut self, tasks: std::collections::VecDeque<ShardScanTask>) {
        self.tasks = tasks;
    }

    fn has_pending_work(&self) -> bool {
        !self.tasks.is_empty() || !self.join_set.is_empty() || self.receiver_open
    }

    fn is_idle(&self) -> bool {
        self.tasks.is_empty() && self.join_set.is_empty()
    }

    fn close_receiver(&mut self) {
        self.receiver.close();
    }

    fn spawn_ready_tasks(&mut self) -> Result<()> {
        while !self.tasks.is_empty() && self.memory_budget.can_spawn_read_task() {
            self.spawn_next_task()?;
        }
        Ok(())
    }

    fn spawn_next_task(&mut self) -> Result<()> {
        let Some(task) = self.tasks.pop_front() else {
            return Ok(());
        };

        let sender = self.sender.clone();
        let io = self.io.clone();
        let read_ts = self.read_ts;
        let schema = self.schema.clone();
        let memory_budget = self.memory_budget.clone();
        let snap_memory = memory_budget.reserve(estimated_shard_memory_bytes(&task.meta));

        self.join_set.spawn(async move {
            let shard_idx = task.shard_idx;
            let shard_id = task.meta.id;
            let shard_data_sequence = task.meta.data_persisted_log_index();
            let stream = ShardScanStream::new(
                schema,
                shard_idx,
                shard_id,
                shard_data_sequence,
                sender.clone(),
                memory_budget,
                snap_memory,
            );

            let ShardScanTask { meta, range, .. } = task;
            let scan_result = async {
                let snapshot_range = io.open_shard_snapshot_range(meta, &range).await?;
                stream.scan_range(read_ts, snapshot_range).await
            }
            .await;
            if let Err(err) = scan_result {
                let _ = send_scan_batch(&sender, Err(err));
            }
            Ok(shard_idx)
        });
        Ok(())
    }
}

struct DataFileWriteStage {
    io: Arc<PackedExportIo>,
    table_root: IcebergTableLocation,
    cluster_id: u64,
    join_set: tokio::task::JoinSet<Result<DataFilePartResult>>,
    results: Vec<DataFilePartResult>,
    part_idx: usize,
}

impl DataFileWriteStage {
    fn new(io: Arc<PackedExportIo>, table_root: IcebergTableLocation, cluster_id: u64) -> Self {
        Self {
            io,
            table_root,
            cluster_id,
            join_set: tokio::task::JoinSet::new(),
            results: Vec::new(),
            part_idx: 0,
        }
    }

    fn has_pending_work(&self) -> bool {
        !self.join_set.is_empty()
    }

    fn spawn_write_task(&mut self, scanned: ScannedShardBatch) {
        let ScannedShardBatch {
            shard_idx,
            shard_id,
            shard_data_sequence,
            scanned,
        } = scanned;
        let data_location = self.table_root.data_location_for_shard_data(
            self.cluster_id,
            shard_id,
            shard_data_sequence,
            self.part_idx,
        );
        let part_idx_for_task = self.part_idx;
        self.part_idx += 1;
        let io = self.io.clone();
        self.join_set.spawn(async move {
            write_data_file_part_task(io, data_location, part_idx_for_task, shard_idx, scanned)
                .await
        });
    }

    fn record_result(&mut self, result: DataFilePartResult) {
        self.results.push(result);
    }

    fn take_results(&mut self) -> Vec<DataFilePartResult> {
        std::mem::take(&mut self.results)
    }
}

async fn write_empty_data_file(
    io: Arc<PackedExportIo>,
    data_location: ObjectLocation,
    schema: Arc<PackedExportTableSchema>,
) -> Result<IcebergSpecDataFile> {
    let parquet = ShardScanStream::empty_arrow_batch(schema)?.encode_parquet_bytes()?;
    let parquet_facts = io
        .write_parquet_object(&parquet, data_location.key())
        .await?;
    parquet_facts.describe_at_location(data_location.location())
}
