// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::{Duration, Instant},
};

use api_version::{ApiV2, KvFormat, api_v2::KEYSPACE_PREFIX_LEN};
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
use iceberg::spec::{
    DataContentType as IcebergSpecDataContentType, DataFile as IcebergSpecDataFile,
    DataFileBuilder as IcebergSpecDataFileBuilder, DataFileFormat as IcebergSpecDataFileFormat,
    Struct as IcebergSpecStruct,
};
use kvengine::{ShardMeta, SnapAccess, dfs::FileType, table::columnar::HANDLE_COL_ID};
use kvproto::coprocessor::KeyRange;
use rfstore::store::RegionSnapshot;
use tidb_query_common::storage::Storage;
use tidb_query_datatype::{
    FieldTypeAccessor,
    codec::{
        batch::LazyBatchColumnVec,
        data_type::{ChunkRef, VectorValue},
        table::decode_record_key_handle_range,
    },
    expr::EvalConfig,
};
use tidb_query_executors::{
    BatchEnsureDecodedExecutor, BatchTableScanExecutor, ColumnarScanner, build_columnar_scanner,
    interface::{BatchExecuteResult, BatchExecutor},
};
use tikv::{coprocessor::dag::TikvStorage, storage::txn::CloudStore};
use tokio::sync::mpsc;
use txn_types::{TimeStamp, TsSet};

use super::metadata::{IcebergTableLocation, ObjectLocation};
use crate::{
    ErrorKind, IcebergDataFileFacts, PackedExportTableSchema, ParquetDatumExpectation,
    ResolvedExportTable, Result, ResultContext,
    context::{PackedExportIo, PackedExportMemoryConfig},
    export::TableRowKeyRange,
    type_codec::arrow::{
        ArrowColumnCodec, date_days_since_epoch, datetime_micros, decimal_unscaled_i128,
        integer_out_of_range, invalid_decimal_value, required_field_null,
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
#[derive(Clone, Debug)]
pub(crate) struct DecodedColumnBatch {
    physical_columns: LazyBatchColumnVec,
    logical_rows: Vec<usize>,
}

impl DecodedColumnBatch {
    pub(crate) fn new(physical_columns: LazyBatchColumnVec, logical_rows: Vec<usize>) -> Self {
        Self {
            physical_columns,
            logical_rows,
        }
    }

    /// Return the number of decoded columns in this batch.
    pub(crate) fn column_count(&self) -> usize {
        self.physical_columns.columns_len()
    }

    /// Return decoded columns in export order.
    pub(crate) fn physical_columns(&self) -> &[tidb_query_datatype::codec::batch::LazyBatchColumn] {
        self.physical_columns.as_slice()
    }

    /// Return the decoded logical row count.
    pub(crate) fn row_count(&self) -> usize {
        self.logical_rows.len()
    }

    pub(crate) fn logical_rows(&self) -> &[usize] {
        &self.logical_rows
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

/// Incremental columnar builder that receives decoded TiDB vector columns
/// during scan.
pub(crate) struct ArrowColumnBuilder {
    codec: ArrowColumnCodec,
    builder: Box<dyn ArrayBuilder>,
}

impl ArrowColumnBuilder {
    fn new(codec: ArrowColumnCodec, row_capacity: usize) -> Self {
        let builder = make_builder(codec.data_type(), row_capacity);
        Self { codec, builder }
    }

    fn append_vector_values(
        &mut self,
        row_base: usize,
        logical_rows: &[usize],
        values: &VectorValue,
        field_type: &tipb::ColumnInfo,
    ) -> Result<()> {
        let column_name = self.codec.column_name().to_owned();
        let required = self.codec.required();

        match self.codec.data_type().clone() {
            // ArrowDataType::Boolean => {
            //   convert_from! {
            //     VectorValue::Int => convert!((|v| match v { &0 => Ok(false), &1 => Ok(true), val => Err("invalid value {val}") } ))
            //   }
            // }
            ArrowDataType::Boolean => {
                let builder =
                    downcast_builder_mut::<BooleanBuilder>(self.builder.as_mut(), "boolean")?;
                let VectorValue::Int(values) = values else {
                    return Err(unexpected_vector_value(
                        &column_name,
                        ParquetDatumExpectation::Boolean,
                        values,
                    ));
                };
                for (row_offset, &physical_row) in logical_rows.iter().enumerate() {
                    let row_idx = row_base + row_offset;
                    match values.get_option_ref(physical_row) {
                        Some(&0) => builder.append_value(false),
                        Some(&1) => builder.append_value(true),
                        Some(value) => {
                            return Err(ErrorKind::RawMessage(
                                format_args!(
                                    "row {row_idx} column {column_name} has invalid boolean integer value {value}"
                                )
                                .to_string(),
                            )
                            .into());
                        }
                        None if required => return Err(required_field_null(&column_name, row_idx)),
                        None => {
                            builder.append_null();
                        }
                    }
                }
                Ok(())
            }
            ArrowDataType::Int64 => {
                let builder = downcast_builder_mut::<Int64Builder>(self.builder.as_mut(), "int64")?;
                match values {
                    VectorValue::Int(values) => {
                        let is_unsigned = field_type.is_unsigned();
                        /// for_columnar_values!(logical_rows, |field_type, value| {
                        ///       
                        /// })
                        /// 
                        /// TODO: remove row_base. error message should be appended outside this function.
                        /// 转换函数并没有将 column name 加入错误信息的义务。
                        for (row_offset, &physical_row) in logical_rows.iter().enumerate() {
                            let row_idx = row_base + row_offset;
                            match values.get_option_ref(physical_row) {
                                Some(value) if is_unsigned && *value < 0 => {
                                    return Err(integer_out_of_range(
                                        &column_name,
                                        row_idx,
                                        *value as u64,
                                    ));
                                }
                                Some(value) => builder.append_value(*value),
                                None if required => {
                                    return Err(required_field_null(&column_name, row_idx));
                                }
                                None => {
                                    builder.append_null();
                                }
                            }
                        }
                        Ok(())
                    }
                    VectorValue::Duration(values) => {
                        for (row_offset, &physical_row) in logical_rows.iter().enumerate() {
                            let row_idx = row_base + row_offset;
                            match values.get_option_ref(physical_row) {
                                Some(value) => builder.append_value(value.to_nanos()),
                                None if required => {
                                    return Err(required_field_null(&column_name, row_idx));
                                }
                                None => {
                                    builder.append_null();
                                }
                            }
                        }
                        Ok(())
                    }
                    other => Err(unexpected_vector_value(
                        &column_name,
                        ParquetDatumExpectation::Integer,
                        other,
                    )),
                }
            }
            ArrowDataType::Float32 => {
                let builder =
                    downcast_builder_mut::<Float32Builder>(self.builder.as_mut(), "float32")?;
                let VectorValue::Real(values) = values else {
                    return Err(unexpected_vector_value(
                        &column_name,
                        ParquetDatumExpectation::Floating,
                        values,
                    ));
                };
                for (row_offset, &physical_row) in logical_rows.iter().enumerate() {
                    let row_idx = row_base + row_offset;
                    match values.get_option_ref(physical_row) {
                        Some(value) => builder.append_value((*value).into_inner() as f32),
                        None if required => return Err(required_field_null(&column_name, row_idx)),
                        None => {
                            builder.append_null();
                        }
                    }
                }
                Ok(())
            }
            ArrowDataType::Float64 => {
                let builder =
                    downcast_builder_mut::<Float64Builder>(self.builder.as_mut(), "float64")?;
                let VectorValue::Real(values) = values else {
                    return Err(unexpected_vector_value(
                        &column_name,
                        ParquetDatumExpectation::Floating,
                        values,
                    ));
                };
                for (row_offset, &physical_row) in logical_rows.iter().enumerate() {
                    let row_idx = row_base + row_offset;
                    match values.get_option_ref(physical_row) {
                        Some(value) => builder.append_value((*value).into_inner()),
                        None if required => return Err(required_field_null(&column_name, row_idx)),
                        None => {
                            builder.append_null();
                        }
                    }
                }
                Ok(())
            }
            ArrowDataType::Date32 => {
                let builder =
                    downcast_builder_mut::<Date32Builder>(self.builder.as_mut(), "date32")?;
                let VectorValue::DateTime(values) = values else {
                    return Err(unexpected_vector_value(
                        &column_name,
                        ParquetDatumExpectation::Date,
                        values,
                    ));
                };
                for (row_offset, &physical_row) in logical_rows.iter().enumerate() {
                    let row_idx = row_base + row_offset;
                    match values.get_option_ref(physical_row) {
                        Some(value) => {
                            builder.append_value(date_days_since_epoch(&column_name, row_idx, *value)?);
                        }
                        None if required => return Err(required_field_null(&column_name, row_idx)),
                        None => {
                            builder.append_null();
                        }
                    }
                }
                Ok(())
            }
            ArrowDataType::Timestamp(arrow_schema::TimeUnit::Microsecond, timezone)
                if timezone.is_none() =>
            {
                let builder = downcast_builder_mut::<TimestampMicrosecondBuilder>(
                    self.builder.as_mut(),
                    "timestamp-micros",
                )?;
                let VectorValue::DateTime(values) = values else {
                    return Err(unexpected_vector_value(
                        &column_name,
                        ParquetDatumExpectation::Datetime,
                        values,
                    ));
                };
                for (row_offset, &physical_row) in logical_rows.iter().enumerate() {
                    let row_idx = row_base + row_offset;
                    match values.get_option_ref(physical_row) {
                        Some(value) => {
                            builder.append_value(datetime_micros(&column_name, row_idx, *value)?);
                        }
                        None if required => return Err(required_field_null(&column_name, row_idx)),
                        None => {
                            builder.append_null();
                        }
                    }
                }
                Ok(())
            }
            ArrowDataType::Utf8 => {
                let builder = downcast_builder_mut::<StringBuilder>(self.builder.as_mut(), "utf8")?;
                match values {
                    VectorValue::Bytes(values) => {
                        for (row_offset, &physical_row) in logical_rows.iter().enumerate() {
                            let row_idx = row_base + row_offset;
                            match values.get_option_ref(physical_row) {
                                Some(value) => {
                                    builder.append_value(String::from_utf8_lossy(value));
                                }
                                None if required => {
                                    return Err(required_field_null(&column_name, row_idx));
                                }
                                None => {
                                    builder.append_null();
                                }
                            }
                        }
                        Ok(())
                    }
                    VectorValue::Enum(values) => {
                        for (row_offset, &physical_row) in logical_rows.iter().enumerate() {
                            let row_idx = row_base + row_offset;
                            match values.get_option_ref(physical_row) {
                                Some(value) => {
                                    builder.append_value(String::from_utf8_lossy(value.name()));
                                }
                                None if required => {
                                    return Err(required_field_null(&column_name, row_idx));
                                }
                                None => {
                                    builder.append_null();
                                }
                            }
                        }
                        Ok(())
                    }
                    other => Err(unexpected_vector_value(
                        &column_name,
                        ParquetDatumExpectation::StringCompatible,
                        other,
                    )),
                }
            }
            ArrowDataType::LargeBinary => {
                let builder = downcast_builder_mut::<LargeBinaryBuilder>(
                    self.builder.as_mut(),
                    "large-binary",
                )?;
                let VectorValue::Bytes(values) = values else {
                    return Err(unexpected_vector_value(
                        &column_name,
                        ParquetDatumExpectation::BinaryCompatible,
                        values,
                    ));
                };
                for (row_offset, &physical_row) in logical_rows.iter().enumerate() {
                    let row_idx = row_base + row_offset;
                    match values.get(physical_row) {
                        Some(value) => builder.append_value(value),
                        None if required => return Err(required_field_null(&column_name, row_idx)),
                        None => {
                            builder.append_null();
                        }
                    }
                }
                Ok(())
            }
            ArrowDataType::Decimal128(precision, scale) => {
                let builder =
                    downcast_builder_mut::<Decimal128Builder>(self.builder.as_mut(), "decimal128")?;
                let VectorValue::Decimal(values) = values else {
                    return Err(unexpected_vector_value(
                        &column_name,
                        ParquetDatumExpectation::Decimal,
                        values,
                    ));
                };
                for (row_offset, &physical_row) in logical_rows.iter().enumerate() {
                    let row_idx = row_base + row_offset;
                    match values.get_option_ref(physical_row) {
                        Some(value) => builder.append_value(decimal_unscaled_i128(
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
                        None if required => return Err(required_field_null(&column_name, row_idx)),
                        None => {
                            builder.append_null();
                        }
                    }
                }
                Ok(())
            }
            other => Err(ErrorKind::RawMessage(
                format_args!(
                    "column {column_name} has unsupported Arrow type {other:?} for packed Iceberg export"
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

fn unexpected_vector_value(
    column_name: &str,
    expected: ParquetDatumExpectation,
    actual: &VectorValue,
) -> crate::Error {
    ErrorKind::RawMessage(
        format_args!(
            "column {column_name} expected {expected:?} value but decoded vector has {:?}",
            actual.eval_type()
        )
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
        let max_logical_row = columns.logical_rows().iter().copied().max();
        for (column_idx, column) in columns.physical_columns().iter().enumerate() {
            if !column.is_decoded() {
                return Err(ErrorKind::RawMessage(
                    format_args!(
                        "column {} at index {column_idx} is not decoded after ensure-decoded executor",
                        self.schema.column_name(column_idx)
                    )
                    .to_string(),
                )
                .into());
            }
            if max_logical_row.is_some_and(|row| row >= column.len()) {
                return Err(ErrorKind::RawMessage(
                    format_args!(
                        "decoded column {} at index {column_idx} has {} physical row(s), but logical rows reference {:?}",
                        self.schema.column_name(column_idx),
                        column.len(),
                        max_logical_row
                    )
                    .to_string(),
                )
                .into());
            }
        }

        let row_base = self.row_count;
        for (column_idx, column) in columns.physical_columns().iter().enumerate() {
            self.builders[column_idx].append_vector_values(
                row_base,
                columns.logical_rows(),
                column.decoded(),
                self.schema.tipb_column(column_idx),
            )?;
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
            let storage = new_snapshot_tikv_storage(read_ts, snap.clone());
            let range = key_range_from_bounds(start, end);
            Self::visit_storage_range_decoded_batches::<ApiV2, _>(
                schema, storage, range, snap, None, visitor,
            )
            .await
        })
        .await
    }

    async fn visit_storage_range_decoded_batches<F: KvFormat, S: Storage>(
        schema: &PackedExportTableSchema,
        storage: S,
        range: KeyRange,
        columnar_snap: SnapAccess,
        expected_rows: Option<usize>,
        visitor: &mut impl DecodedColumnBatchVisitor,
    ) -> Result<usize> {
        let table_scan_request = Self::build_table_scan(schema);
        let eval_config = Arc::new(EvalConfig::default());
        let columnar_scanner = Self::build_packed_export_columnar_scanner(
            &columnar_snap,
            &range,
            &table_scan_request,
            storage.get_read_ts(),
        )?;
        let table_scan_executor = BatchTableScanExecutor::<_, F>::new_force_columnar(
            storage,
            eval_config.clone(),
            table_scan_request,
            columnar_scanner,
        )
        .map_err(|e| {
            ErrorKind::RawMessage(
                format_args!("failed to build table scan decoder: {e}").to_string(),
            )
        })?;
        let mut executor = BatchEnsureDecodedExecutor::new(eval_config, table_scan_executor);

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
            let BatchExecuteResult {
                physical_columns,
                logical_rows,
                is_drained,
                warnings: _,
            } = result;
            let batch_appended_rows = logical_rows.len();
            appended_rows += batch_appended_rows;
            if batch_appended_rows > 0
                && !visitor
                    .visit_decoded_column_batch(DecodedColumnBatch::new(
                        physical_columns,
                        logical_rows,
                    ))
                    .await?
            {
                return Ok(appended_rows);
            }
            match is_drained {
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

    fn build_packed_export_columnar_scanner(
        snap: &SnapAccess,
        range: &KeyRange,
        table_scan: &tipb::TableScan,
        read_ts: u64,
    ) -> Result<ColumnarScanner> {
        if let Some(scanner) =
            build_columnar_scanner(Some(snap), std::slice::from_ref(range), table_scan, read_ts)
                .map_err(|e| {
                    ErrorKind::RawMessage(
                        format_args!("failed to build packed export columnar scanner: {e}")
                            .to_string(),
                    )
                })?
        {
            return Ok(scanner);
        }

        let start_table_key = &range.start[KEYSPACE_PREFIX_LEN..];
        let end_table_key = &range.end[KEYSPACE_PREFIX_LEN..];
        let handle_range = decode_record_key_handle_range(
            start_table_key,
            end_table_key,
            !table_scan.get_primary_column_ids().is_empty(),
        )
        .map_err(|e| {
            ErrorKind::RawMessage(
                format_args!("failed to build packed export handle range: {e}").to_string(),
            )
        })?;
        let reader = snap
            .new_row_backed_columnar_mvcc_reader(
                table_scan.get_table_id(),
                table_scan.get_columns(),
                table_scan.get_primary_column_ids(),
                read_ts,
            )
            .map_err(|e| {
                ErrorKind::RawMessage(
                    format_args!("failed to build packed export row-backed reader: {e}")
                        .to_string(),
                )
            })?;
        Ok(ColumnarScanner::new(
            Box::new(reader),
            Self::columnar_output_offsets(table_scan),
            ApiV2::get_u32_keyspace_id_by_key(&range.start).unwrap(),
            range.start.clone(),
            handle_range,
        ))
    }

    fn columnar_output_offsets(table_scan: &tipb::TableScan) -> Vec<i32> {
        let mut output_offsets = Vec::new();
        let mut col_offset = 0;
        for col in table_scan.get_columns() {
            if col.get_column_id() == HANDLE_COL_ID as i64 || col.get_pk_handle() {
                output_offsets.push(-1);
            } else {
                output_offsets.push(col_offset);
                col_offset += 1;
            }
        }
        output_offsets
    }

    fn build_table_scan(schema: &PackedExportTableSchema) -> tipb::TableScan {
        let mut table_scan = tipb::TableScan::default();
        table_scan.set_table_id(schema.table_id());
        table_scan.set_columns(schema.tipb_columns().cloned().collect::<Vec<_>>().into());
        table_scan.set_primary_column_ids(schema.primary_column_ids().to_vec());
        table_scan.set_primary_prefix_column_ids(schema.primary_prefix_column_ids().to_vec());
        table_scan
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
