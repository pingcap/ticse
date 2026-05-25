// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::{Duration, Instant},
};

use api_version::{ApiV2, KvFormat, api_v2::KEYSPACE_PREFIX_LEN};
use arrow_array::{ArrayRef, RecordBatch};
use async_trait::async_trait;
use iceberg::spec::{
    DataContentType as IcebergSpecDataContentType, DataFile as IcebergSpecDataFile,
    DataFileBuilder as IcebergSpecDataFileBuilder, DataFileFormat as IcebergSpecDataFileFormat,
    Struct as IcebergSpecStruct,
};
use kvengine::{ShardMeta, SnapAccess, dfs::FileType, table::columnar::HANDLE_COL_ID};
use kvproto::coprocessor::KeyRange;
use rfstore::store::RegionSnapshot;
use tidb_query_common::{
    execute_stats::{BatchExecType, ExecuteStats},
    storage::Storage,
};
use tidb_query_datatype::{
    codec::{batch::LazyBatchColumnVec, table::decode_record_key_handle_range},
    expr::EvalConfig,
};
use tidb_query_executors::{
    BatchEnsureDecodedExecutor, BatchProjectionExecutor, BatchTableScanExecutor, ColumnarScanner,
    build_columnar_scanner,
    interface::{BatchExecuteResult, BatchExecutor},
};
use tikv::{coprocessor::dag::TikvStorage, storage::txn::CloudStore};
use tikv_util::codec::number::NumberEncoder;
use tokio::sync::mpsc;
use txn_types::{TimeStamp, TsSet};

use super::metadata::{IcebergTableLocation, MetadataStage, ObjectLocation, TableExportContext};
use crate::{
    ErrorKind, IcebergDataFileFacts, PackedExportTableStatistics, PublishedIcebergTableFacts,
    ResolvedExportTable, Result, ResultContext, Schemas,
    context::{
        PackedExportContextConfig, PackedExportDataWrittenEvent, PackedExportIo,
        PackedExportMetadataWrittenEvent, PackedExportProgressObserver,
    },
    type_codec::arrow::ArrowColumnBuilder,
    utils::{Range, RangeRef, shard_scan_ranges_with_metas},
};

/// Async sink for decoded row batches emitted by the table-scan decoder.
#[async_trait]
pub(crate) trait DecodedColumnBatchVisitor {
    /// Return the next decoder batch size.
    fn next_decode_batch_rows(&mut self) -> usize;

    /// Handle one decoded batch; return `false` to stop the scan early.
    async fn visit_decoded_column_batch(
        &mut self,
        batch: DecodedColumnBatch,
        executor_stats: ExecuteStats,
    ) -> Result<bool>;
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
    schema: Arc<Schemas>,
    record_batch: RecordBatch,
}

impl PackedArrowBatch {
    pub(crate) fn schema(&self) -> &Arc<Schemas> {
        &self.schema
    }

    pub(crate) fn record_batch(&self) -> &RecordBatch {
        &self.record_batch
    }

    pub(crate) fn row_count(&self) -> usize {
        self.record_batch.num_rows()
    }
}

pub(crate) struct ArrowRecordBatchBuilder {
    schema: Arc<Schemas>,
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

        for (column_idx, column) in columns.physical_columns().iter().enumerate() {
            self.builders[column_idx]
                .append_vector_values(
                    columns.logical_rows(),
                    column.decoded(),
                    self.schema.tipb_column(column_idx),
                )
                .map_err(|err| err.into_error(self.schema.column_name(column_idx)))?;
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

    fn estimated_memory_bytes(&self) -> usize {
        self.builders
            .iter()
            .map(ArrowColumnBuilder::estimated_memory_bytes)
            .fold(0usize, usize::saturating_add)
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

fn key_range_from(range: RangeRef<'_>) -> KeyRange {
    let mut key_range = KeyRange::default();
    key_range.set_start(range.start().to_vec());
    key_range.set_end(range.end().to_vec());
    key_range
}

pub(crate) const DATA_FILE_DECODE_BATCH_ROWS: usize = 8192;

// Same estimate as native_br: 16MB / (16MB - typical 360KB table meta).
const TABLE_SIZE_MULTIPLIER: f64 = 1.022;

/// File facts for one shard batch that became one Iceberg Parquet data file.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ParquetFileStat {
    /// Physical shard id that produced this shard batch.
    pub shard_id: u64,
    /// Zero-based batch index within the shard scan task.
    pub batch_index: usize,
    /// Rows written into this Parquet data file.
    pub row_count: u64,
    /// Encoded Parquet payload size in bytes.
    pub parquet_bytes: u64,
}

/// Progress event emitted after the data-file pipeline receives a decoded shard
/// batch.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DataFileScannedBatchEvent {
    /// Physical shard id that produced this shard batch.
    pub shard_id: u64,
    /// Zero-based batch index within the shard scan task.
    pub batch_index: usize,
    /// Rows decoded into the pending shard batch.
    pub row_count: u64,
    /// Executor statistics collected from the table-scan decode pipeline.
    pub executor_stats: ExecuteStats,
}

/// Timestamped performance event emitted by the data-file pipeline.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PipelinePerfEvent {
    /// Monotonic timestamp captured when this stage boundary happened.
    pub at: Instant,
    /// Stage boundary or memory-pressure fact.
    pub kind: PipelinePerfEventKind,
}

impl PipelinePerfEvent {
    fn new(kind: PipelinePerfEventKind) -> Self {
        Self {
            at: Instant::now(),
            kind,
        }
    }

    /// Estimate elapsed time from an earlier performance event.
    pub fn elapsed_since(&self, earlier: &Self) -> Option<Duration> {
        self.at.checked_duration_since(earlier.at)
    }
}

/// Data-file pipeline stage boundary or memory-pressure fact.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PipelinePerfEventKind {
    /// A shard scan task was spawned.
    ScanTaskStarted {
        /// Physical shard id.
        shard_id: u64,
        /// Snapshot memory reserved for this scan task.
        snapshot_memory_bytes: usize,
        /// Total data-file pipeline memory currently reserved.
        total_memory_bytes: usize,
    },
    /// A shard scan task finished.
    ScanTaskFinished {
        /// Physical shard id.
        shard_id: u64,
        /// Total data-file pipeline memory currently reserved.
        total_memory_bytes: usize,
    },
    /// Scan/decode work started for one Arrow batch.
    ScanBatchStarted {
        /// Physical shard id.
        shard_id: u64,
        /// Zero-based batch index within the shard scan task.
        batch_index: usize,
    },
    /// Scan/decode work produced one Arrow batch.
    ScanBatchCreated {
        /// Physical shard id.
        shard_id: u64,
        /// Zero-based batch index within the shard scan task.
        batch_index: usize,
        /// Rows decoded into the batch.
        row_count: u64,
        /// Estimated Arrow memory reserved for this batch.
        arrow_memory_bytes: usize,
        /// Total data-file pipeline memory currently reserved.
        total_memory_bytes: usize,
    },
    /// Parquet encoding started for one data file.
    ParquetEncodeStarted {
        /// Physical shard id.
        shard_id: u64,
        /// Zero-based batch index within the shard scan task.
        batch_index: usize,
    },
    /// Parquet encoding finished for one data file.
    ParquetEncodeFinished {
        /// Physical shard id.
        shard_id: u64,
        /// Zero-based batch index within the shard scan task.
        batch_index: usize,
        /// Encoded Parquet payload size in bytes.
        parquet_bytes: u64,
    },
    /// DFS/object-storage write started for one data file.
    DfsWriteStarted {
        /// Physical shard id.
        shard_id: u64,
        /// Zero-based batch index within the shard scan task.
        batch_index: usize,
        /// Encoded Parquet payload size in bytes.
        parquet_bytes: u64,
    },
    /// DFS/object-storage write finished for one data file.
    DfsWriteFinished {
        /// Physical shard id.
        shard_id: u64,
        /// Zero-based batch index within the shard scan task.
        batch_index: usize,
        /// Encoded Parquet payload size in bytes.
        parquet_bytes: u64,
    },
    /// Scan task spawning is blocked by the data-file memory budget.
    ReadTaskSpawnBlocked {
        /// Total data-file pipeline memory currently reserved.
        total_memory_bytes: usize,
        /// Memory threshold below which another scan task may be spawned.
        threshold_memory_bytes: usize,
        /// Scan tasks still waiting to be spawned.
        tasks_remaining: usize,
    },
}

/// Event emitted by the streamed packed-snapshot data-file pipeline.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum DataFilePipelineEvent {
    /// A shard scan produced one decoded shard batch and queued it for writing.
    ScannedBatch(DataFileScannedBatchEvent),
    /// One shard batch was encoded and written as a Parquet data file.
    DataFileWritten(ParquetFileStat),
    /// All data files for the table have been written.
    DataWritten(PackedExportDataWrittenEvent),
    /// The table metadata JSON file was written.
    MetaFileWritten(PackedExportMetadataWrittenEvent),
    /// A pipeline performance boundary or memory-pressure event.
    Perf(PipelinePerfEvent),
}

impl DataFilePipelineEvent {
    /// Return data-file facts for write-completion events.
    pub fn parquet_file_stat(&self) -> Option<&ParquetFileStat> {
        match self {
            Self::DataFileWritten(stat) => Some(stat),
            Self::ScannedBatch(_)
            | Self::DataWritten(_)
            | Self::MetaFileWritten(_)
            | Self::Perf(_) => None,
        }
    }
}

pub(super) struct ScannedDataBatch {
    batch: PackedArrowBatch,
    row_count: u64,
    executor_stats: ExecuteStats,
    _memory: Vec<DataFileMemoryReservation>,
}

struct DecodedScanResult {
    executor_stats: ExecuteStats,
}

fn new_decoded_execute_stats() -> ExecuteStats {
    let mut executor_stats = ExecuteStats::new(1);
    executor_stats.executor_types.push(BatchExecType::Unknown);
    executor_stats
}

fn merge_execute_stats(target: &mut ExecuteStats, source: ExecuteStats) {
    if target.summary_per_executor.len() < source.summary_per_executor.len() {
        target
            .summary_per_executor
            .resize(source.summary_per_executor.len(), Default::default());
    }
    for (target_summary, source_summary) in target
        .summary_per_executor
        .iter_mut()
        .zip(source.summary_per_executor)
    {
        *target_summary += source_summary;
    }

    target
        .scanned_rows_per_range
        .extend(source.scanned_rows_per_range);
    if target.executor_types.is_empty() {
        target.executor_types = source.executor_types;
    } else if target.executor_types.len() < source.executor_types.len() {
        target.executor_types.extend(
            source.executor_types[target.executor_types.len()..]
                .iter()
                .copied(),
        );
    }
}

struct DataFilePartResult {
    descriptor: IcebergSpecDataFile,
    stat: ParquetFileStat,
}

struct DataFileDescriptors {
    descriptors: Vec<IcebergSpecDataFile>,
}

pub(crate) async fn scan_table_arrow_batch(
    io: Arc<PackedExportIo>,
    read_ts: TimeStamp,
    table: ResolvedExportTable,
    shard_ranges: Vec<(ShardMeta, Range)>,
) -> Result<PackedArrowBatch> {
    let table_schema = Arc::new(Schemas::new(&table)?);
    let mut builder = ShardScanStream::new_record_batch_builder(
        table_schema.clone(),
        DATA_FILE_DECODE_BATCH_ROWS,
    );
    let decoder = PackedExportScanDecoder::new(table_schema);
    for (meta, range) in shard_ranges {
        let Some(snapshot_range) = io.open_shard_snapshot_range(meta, &range).await? else {
            continue;
        };
        let _ = decoder
            .visit_snapshot_range_decoded_batches(
                read_ts,
                snapshot_range.snap,
                snapshot_range.range.as_range_ref(),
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

    async fn visit_decoded_column_batch(
        &mut self,
        batch: DecodedColumnBatch,
        _executor_stats: ExecuteStats,
    ) -> Result<bool> {
        self.builder.append_columns(batch)?;
        Ok(true)
    }
}

struct ShardScanTask {
    shard_idx: usize,
    meta: ShardMeta,
    range: Range,
}

pub(super) struct ScannedShardBatch {
    shard_idx: usize,
    shard_id: u64,
    shard_data_sequence: u64,
    batch_idx: usize,
    scanned: ScannedDataBatch,
}

struct PackedExportScanDecoder {
    schema: Arc<Schemas>,
}

impl PackedExportScanDecoder {
    fn new(schema: Arc<Schemas>) -> Self {
        Self { schema }
    }

    fn schema(&self) -> &Arc<Schemas> {
        &self.schema
    }

    async fn visit_snapshot_range_decoded_batches(
        &self,
        read_ts: TimeStamp,
        snap: SnapAccess,
        range: RangeRef<'_>,
        visitor: &mut impl DecodedColumnBatchVisitor,
    ) -> Result<DecodedScanResult> {
        tikv_util::init_task_local(async {
            let storage = new_snapshot_tikv_storage(read_ts, snap.clone());
            let range = key_range_from(range);
            self.visit_storage_range_decoded_batches::<ApiV2, _>(
                storage, range, snap, None, visitor,
            )
            .await
        })
        .await
    }

    async fn visit_storage_range_decoded_batches<F: KvFormat, S: Storage>(
        &self,
        storage: S,
        range: KeyRange,
        columnar_snap: SnapAccess,
        expected_rows: Option<usize>,
        visitor: &mut impl DecodedColumnBatchVisitor,
    ) -> Result<DecodedScanResult> {
        let table_scan_request = self.build_table_scan();
        let eval_config = Arc::new(EvalConfig::default());
        let columnar_scanner = self.build_packed_export_columnar_scanner(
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
        let projection_executor = BatchProjectionExecutor::new(
            eval_config.clone(),
            table_scan_executor,
            self.build_export_projection_exprs(),
        )
        .map_err(|e| {
            ErrorKind::RawMessage(
                format_args!("failed to build packed export coprocessor projection: {e}")
                    .to_string(),
            )
        })?;
        let mut executor =
            BatchEnsureDecodedExecutor::new(eval_config, projection_executor).collect_summary(0);

        let mut appended_rows = 0;
        let mut pending_executor_stats = new_decoded_execute_stats();
        loop {
            let batch_rows = visitor.next_decode_batch_rows();
            if batch_rows == 0 {
                return Err(ErrorKind::RawMessage(
                    "table scan decode batch size must be positive".to_string(),
                )
                .into());
            }
            let result = executor.next_batch(batch_rows).await;
            let batch_executor_stats = Self::collect_decoded_scan_result(&mut executor);
            merge_execute_stats(
                &mut pending_executor_stats,
                batch_executor_stats.executor_stats,
            );
            let BatchExecuteResult {
                physical_columns,
                logical_rows,
                is_drained,
                warnings: _,
            } = result;
            let batch_appended_rows = logical_rows.len();
            appended_rows += batch_appended_rows;
            if batch_appended_rows > 0 {
                let executor_stats =
                    std::mem::replace(&mut pending_executor_stats, new_decoded_execute_stats());
                if !visitor
                    .visit_decoded_column_batch(
                        DecodedColumnBatch::new(physical_columns, logical_rows),
                        executor_stats,
                    )
                    .await?
                {
                    return Ok(DecodedScanResult {
                        executor_stats: pending_executor_stats,
                    });
                }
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
                    return Ok(DecodedScanResult {
                        executor_stats: pending_executor_stats,
                    });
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

    fn collect_decoded_scan_result(executor: &mut impl BatchExecutor) -> DecodedScanResult {
        let mut executor_stats = new_decoded_execute_stats();
        executor.collect_exec_stats(&mut executor_stats);
        DecodedScanResult { executor_stats }
    }

    fn build_packed_export_columnar_scanner(
        &self,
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

    fn build_table_scan(&self) -> tipb::TableScan {
        let mut table_scan = tipb::TableScan::default();
        table_scan.set_table_id(self.schema.table_id());
        table_scan.set_columns(
            self.schema
                .tipb_scan_columns()
                .cloned()
                .collect::<Vec<_>>()
                .into(),
        );
        table_scan.set_primary_column_ids(self.schema.primary_column_ids().to_vec());
        table_scan.set_primary_prefix_column_ids(self.schema.primary_prefix_column_ids().to_vec());
        table_scan
    }

    fn build_export_projection_exprs(&self) -> Vec<tipb::Expr> {
        self.schema
            .export_column_scan_offsets()
            .iter()
            .map(|offset| {
                let mut expr = tipb::Expr::default();
                expr.set_tp(tipb::ExprType::ColumnRef);
                expr.mut_val()
                    .encode_i64(*offset as i64)
                    .expect("encoding column reference offset into Vec cannot fail");
                expr
            })
            .collect()
    }
}

/// Stateful batch builder for one shard-aligned snapshot pass.
///
/// Keeping one pass per shard avoids reopening the same shard snapshot and
/// bounds each non-empty shard batch before it is written as a data file.
struct ShardScanStream {
    decoder: PackedExportScanDecoder,
    shard_idx: usize,
    shard_id: u64,
    shard_data_sequence: u64,
    sender: mpsc::UnboundedSender<Result<DataFilePipelineWorkEvent>>,
    builder: ArrowRecordBatchBuilder,
    memory_budget: DataFileMemoryBudget,
    snap_memory: Option<DataFileMemoryReservation>,
    max_arrow_batch_size_bytes: usize,
    arrow_memory: Vec<DataFileMemoryReservation>,
    reserved_arrow_bytes: usize,
    current_arrow_batch_size_bytes: usize,
    pending_executor_stats: ExecuteStats,
    current_batch_idx: usize,
    current_batch_started: bool,
}

impl ShardScanStream {
    fn new_record_batch_builder(
        schema: Arc<Schemas>,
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

    fn empty_arrow_batch(schema: Arc<Schemas>) -> Result<PackedArrowBatch> {
        Self::new_record_batch_builder(schema, 0).finish()
    }

    async fn scan_range(
        mut self,
        read_ts: txn_types::TimeStamp,
        snapshot_range: Option<crate::snapshot_reader::PackedSnapshotRange>,
    ) -> Result<bool> {
        if let Some(snapshot_range) = snapshot_range {
            let crate::snapshot_reader::PackedSnapshotRange { snap, range } = snapshot_range;
            let decoder = PackedExportScanDecoder::new(self.decoder.schema().clone());
            let mut visitor = ShardScanBatchVisitor { stream: &mut self };
            let result = decoder
                .visit_snapshot_range_decoded_batches(
                    read_ts,
                    snap,
                    range.as_range_ref(),
                    &mut visitor,
                )
                .await?;
            self.add_pending_executor_stats(result.executor_stats);
        }
        drop(self.snap_memory.take());
        self.finish().await
    }

    fn emit_perf_event(&self, kind: PipelinePerfEventKind) -> bool {
        send_scan_event(
            &self.sender,
            Ok(DataFilePipelineWorkEvent::Perf(PipelinePerfEvent::new(
                kind,
            ))),
        )
    }

    fn ensure_current_batch_started(&mut self) -> bool {
        if self.current_batch_started {
            return true;
        }
        self.current_batch_started = true;
        self.emit_perf_event(PipelinePerfEventKind::ScanBatchStarted {
            shard_id: self.shard_id,
            batch_index: self.current_batch_idx,
        })
    }

    fn add_pending_executor_stats(&mut self, executor_stats: ExecuteStats) {
        merge_execute_stats(&mut self.pending_executor_stats, executor_stats);
    }

    fn reserve_arrow_memory_after_scan_batch(&mut self) {
        let current_bytes = self.builder.estimated_memory_bytes();
        self.reserve_arrow_memory_bytes(current_bytes);
    }

    fn reserve_arrow_memory_bytes(&mut self, current_bytes: usize) {
        self.current_arrow_batch_size_bytes = current_bytes;
        if current_bytes <= self.reserved_arrow_bytes {
            return;
        }
        self.arrow_memory.push(
            self.memory_budget
                .reserve(current_bytes - self.reserved_arrow_bytes),
        );
        self.reserved_arrow_bytes = current_bytes;
    }

    fn should_flush_arrow_batch(&self) -> bool {
        !self.builder.is_empty()
            && self.current_arrow_batch_size_bytes >= self.max_arrow_batch_size_bytes
    }

    fn flush_current_batch(&mut self) -> Result<bool> {
        if self.builder.is_empty() {
            return Ok(true);
        }
        self.reserve_arrow_memory_after_scan_batch();
        let schema = self.decoder.schema().clone();
        let builder = std::mem::replace(
            &mut self.builder,
            Self::new_record_batch_builder(schema.clone(), DATA_FILE_DECODE_BATCH_ROWS),
        );
        let batch = builder.finish()?;
        self.reserve_arrow_memory_bytes(arrow_batch_memory_bytes(&batch));
        let row_count = u64::try_from(batch.row_count()).with_context(format_args!(
            "failed to report row count for {}.{} data file shard batch",
            schema.database_name(),
            schema.table_name()
        ))?;
        let scanned = ScannedDataBatch {
            batch,
            row_count,
            executor_stats: std::mem::replace(
                &mut self.pending_executor_stats,
                new_decoded_execute_stats(),
            ),
            _memory: std::mem::take(&mut self.arrow_memory),
        };
        let batch_idx = self.current_batch_idx;
        let arrow_memory_bytes = self.current_arrow_batch_size_bytes;
        self.reserved_arrow_bytes = 0;
        self.current_arrow_batch_size_bytes = 0;
        self.current_batch_idx += 1;
        self.current_batch_started = false;
        if !self.emit_perf_event(PipelinePerfEventKind::ScanBatchCreated {
            shard_id: self.shard_id,
            batch_index: batch_idx,
            row_count,
            arrow_memory_bytes,
            total_memory_bytes: self.memory_budget.in_use_bytes(),
        }) {
            return Ok(false);
        }
        let sent = send_scan_event(
            &self.sender,
            Ok(DataFilePipelineWorkEvent::ScannedBatch(ScannedShardBatch {
                shard_idx: self.shard_idx,
                shard_id: self.shard_id,
                shard_data_sequence: self.shard_data_sequence,
                batch_idx,
                scanned,
            })),
        );
        Ok(sent)
    }

    async fn finish(mut self) -> Result<bool> {
        self.flush_current_batch()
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

    async fn visit_decoded_column_batch(
        &mut self,
        batch: DecodedColumnBatch,
        executor_stats: ExecuteStats,
    ) -> Result<bool> {
        if !self.stream.ensure_current_batch_started() {
            return Ok(false);
        }
        self.stream.builder.append_columns(batch)?;
        self.stream.add_pending_executor_stats(executor_stats);
        self.stream.reserve_arrow_memory_after_scan_batch();
        if self.stream.should_flush_arrow_batch() {
            return self.stream.flush_current_batch();
        }
        Ok(true)
    }
}

fn send_scan_event(
    sender: &mpsc::UnboundedSender<Result<DataFilePipelineWorkEvent>>,
    event: Result<DataFilePipelineWorkEvent>,
) -> bool {
    sender.send(event).is_ok()
}

async fn write_data_file_part_task(
    io: Arc<PackedExportIo>,
    sender: mpsc::UnboundedSender<Result<DataFilePipelineWorkEvent>>,
    data_location: ObjectLocation,
    shard_id: u64,
    batch_idx: usize,
    scanned: ScannedDataBatch,
) -> Result<()> {
    send_write_event(
        &sender,
        DataFilePipelineWorkEvent::Perf(PipelinePerfEvent::new(
            PipelinePerfEventKind::ParquetEncodeStarted {
                shard_id,
                batch_index: batch_idx,
            },
        )),
    )?;
    let parquet = scanned.batch.encode_parquet_bytes()?;
    let parquet_bytes = u64::try_from(parquet.bytes.len()).with_context(format_args!(
        "failed to report encoded parquet size for shard {shard_id} batch {batch_idx}"
    ))?;
    send_write_event(
        &sender,
        DataFilePipelineWorkEvent::Perf(PipelinePerfEvent::new(
            PipelinePerfEventKind::ParquetEncodeFinished {
                shard_id,
                batch_index: batch_idx,
                parquet_bytes,
            },
        )),
    )?;
    send_write_event(
        &sender,
        DataFilePipelineWorkEvent::Perf(PipelinePerfEvent::new(
            PipelinePerfEventKind::DfsWriteStarted {
                shard_id,
                batch_index: batch_idx,
                parquet_bytes,
            },
        )),
    )?;
    let parquet_facts = io
        .write_parquet_object(&parquet, data_location.key())
        .await?;
    send_write_event(
        &sender,
        DataFilePipelineWorkEvent::Perf(PipelinePerfEvent::new(
            PipelinePerfEventKind::DfsWriteFinished {
                shard_id,
                batch_index: batch_idx,
                parquet_bytes: parquet_facts.file_size_bytes,
            },
        )),
    )?;

    let stat = ParquetFileStat {
        shard_id,
        batch_index: batch_idx,
        row_count: scanned.row_count,
        parquet_bytes: parquet_facts.file_size_bytes,
    };
    send_write_event(
        &sender,
        DataFilePipelineWorkEvent::DataFileWritten(DataFilePartResult {
            descriptor: parquet_facts.describe_at_location(data_location.location())?,
            stat,
        }),
    )?;
    Ok(())
}

fn send_write_event(
    sender: &mpsc::UnboundedSender<Result<DataFilePipelineWorkEvent>>,
    event: DataFilePipelineWorkEvent,
) -> Result<()> {
    sender.send(Ok(event)).map_err(|_| {
        ErrorKind::RawMessage("data file write event receiver closed".to_string()).into()
    })
}

fn data_file_descriptors_from_results(results: Vec<DataFilePartResult>) -> DataFileDescriptors {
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
    fn new(config: &DataFilePipelineConfig) -> Self {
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
struct DataFilePipelineConfig {
    read_ts: txn_types::TimeStamp,
    cluster_id: u64,
    memory_budget_bytes: usize,
    read_task_spawn_threshold: f64,
    max_arrow_batch_size_bytes: usize,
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
    DataFileWritten(DataFilePartResult),
    Perf(PipelinePerfEvent),
}

pub(crate) struct DataFilePipeline {
    config: DataFilePipelineConfig,
    hook: Box<PackedExportProgressObserver>,
    table_root: IcebergTableLocation,
    /// Immutable table schema shared by scan batches, Arrow record batches,
    /// Parquet writers, and Iceberg metadata.
    schema: Arc<Schemas>,
    metadata_stage: MetadataStage,

    scan: DataFileScanStage,
    write: DataFileWriteStage,
}

impl DataFilePipeline {
    pub(crate) fn new(
        io: Arc<PackedExportIo>,
        cluster_id: u64,
        keyspace_id: u32,
        export_config: &mut PackedExportContextConfig,
        table: &ResolvedExportTable,
        table_location: ObjectLocation,
        shard_metas: &[ShardMeta],
    ) -> Result<Self> {
        let schema = Arc::new(Schemas::new(table)?);
        let metadata = schema.build_table_metadata(table_location.location())?;
        let hook = std::mem::replace(
            &mut export_config.export_progress_observer,
            Box::new(|_, _| {}),
        );
        let mut config = DataFilePipelineConfig {
            read_ts: export_config.read_ts,
            cluster_id,
            memory_budget_bytes: export_config.memory_budget_bytes,
            read_task_spawn_threshold: export_config.read_task_spawn_threshold,
            max_arrow_batch_size_bytes: export_config.max_arrow_batch_size_bytes,
        };
        config.max_arrow_batch_size_bytes = config.max_arrow_batch_size_bytes.max(1);
        let table_root = IcebergTableLocation::new(table_location);
        let metadata_io = io.clone();
        let write = DataFileWriteStage::new(io.clone(), config.clone(), table_root.clone());
        let scan = DataFileScanStage::new(io, config.clone(), schema.clone());
        let metadata_stage = MetadataStage::new(metadata_io, TableExportContext::new(metadata));
        let mut pipeline = Self {
            config,
            hook,
            table_root,
            schema,
            metadata_stage,
            scan,
            write,
        };
        let scan_range = Range::of_table(keyspace_id, &table.table_info);
        let scan_tasks = shard_scan_ranges_with_metas(shard_metas, &scan_range)
            .into_iter()
            .enumerate()
            .map(|(shard_idx, (meta, range))| ShardScanTask {
                shard_idx,
                meta,
                range,
            })
            .collect::<std::collections::VecDeque<_>>();
        pipeline.scan.tasks = scan_tasks;
        Ok(pipeline)
    }

    pub(crate) async fn run(&mut self) -> Result<PublishedIcebergTableFacts> {
        self.scan.spawn_ready_tasks()?;

        while self.has_pending_work() {
            if self.scan.is_idle() {
                self.scan.close_receiver();
            }
            if self.write.is_idle() {
                self.write.close_receiver();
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
        let statistics = PackedExportTableStatistics::from_data_files(&published.descriptors)?;
        self.emit_progress_event(DataFilePipelineEvent::DataWritten(
            PackedExportDataWrittenEvent {
                descriptors: published.descriptors.clone(),
                statistics: statistics.clone(),
            },
        ));
        let DataFileDescriptors { descriptors } = published;
        let facts = self
            .metadata_stage
            .export_metadata(descriptors, statistics)
            .await?;
        self.emit_progress_event(DataFilePipelineEvent::MetaFileWritten(
            PackedExportMetadataWrittenEvent {
                metadata_file: facts.metadata_file.clone(),
            },
        ));
        Ok(facts)
    }

    pub(crate) fn into_progress_observer(self) -> Box<PackedExportProgressObserver> {
        self.hook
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
                let shard_id = joined
                    .expect("scan join set is non-empty")
                    .map_err(data_file_scan_join_error)??;
                Ok(Some(DataFilePipelineWorkEvent::Perf(PipelinePerfEvent::new(
                    PipelinePerfEventKind::ScanTaskFinished {
                        shard_id,
                        total_memory_bytes: self.scan.memory_budget.in_use_bytes(),
                    },
                ))))
            }
            joined = self.write.join_set.join_next(), if !self.write.join_set.is_empty() => {
                joined
                    .expect("write join set is non-empty")
                    .map_err(data_file_join_error)??;
                Ok(None)
            }
            written = self.write.receiver.recv(), if self.write.receiver_open => {
                match written {
                    Some(Ok(event)) => Ok(Some(event)),
                    Some(Err(err)) => Err(err),
                    None => {
                        if !self.write.is_idle() {
                            return Err(crate::Error::from(ErrorKind::RawMessage(
                                "data file write channel closed before write workers finished".to_string(),
                            )));
                        }
                        self.write.receiver_open = false;
                        Ok(None)
                    }
                }
            }
            scanned = self.scan.receiver.recv(), if self.scan.receiver_open => {
                match scanned {
                    Some(Ok(event)) => Ok(Some(event)),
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
        match event {
            DataFilePipelineWorkEvent::ScannedBatch(scanned) => {
                self.emit_progress_event(DataFilePipelineEvent::ScannedBatch(
                    DataFileScannedBatchEvent {
                        shard_id: scanned.shard_id,
                        batch_index: scanned.batch_idx,
                        row_count: scanned.scanned.row_count,
                        executor_stats: scanned.scanned.executor_stats.clone(),
                    },
                ));
                self.write.spawn_write_task(scanned);
                Ok(())
            }
            DataFilePipelineWorkEvent::DataFileWritten(write_result) => {
                self.emit_progress_event(DataFilePipelineEvent::DataFileWritten(
                    write_result.stat.clone(),
                ));
                self.write.record_result(write_result);
                Ok(())
            }
            DataFilePipelineWorkEvent::Perf(perf_event) => {
                self.emit_progress_event(DataFilePipelineEvent::Perf(perf_event));
                Ok(())
            }
        }
    }

    fn emit_progress_event(&mut self, event: DataFilePipelineEvent) {
        let state = self.runtime_state();
        (self.hook)(&state, &event);
    }
}

struct DataFileScanStage {
    io: Arc<PackedExportIo>,
    config: DataFilePipelineConfig,
    schema: Arc<Schemas>,
    memory_budget: DataFileMemoryBudget,

    tasks: std::collections::VecDeque<ShardScanTask>,
    sender: mpsc::UnboundedSender<Result<DataFilePipelineWorkEvent>>,
    receiver: mpsc::UnboundedReceiver<Result<DataFilePipelineWorkEvent>>,
    join_set: tokio::task::JoinSet<Result<u64>>,
    receiver_open: bool,
    memory_blocked_reported: bool,
}

impl DataFileScanStage {
    fn new(io: Arc<PackedExportIo>, config: DataFilePipelineConfig, schema: Arc<Schemas>) -> Self {
        let (sender, receiver) = mpsc::unbounded_channel();
        let memory_budget = DataFileMemoryBudget::new(&config);
        Self {
            io,
            config,
            schema,
            memory_budget,
            tasks: std::collections::VecDeque::new(),
            sender,
            receiver,
            join_set: tokio::task::JoinSet::new(),
            receiver_open: true,
            memory_blocked_reported: false,
        }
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
        let mut spawned = false;
        while !self.tasks.is_empty() && self.memory_budget.can_spawn_read_task() {
            self.spawn_next_task()?;
            spawned = true;
        }
        if spawned {
            self.memory_blocked_reported = false;
        }
        if !self.tasks.is_empty()
            && !self.memory_budget.can_spawn_read_task()
            && !self.memory_blocked_reported
        {
            let _ = send_scan_event(
                &self.sender,
                Ok(DataFilePipelineWorkEvent::Perf(PipelinePerfEvent::new(
                    PipelinePerfEventKind::ReadTaskSpawnBlocked {
                        total_memory_bytes: self.memory_budget.in_use_bytes(),
                        threshold_memory_bytes: self
                            .memory_budget
                            .read_task_spawn_threshold_bytes(),
                        tasks_remaining: self.tasks.len(),
                    },
                ))),
            );
            self.memory_blocked_reported = true;
        }
        Ok(())
    }

    fn spawn_next_task(&mut self) -> Result<()> {
        let Some(task) = self.tasks.pop_front() else {
            return Ok(());
        };

        let sender = self.sender.clone();
        let io = self.io.clone();
        let read_ts = self.config.read_ts;
        let schema = self.schema.clone();
        let memory_budget = self.memory_budget.clone();
        let max_arrow_batch_size_bytes = self.config.max_arrow_batch_size_bytes;
        let snapshot_memory_bytes = estimated_shard_memory_bytes(&task.meta);
        let snap_memory = memory_budget.reserve(snapshot_memory_bytes);
        let _ = send_scan_event(
            &self.sender,
            Ok(DataFilePipelineWorkEvent::Perf(PipelinePerfEvent::new(
                PipelinePerfEventKind::ScanTaskStarted {
                    shard_id: task.meta.id,
                    snapshot_memory_bytes,
                    total_memory_bytes: memory_budget.in_use_bytes(),
                },
            ))),
        );

        self.join_set.spawn(async move {
            let shard_idx = task.shard_idx;
            let shard_id = task.meta.id;
            let shard_data_sequence = task.meta.data_persisted_log_index();
            let stream = ShardScanStream {
                decoder: PackedExportScanDecoder::new(schema.clone()),
                shard_idx,
                shard_id,
                shard_data_sequence,
                sender: sender.clone(),
                builder: ShardScanStream::new_record_batch_builder(
                    schema,
                    DATA_FILE_DECODE_BATCH_ROWS,
                ),
                memory_budget,
                snap_memory: Some(snap_memory),
                max_arrow_batch_size_bytes,
                arrow_memory: Vec::new(),
                reserved_arrow_bytes: 0,
                current_arrow_batch_size_bytes: 0,
                pending_executor_stats: new_decoded_execute_stats(),
                current_batch_idx: 0,
                current_batch_started: false,
            };

            let ShardScanTask { meta, range, .. } = task;
            let scan_result = async {
                let snapshot_range = io.open_shard_snapshot_range(meta, &range).await?;
                stream.scan_range(read_ts, snapshot_range).await
            }
            .await;
            if let Err(err) = scan_result {
                let _ = sender.send(Err(err));
            }
            Ok(shard_id)
        });
        Ok(())
    }
}

struct DataFileWriteStage {
    io: Arc<PackedExportIo>,
    config: DataFilePipelineConfig,
    table_root: IcebergTableLocation,
    sender: mpsc::UnboundedSender<Result<DataFilePipelineWorkEvent>>,
    receiver: mpsc::UnboundedReceiver<Result<DataFilePipelineWorkEvent>>,
    join_set: tokio::task::JoinSet<Result<()>>,
    receiver_open: bool,
    results: Vec<DataFilePartResult>,
}

impl DataFileWriteStage {
    fn new(
        io: Arc<PackedExportIo>,
        config: DataFilePipelineConfig,
        table_root: IcebergTableLocation,
    ) -> Self {
        let (sender, receiver) = mpsc::unbounded_channel();
        Self {
            io,
            config,
            table_root,
            sender,
            receiver,
            join_set: tokio::task::JoinSet::new(),
            receiver_open: true,
            results: Vec::new(),
        }
    }

    fn has_pending_work(&self) -> bool {
        !self.join_set.is_empty() || self.receiver_open
    }

    fn is_idle(&self) -> bool {
        self.join_set.is_empty()
    }

    fn close_receiver(&mut self) {
        self.receiver.close();
    }

    fn spawn_write_task(&mut self, scanned: ScannedShardBatch) {
        let ScannedShardBatch {
            shard_idx: _,
            shard_id,
            shard_data_sequence,
            batch_idx,
            scanned,
        } = scanned;
        let data_location = self.table_root.data_location_for_shard_data(
            self.config.cluster_id,
            shard_id,
            shard_data_sequence,
            batch_idx,
        );
        let io = self.io.clone();
        let sender = self.sender.clone();
        self.join_set.spawn(async move {
            write_data_file_part_task(io, sender, data_location, shard_id, batch_idx, scanned).await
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
    schema: Arc<Schemas>,
) -> Result<IcebergSpecDataFile> {
    let parquet = ShardScanStream::empty_arrow_batch(schema)?.encode_parquet_bytes()?;
    let parquet_facts = io
        .write_parquet_object(&parquet, data_location.key())
        .await?;
    parquet_facts.describe_at_location(data_location.location())
}
