// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::{Duration, Instant},
};

use arrow_array::{ArrayRef, RecordBatch};
use iceberg::spec::{
    DataContentType as IcebergSpecDataContentType, DataFile as IcebergSpecDataFile,
    DataFileBuilder as IcebergSpecDataFileBuilder, DataFileFormat as IcebergSpecDataFileFormat,
    Struct as IcebergSpecStruct,
};
use kvengine::ShardMeta;
use tidb_query_common::execute_stats::ExecuteStats;
use tidb_query_datatype::codec::batch::LazyBatchColumnVec;

mod iceberg_parquet;
mod scan;
mod write;

use iceberg_parquet::IcebergParquetWriter;
pub(crate) use iceberg_parquet::ObjectLocation;
pub use iceberg_parquet::{
    IcebergMetadataFileFacts, IcebergSnapshotManifestFacts, IcebergTableMetadataExt,
    PackedExportTableStatistics, PublishedIcebergTableFacts, WrittenIcebergObject,
};
#[cfg(any(test, feature = "testexport"))]
pub(crate) use scan::scan_table_arrow_batch;
use scan::{DataFileScanStage, ScanStageEvent, ShardScanTask};
use write::{DataFileWriteStage, WriteStageEvent};

use crate::{
    ErrorKind, IcebergDataFileFacts, ResolvedExportTable, Result, ResultContext, Schemas,
    context::{
        PackedExportContextConfig, PackedExportIo, PackedExportProgressObserver,
        PackedExportTablePublishedEvent,
    },
    type_codec::arrow::ArrowColumnBuilder,
    utils::{Range, shard_scan_ranges_with_metas},
};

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

pub(crate) const DATA_FILE_DECODE_BATCH_ROWS: usize = 8192;

fn new_record_batch_builder(schema: Arc<Schemas>, row_capacity: usize) -> ArrowRecordBatchBuilder {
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
    new_record_batch_builder(schema, 0).finish()
}

/// File facts for one shard batch that became one Iceberg data file.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FileStat {
    /// Physical shard id that produced this shard batch.
    pub shard_id: u64,
    /// Zero-based batch index within the shard scan task.
    pub batch_index: usize,
    /// Rows written into this Parquet data file.
    pub row_count: u64,
    /// Encoded data-file payload size in bytes.
    pub bytes: u64,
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
    /// Table-scan stage performance event.
    Scan(PipelineScanPerfEventKind),
    /// Data-file write stage performance event.
    Write(PipelineWritePerfEventKind),
    /// Pipeline scheduling or back-pressure event.
    Scheduler(PipelineSchedulerPerfEventKind),
}

/// Table-scan stage boundary or memory fact.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PipelineScanPerfEventKind {
    /// A shard scan task was spawned.
    TaskStarted {
        /// Physical shard id.
        shard_id: u64,
        /// Snapshot memory reserved for this scan task.
        snapshot_memory_bytes: usize,
        /// Total data-file pipeline memory currently reserved.
        total_memory_bytes: usize,
    },
    /// A shard scan task finished.
    TaskFinished {
        /// Physical shard id.
        shard_id: u64,
        /// Total data-file pipeline memory currently reserved.
        total_memory_bytes: usize,
    },
    /// Scan/decode work started for one Arrow batch.
    BatchStarted {
        /// Physical shard id.
        shard_id: u64,
        /// Zero-based batch index within the shard scan task.
        batch_index: usize,
    },
    /// Scan/decode work produced one Arrow batch.
    BatchCreated {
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
}

/// Data-file write stage boundary fact.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PipelineWritePerfEventKind {
    /// Data-file encoding started for one shard batch.
    DataFileEncodeStarted {
        /// Physical shard id.
        shard_id: u64,
        /// Zero-based batch index within the shard scan task.
        batch_index: usize,
    },
    /// Data-file encoding finished for one shard batch.
    DataFileEncodeFinished {
        /// Physical shard id.
        shard_id: u64,
        /// Zero-based batch index within the shard scan task.
        batch_index: usize,
        /// Encoded data-file payload size in bytes.
        bytes: u64,
    },
    /// Object-storage write started for one data file.
    ObjectWriteStarted {
        /// Physical shard id.
        shard_id: u64,
        /// Zero-based batch index within the shard scan task.
        batch_index: usize,
        /// Encoded data-file payload size in bytes.
        bytes: u64,
    },
    /// Object-storage write finished for one data file.
    ObjectWriteFinished {
        /// Physical shard id.
        shard_id: u64,
        /// Zero-based batch index within the shard scan task.
        batch_index: usize,
        /// Encoded data-file payload size in bytes.
        bytes: u64,
    },
}

/// Pipeline scheduler or back-pressure fact.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PipelineSchedulerPerfEventKind {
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
    /// One shard batch was encoded and written as an Iceberg data file.
    DataFileWritten(FileStat),
    /// All data files and metadata artifacts for the table have been written.
    TablePublished(PackedExportTablePublishedEvent),
    /// A pipeline performance boundary or memory-pressure event.
    Perf(PipelinePerfEvent),
}

impl DataFilePipelineEvent {
    /// Return data-file facts for write-completion events.
    pub fn data_file_stat(&self) -> Option<&FileStat> {
        match self {
            Self::DataFileWritten(stat) => Some(stat),
            Self::ScannedBatch(_) | Self::TablePublished(_) | Self::Perf(_) => None,
        }
    }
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

pub(super) struct ScannedDataBatch {
    batch: PackedArrowBatch,
    row_count: u64,
    executor_stats: ExecuteStats,
    _memory: Vec<DataFileMemoryReservation>,
}

fn data_file_join_error(error: tokio::task::JoinError) -> crate::Error {
    ErrorKind::RawMessage(format_args!("data file encode/write worker failed: {error}").to_string())
        .into()
}

fn data_file_scan_join_error(error: tokio::task::JoinError) -> crate::Error {
    ErrorKind::RawMessage(format_args!("data file scan worker failed: {error}").to_string()).into()
}

#[derive(Clone)]
struct DataFilePipelineConfig {
    read_ts: txn_types::TimeStamp,
    cluster_id: u64,
    memory_budget_bytes: usize,
    read_task_spawn_threshold: f64,
    max_arrow_batch_size_bytes: usize,
}

enum DataFilePipelineStageEvent {
    Scan(ScanStageEvent),
    Write(WriteStageEvent),
}

pub(crate) struct DataFilePipeline {
    hook: Box<PackedExportProgressObserver>,
    /// Immutable table schema shared by scan batches, Arrow record batches,
    /// Parquet writers, and Iceberg metadata.
    schema: Arc<Schemas>,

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
            Box::new(|_| {}),
        );
        let mut config = DataFilePipelineConfig {
            read_ts: export_config.read_ts,
            cluster_id,
            memory_budget_bytes: export_config.memory_budget_bytes,
            read_task_spawn_threshold: export_config.read_task_spawn_threshold,
            max_arrow_batch_size_bytes: export_config.max_arrow_batch_size_bytes,
        };
        config.max_arrow_batch_size_bytes = config.max_arrow_batch_size_bytes.max(1);
        let writer =
            IcebergParquetWriter::new(io.clone(), config.cluster_id, table_location, metadata);
        let write = DataFileWriteStage::new(writer);
        let scan = DataFileScanStage::new(io, config.clone(), schema.clone());
        let mut pipeline = Self {
            hook,
            schema,
            scan,
            write,
        };
        let scan_range = Range::of_table(keyspace_id, &table.table_info);
        let scan_tasks = shard_scan_ranges_with_metas(shard_metas, &scan_range)
            .into_iter()
            .map(|(meta, range)| ShardScanTask { meta, range })
            .collect::<std::collections::VecDeque<_>>();
        pipeline.scan.set_tasks(scan_tasks);
        Ok(pipeline)
    }

    pub(crate) async fn run(&mut self) -> Result<PublishedIcebergTableFacts> {
        while self.has_pending_work() {
            if !self.scan.has_pending_work() {
                self.write.close();
            }

            if let Some(event) = self.next_event().await? {
                self.handle_event(event).await?;
            }
        }

        let (published, facts) = self.write.publish(self.schema.clone()).await?;
        self.emit(DataFilePipelineEvent::TablePublished(published));
        Ok(facts)
    }

    pub(crate) fn into_progress_observer(self) -> Box<PackedExportProgressObserver> {
        self.hook
    }

    fn has_pending_work(&self) -> bool {
        self.scan.has_pending_work() || self.write.has_pending_work()
    }

    async fn next_event(&mut self) -> Result<Option<DataFilePipelineStageEvent>> {
        let scan_pending = self.scan.has_pending_work();
        let write_pending = self.write.has_pending_work();
        tokio::select! {
            event = self.scan.next_event(), if scan_pending => {
                event.map(|event| event.map(DataFilePipelineStageEvent::Scan))
            }
            event = self.write.next_event(), if write_pending => {
                event.map(|event| event.map(DataFilePipelineStageEvent::Write))
            }
        }
    }

    async fn handle_event(&mut self, event: DataFilePipelineStageEvent) -> Result<()> {
        match event {
            DataFilePipelineStageEvent::Scan(ScanStageEvent::ScannedBatch(scanned)) => {
                self.emit(DataFilePipelineEvent::ScannedBatch(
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
            DataFilePipelineStageEvent::Scan(ScanStageEvent::Perf(perf_event)) => {
                self.emit(DataFilePipelineEvent::Perf(perf_event));
                Ok(())
            }
            DataFilePipelineStageEvent::Write(WriteStageEvent::DataFileWritten {
                descriptor,
                stat,
            }) => {
                self.emit(DataFilePipelineEvent::DataFileWritten(stat));
                self.write.record_data_file(descriptor);
                Ok(())
            }
            DataFilePipelineStageEvent::Write(WriteStageEvent::Perf(perf_event)) => {
                self.emit(DataFilePipelineEvent::Perf(perf_event));
                Ok(())
            }
        }
    }

    fn emit(&mut self, event: DataFilePipelineEvent) {
        (self.hook)(&event);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        PackedExportContextConfig,
        test_util::{SnapshotOrdersFixture, block_on},
        utils::Range,
    };

    #[test]
    fn data_file_pipeline_writes_buffered_scan_batches_after_scan_task_finishes() {
        let mut fixture = SnapshotOrdersFixture::new(false);
        let table = fixture.resolve_orders();
        let warehouse_root = fixture.ctx.io().object_location("warehouse").unwrap();
        let table_location = table.table_location_under(&warehouse_root).unwrap();
        let scan_range = Range::of_table(fixture.ctx.keyspace_id(), &table.table_info);
        let shard_metas = fixture
            .ctx
            .shard_scan_ranges_with_metas(&scan_range)
            .into_iter()
            .map(|(meta, _)| meta)
            .collect::<Vec<_>>();
        let mut export_config = PackedExportContextConfig {
            read_ts: fixture.ctx.read_ts(),
            warehouse_root_object_key: "warehouse".to_owned(),
            ..Default::default()
        };

        let facts = block_on(async {
            let mut pipeline = DataFilePipeline::new(
                fixture.ctx.io(),
                0,
                fixture.ctx.keyspace_id(),
                &mut export_config,
                &table,
                table_location,
                &shard_metas,
            )
            .unwrap();
            pipeline.scan.join_next_task_for_test().await.unwrap();

            pipeline.run().await.unwrap()
        });

        assert_eq!(facts.statistics.parquet_files, 1);
        assert_eq!(facts.statistics.row_count, 1);
    }
}
