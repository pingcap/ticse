// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    mem,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::{Duration, Instant},
};

use async_trait::async_trait;
use iceberg::spec::{
    DataContentType as IcebergSpecDataContentType, DataFile as IcebergSpecDataFile,
    DataFileBuilder as IcebergSpecDataFileBuilder, DataFileFormat as IcebergSpecDataFileFormat,
    Struct as IcebergSpecStruct,
};
use kvengine::ShardMeta;
use tokio::sync::mpsc;

use super::metadata::{IcebergTableLocation, ObjectLocation};
use crate::{
    ErrorKind, ExportColumns, ExportRowSchema, IcebergColumnBatch, IcebergDataFileFacts,
    ResolvedExportTable, Result, ResultContext, context::PackedExportIo, export::TableRowKeyRange,
    row_schema::DecodedColumnBatchVisitor,
};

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

/// Default row bound for one streamed Parquet data file in the packed publish
/// path. It keeps real TPCC-sized shards from becoming single giant payloads.
pub(crate) const DATA_FILE_ROW_LIMIT: usize = 500_000;
const DATA_FILE_DECODE_BATCH_ROWS: usize = 8192;
const DATA_FILE_SCAN_TASK_LIMIT: usize = 3;

/// Default in-memory budget for pending columnar data during streamed data-file
/// publishing.
///
/// The publisher may scan shards faster than it can Parquet-encode and write
/// data files. This quota bounds the in-flight columnar data (scan batches) by
/// pausing further scanning until writes complete.
pub(crate) const DATA_FILE_PENDING_DATA_MEMORY_QUOTA_BYTES: usize = 1024 * 1024 * 1024;

/// Upper bound for test-only publish memory quotas under the ten-core
/// playground budget.
#[cfg(test)]
pub(crate) const DATA_FILE_PLAYGROUND_MAX_PENDING_DATA_MEMORY_QUOTA_BYTES: usize =
    8 * DATA_FILE_PENDING_DATA_MEMORY_QUOTA_BYTES;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct DataFileResourceLimits {
    pub(crate) pending_data_memory_quota_bytes: usize,
}

impl DataFileResourceLimits {
    pub(crate) const fn defaults() -> Self {
        Self {
            pending_data_memory_quota_bytes: DATA_FILE_PENDING_DATA_MEMORY_QUOTA_BYTES,
        }
    }

    #[cfg(test)]
    pub(crate) fn for_playground(pending_data_memory_quota_bytes: usize) -> Result<Self> {
        if pending_data_memory_quota_bytes == 0 {
            return Err(ErrorKind::RawMessage(
                "playground publish pending data memory quota must be positive".to_string(),
            )
            .into());
        }
        if pending_data_memory_quota_bytes
            > DATA_FILE_PLAYGROUND_MAX_PENDING_DATA_MEMORY_QUOTA_BYTES
        {
            return Err(ErrorKind::RawMessage(
                format_args!(
                    "playground publish pending data memory quota {pending_data_memory_quota_bytes} exceeds bounded cap {}",
                    DATA_FILE_PLAYGROUND_MAX_PENDING_DATA_MEMORY_QUOTA_BYTES
                )
                .to_string(),
            )
            .into());
        }
        Ok(Self {
            pending_data_memory_quota_bytes,
        })
    }
}

/// Timing facts for one row chunk that became one Iceberg Parquet data file.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PackedExportDataFileTiming {
    /// Monotonic part number under the Iceberg table's `data/` prefix.
    pub part_index: usize,
    /// Zero-based shard scan range index that produced this row chunk.
    pub shard_index: usize,
    /// Rows written into this Parquet data file.
    pub row_count: u64,
    /// Encoded Parquet payload size in bytes.
    pub parquet_bytes: u64,
    /// Time spent scanning visible KV pairs and decoding them into columns.
    pub scan_decode_elapsed: Duration,
    /// Time spent encoding this row chunk into Parquet bytes.
    pub parquet_encode_elapsed: Duration,
    /// Time spent writing the Parquet bytes to DFS/object storage.
    pub dfs_write_elapsed: Duration,
}

/// Progress event emitted after the data-file pipeline receives a decoded row
/// chunk.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DataFileScannedBatchEvent {
    /// Zero-based shard scan range index that produced this row chunk.
    pub shard_index: usize,
    /// Rows decoded into the pending row chunk.
    pub row_count: u64,
    /// Time spent scanning visible KV pairs and decoding them into columns.
    pub scan_decode_elapsed: Duration,
    /// Approximate columnar memory held until the matching write task finishes.
    pub pending_data_memory_bytes: usize,
}

/// Event emitted by the streamed packed-snapshot data-file pipeline.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum DataFilePipelineEvent {
    /// A shard scan produced one decoded row chunk and queued it for writing.
    ScannedBatch(DataFileScannedBatchEvent),
    /// A shard scan task finished.
    ScanTaskFinished {
        /// Zero-based shard scan range index.
        shard_index: usize,
    },
    /// One row chunk was encoded and written as a Parquet data file.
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

/// Callback shape for observing streamed data-file pipeline progress.
///
/// The pipeline invokes this callback serially from its main async loop, so the
/// callback may mutate its own captured state and does not need `Sync`.
pub type PackedExportProgressObserver =
    dyn FnMut(&DataFilePipelineState, &DataFilePipelineEvent) + Send + 'static;

fn export_columns_are_empty(columns: &ExportColumns) -> bool {
    columns.is_empty()
}

pub(super) struct ScannedDataBatch {
    batch: IcebergColumnBatch,
    row_count: u64,
    scan_decode_elapsed: Duration,
}

impl ScannedDataBatch {
    fn pending_memory_bytes(&self) -> usize {
        self.batch.columns.iter().fold(0usize, |total, column| {
            total.saturating_add(tidb_query_datatype::codec::datum::approximate_size(
                &column.values,
                false,
            ))
        })
    }
}

pub(super) struct DataFilePartResult {
    part_idx: usize,
    descriptor: IcebergSpecDataFile,
    timing: PackedExportDataFileTiming,
}

pub(super) struct DataFileDescriptors {
    pub(super) descriptors: Vec<IcebergSpecDataFile>,
}

struct ShardScanTask {
    shard_idx: usize,
    meta: ShardMeta,
    range: TableRowKeyRange,
}

pub(super) struct ScannedShardBatch {
    shard_idx: usize,
    scanned: ScannedDataBatch,
    _pending_data_memory: DataFilePendingDataMemoryReservation,
}

/// Stateful row-chunk builder for one shard-aligned snapshot pass.
///
/// Keeping one pass per shard avoids reopening the same shard snapshot for
/// every row-limited Parquet chunk while preserving bounded chunk handoff.
struct ShardScanStream {
    table: Arc<ResolvedExportTable>,
    schema_batch: Arc<IcebergColumnBatch>,
    row_schema: ExportRowSchema,
    shard_idx: usize,
    sender: mpsc::Sender<Result<ScannedShardBatch>>,
    columns: ExportColumns,
    row_count: usize,
    row_limit: usize,
    chunk_started: Instant,

    pending_data_counter: DataFilePendingDataMemoryCounter,
}

impl ShardScanStream {
    async fn scan_range(
        mut self,
        read_ts: txn_types::TimeStamp,
        snapshot_range: Option<crate::snapshot_reader::PackedSnapshotRange>,
    ) -> Result<bool> {
        if let Some(snapshot_range) = snapshot_range {
            let crate::snapshot_reader::PackedSnapshotRange { snap, start, end } = snapshot_range;
            let row_schema = self.row_schema.clone();
            let mut visitor = ShardScanBatchVisitor {
                stream: &mut self,
                receiver_open: true,
            };
            row_schema
                .visit_snapshot_range_decoded_batches(read_ts, snap, &start, &end, &mut visitor)
                .await?;
            if !visitor.receiver_open {
                return Ok(false);
            }
        }
        self.finish().await
    }

    async fn finish(&mut self) -> Result<bool> {
        if self.row_count == 0 {
            return Ok(true);
        }
        self.flush(self.chunk_started.elapsed()).await
    }

    async fn flush(&mut self, scan_decode_elapsed: Duration) -> Result<bool> {
        let chunk_columns = mem::replace(
            &mut self.columns,
            new_data_file_columns(&self.row_schema, self.row_limit),
        );
        self.row_count = 0;
        let scanned = build_scanned_data_batch_from_columns(
            self.table.as_ref(),
            self.schema_batch.as_ref(),
            chunk_columns,
            scan_decode_elapsed,
        )?
        .expect("row-limited shard scan must not flush an empty chunk");
        let pending_data_memory = self
            .pending_data_counter
            .track(scanned.pending_memory_bytes());
        let sent = send_scan_batch(
            &self.sender,
            Ok(ScannedShardBatch {
                shard_idx: self.shard_idx,
                scanned,
                _pending_data_memory: pending_data_memory,
            }),
        )
        .await;
        if sent {
            self.chunk_started = Instant::now();
        }
        Ok(sent)
    }
}

struct ShardScanBatchVisitor<'a> {
    stream: &'a mut ShardScanStream,
    receiver_open: bool,
}

#[async_trait]
impl DecodedColumnBatchVisitor for ShardScanBatchVisitor<'_> {
    fn next_decode_batch_rows(&mut self) -> usize {
        self.stream
            .row_limit
            .saturating_sub(self.stream.row_count)
            .min(DATA_FILE_DECODE_BATCH_ROWS)
    }

    async fn visit_decoded_column_batch(&mut self, batch: ExportColumns) -> Result<bool> {
        let decoded_rows = self.stream.columns.append_decoded_batch(batch)?;
        self.stream.row_count += decoded_rows;
        if self.stream.row_count < self.stream.row_limit {
            return Ok(true);
        }
        let sent = self
            .stream
            .flush(self.stream.chunk_started.elapsed())
            .await?;
        self.receiver_open = sent;
        Ok(sent)
    }
}

async fn send_scan_batch(
    sender: &mpsc::Sender<Result<ScannedShardBatch>>,
    batch: Result<ScannedShardBatch>,
) -> bool {
    sender.send(batch).await.is_ok()
}

fn new_data_file_columns(row_schema: &ExportRowSchema, row_limit: usize) -> ExportColumns {
    ExportColumns::from_schema_with_capacity(row_schema, row_limit.min(16_384))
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

fn build_scanned_data_batch_from_columns(
    table: &ResolvedExportTable,
    schema_batch: &IcebergColumnBatch,
    columns: ExportColumns,
    scan_decode_elapsed: Duration,
) -> Result<Option<ScannedDataBatch>> {
    if export_columns_are_empty(&columns) {
        return Ok(None);
    }
    let batch = table
        .build_iceberg_table_batch(columns)?
        .into_fresh_field_ids()?;
    let row_count = u64::try_from(batch.row_count()).with_context(format_args!(
        "failed to report row count for {}.{} data file chunk",
        batch.database_name, batch.table_name
    ))?;
    schema_batch.validate_same_publish_table(&batch)?;
    schema_batch.validate_same_publish_schema(&batch)?;
    Ok(Some(ScannedDataBatch {
        batch,
        row_count,
        scan_decode_elapsed,
    }))
}

#[derive(Clone)]
pub(super) struct DataFilePipelineConfig {
    pub(super) row_limit: usize,
    pub(super) read_ts: txn_types::TimeStamp,
    // TODO: remove this and related stuffs.
    pub(super) pending_data_memory_quota_bytes: usize,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DataFilePipelineState {
    /// Configured upper bound for pending decoded columnar data.
    pub pending_data_memory_quota_bytes: usize,
    /// Approximate decoded columnar bytes currently held by pending write
    /// tasks.
    pub pending_data_memory_used_bytes: usize,
    /// Shard scan tasks waiting to be started.
    pub scan_tasks_remaining: usize,
    /// Shard scan tasks currently running.
    pub scan_tasks_in_flight: usize,
    /// Parquet encode/write tasks currently running.
    /// TODO: remove this and related stuffs.
    pub write_tasks_in_flight: usize,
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
                    pending_data_memory_bytes: batch._pending_data_memory.bytes,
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

#[derive(Clone)]
struct DataFilePendingDataMemoryCounter {
    state: Arc<DataFilePendingDataMemoryCounterState>,
}

struct DataFilePendingDataMemoryCounterState {
    quota_bytes: usize,
    used_bytes: AtomicUsize,
}

struct DataFilePendingDataMemoryReservation {
    counter: DataFilePendingDataMemoryCounter,
    bytes: usize,
}

impl DataFilePendingDataMemoryCounter {
    fn new(quota_bytes: usize) -> Self {
        Self {
            state: Arc::new(DataFilePendingDataMemoryCounterState {
                quota_bytes,
                used_bytes: AtomicUsize::new(0),
            }),
        }
    }

    fn track(&self, bytes: usize) -> DataFilePendingDataMemoryReservation {
        self.add_bytes(bytes);
        DataFilePendingDataMemoryReservation {
            counter: self.clone(),
            bytes,
        }
    }

    fn quota_bytes(&self) -> usize {
        self.state.quota_bytes
    }

    fn used_bytes(&self) -> usize {
        self.state.used_bytes.load(Ordering::Acquire)
    }

    fn allows_new_scan(&self) -> bool {
        self.used_bytes() < self.quota_bytes()
    }

    fn add_bytes(&self, bytes: usize) {
        let mut current = self.used_bytes();
        loop {
            let next = current.saturating_add(bytes);
            match self.state.used_bytes.compare_exchange_weak(
                current,
                next,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => return,
                Err(actual) => current = actual,
            }
        }
    }

    fn release_bytes(&self, bytes: usize) {
        let mut current = self.used_bytes();
        loop {
            let next = current.saturating_sub(bytes);
            match self.state.used_bytes.compare_exchange_weak(
                current,
                next,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => return,
                Err(actual) => current = actual,
            }
        }
    }
}

impl Drop for DataFilePendingDataMemoryReservation {
    fn drop(&mut self) {
        self.counter.release_bytes(self.bytes);
    }
}

pub(super) struct DataFilePipeline<'a> {
    config: DataFilePipelineConfig,
    hook: Option<Box<DataFilePipelineHook<'a>>>,

    table_root: IcebergTableLocation,
    /// The canonical empty batch used to validate shard scan batches and to
    /// write an empty Parquet file when a table has zero rows.
    ///
    /// Shard scan batches carry real row data. This batch carries only schema
    /// (fresh field ids) and is never expected to contain decoded values.
    canonical_schema_batch: Arc<IcebergColumnBatch>,

    scan: DataFileScanStage,
    write: DataFileWriteStage,
    pending_data_counter: DataFilePendingDataMemoryCounter,
}

impl<'a> DataFilePipeline<'a> {
    pub(super) fn new(
        io: Arc<PackedExportIo>,
        config: DataFilePipelineConfig,
        table: Arc<ResolvedExportTable>,
        table_root: IcebergTableLocation,
        canonical_schema_batch: Arc<IcebergColumnBatch>,
    ) -> Self {
        let pending_data_counter =
            DataFilePendingDataMemoryCounter::new(config.pending_data_memory_quota_bytes);
        let write = DataFileWriteStage::new(io.clone(), table_root.clone());
        let scan = DataFileScanStage::new(
            io,
            config.read_ts,
            config.row_limit,
            table.clone(),
            canonical_schema_batch.clone(),
            pending_data_counter.clone(),
        );
        Self {
            config,
            hook: None,
            table_root,
            canonical_schema_batch,
            scan,
            write,
            pending_data_counter,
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
        assert!(self.config.row_limit > 0, "row limit must be positive");
        assert!(
            self.config.pending_data_memory_quota_bytes > 0,
            "pending data memory quota must be positive"
        );

        self.scan.spawn_tasks_until_full()?;

        while self.has_pending_work() {
            if self.scan.is_idle() {
                self.scan.close_receiver();
            }

            if let Some(event) = self.next_event().await? {
                self.handle_event(event).await?;
            }
        }

        let mut published = data_file_descriptors_from_results(self.write.take_results());
        if published.descriptors.is_empty() {
            let data_location = self.table_root.data_location_for_batch(0, 1);
            published.descriptors.push(
                write_empty_data_file(
                    self.write.io.clone(),
                    data_location,
                    self.canonical_schema_batch.as_ref(),
                )
                .await?,
            );
        }
        Ok(published)
    }

    fn runtime_state(&self) -> DataFilePipelineState {
        DataFilePipelineState {
            pending_data_memory_quota_bytes: self.pending_data_counter.quota_bytes(),
            pending_data_memory_used_bytes: self.pending_data_counter.used_bytes(),
            scan_tasks_remaining: self.scan.tasks.len(),
            scan_tasks_in_flight: self.scan.join_set.len(),
            write_tasks_in_flight: self.write.join_set.len(),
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
            DataFilePipelineWorkEvent::ScanTaskFinished { .. } => {
                self.scan.spawn_tasks_until_full()?;
                Ok(())
            }
            DataFilePipelineWorkEvent::DataFileWritten(write_result) => {
                self.write.record_result(write_result);
                self.scan.spawn_tasks_until_full()?;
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
    row_limit: usize,
    table: Arc<ResolvedExportTable>,
    canonical_schema_batch: Arc<IcebergColumnBatch>,
    pending_data_counter: DataFilePendingDataMemoryCounter,

    max_in_flight_tasks: usize,

    tasks: std::collections::VecDeque<ShardScanTask>,
    sender: mpsc::Sender<Result<ScannedShardBatch>>,
    receiver: mpsc::Receiver<Result<ScannedShardBatch>>,
    join_set: tokio::task::JoinSet<Result<usize>>,
    receiver_open: bool,
}

impl DataFileScanStage {
    fn new(
        io: Arc<PackedExportIo>,
        read_ts: txn_types::TimeStamp,
        row_limit: usize,
        table: Arc<ResolvedExportTable>,
        canonical_schema_batch: Arc<IcebergColumnBatch>,
        pending_data_counter: DataFilePendingDataMemoryCounter,
    ) -> Self {
        let (sender, receiver) = mpsc::channel(1);
        Self {
            io,
            read_ts,
            row_limit,
            table,
            canonical_schema_batch,
            pending_data_counter,
            max_in_flight_tasks: DATA_FILE_SCAN_TASK_LIMIT,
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

    fn spawn_tasks_until_full(&mut self) -> Result<()> {
        while self.join_set.len() < self.max_in_flight_tasks {
            if self.tasks.is_empty() || !self.pending_data_counter.allows_new_scan() {
                return Ok(());
            }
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
        let row_limit = self.row_limit;
        let table = self.table.clone();
        let schema_batch = self.canonical_schema_batch.clone();
        let pending_data_counter = self.pending_data_counter.clone();
        let row_schema = table.row_schema()?;
        let columns = new_data_file_columns(&row_schema, row_limit);

        self.join_set.spawn(async move {
            let shard_idx = task.shard_idx;
            let stream = ShardScanStream {
                table,
                schema_batch,
                row_schema,
                shard_idx,
                sender: sender.clone(),
                columns,
                row_count: 0,
                row_limit,
                chunk_started: Instant::now(),
                pending_data_counter,
            };

            let ShardScanTask { meta, range, .. } = task;
            let scan_result = async {
                let snapshot_range = io.open_shard_snapshot_range(meta, &range).await?;
                stream.scan_range(read_ts, snapshot_range).await
            }
            .await;
            if let Err(err) = scan_result {
                let _ = send_scan_batch(&sender, Err(err)).await;
            }
            Ok(shard_idx)
        });
        Ok(())
    }
}

struct DataFileWriteStage {
    io: Arc<PackedExportIo>,
    table_root: IcebergTableLocation,
    join_set: tokio::task::JoinSet<Result<DataFilePartResult>>,
    results: Vec<DataFilePartResult>,
    part_idx: usize,
}

impl DataFileWriteStage {
    fn new(io: Arc<PackedExportIo>, table_root: IcebergTableLocation) -> Self {
        Self {
            io,
            table_root,
            join_set: tokio::task::JoinSet::new(),
            results: Vec::new(),
            part_idx: 0,
        }
    }

    fn has_pending_work(&self) -> bool {
        !self.join_set.is_empty()
    }

    fn spawn_write_task(&mut self, scanned: ScannedShardBatch) {
        let data_location = self.table_root.data_location_for_part(self.part_idx);
        let part_idx_for_task = self.part_idx;
        self.part_idx += 1;
        let io = self.io.clone();
        self.join_set.spawn(async move {
            let ScannedShardBatch {
                shard_idx,
                scanned,
                _pending_data_memory,
            } = scanned;
            let result =
                write_data_file_part_task(io, data_location, part_idx_for_task, shard_idx, scanned)
                    .await;
            drop(_pending_data_memory);
            result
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
    schema_batch: &IcebergColumnBatch,
) -> Result<IcebergSpecDataFile> {
    let parquet = schema_batch.encode_parquet_bytes()?;
    let parquet_facts = io
        .write_parquet_object(&parquet, data_location.key())
        .await?;
    parquet_facts.describe_at_location(data_location.location())
}
