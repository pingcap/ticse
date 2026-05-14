// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

// TODO: Remove all "initial" in the data type / function name if you cannot find a "subsequent" in
// this module for that "initial"

use std::{
    mem,
    sync::Arc,
    time::{Duration, Instant},
};

use async_trait::async_trait;
use iceberg::spec::{
    DataContentType as IcebergSpecDataContentType, DataFile as IcebergSpecDataFile,
    DataFileBuilder as IcebergSpecDataFileBuilder, DataFileFormat as IcebergSpecDataFileFormat,
    Struct as IcebergSpecStruct,
};
use kvengine::ShardMeta;
use tokio::sync::{Semaphore, mpsc};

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
pub(crate) const INITIAL_DATA_FILE_ROW_LIMIT: usize = 500_000;
const INITIAL_DATA_FILE_DECODE_BATCH_ROWS: usize = 8192;

/// Default in-memory budget for pending columnar data during streamed data-file
/// publishing.
///
/// The publisher may scan shards faster than it can Parquet-encode and write
/// data files. This quota bounds the in-flight columnar data (scan batches) by
/// pausing further scanning until writes complete.
pub(crate) const INITIAL_DATA_FILE_PENDING_DATA_MEMORY_QUOTA_BYTES: usize = 1024 * 1024 * 1024;

/// Upper bound for test-only publish memory quotas under the ten-core
/// playground budget.
#[cfg(test)]
pub(crate) const INITIAL_DATA_FILE_PLAYGROUND_MAX_PENDING_DATA_MEMORY_QUOTA_BYTES: usize =
    8 * INITIAL_DATA_FILE_PENDING_DATA_MEMORY_QUOTA_BYTES;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct InitialDataFileResourceLimits {
    pub(crate) pending_data_memory_quota_bytes: usize,
}

impl InitialDataFileResourceLimits {
    pub(crate) const fn defaults() -> Self {
        Self {
            pending_data_memory_quota_bytes: INITIAL_DATA_FILE_PENDING_DATA_MEMORY_QUOTA_BYTES,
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
            > INITIAL_DATA_FILE_PLAYGROUND_MAX_PENDING_DATA_MEMORY_QUOTA_BYTES
        {
            return Err(ErrorKind::RawMessage(
                format_args!(
                    "playground publish pending data memory quota {pending_data_memory_quota_bytes} exceeds bounded cap {}",
                    INITIAL_DATA_FILE_PLAYGROUND_MAX_PENDING_DATA_MEMORY_QUOTA_BYTES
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

/// Timing facts captured during one packed-snapshot table publish.
///
/// Data-file stages may overlap: the foreground scan/decode path can prepare a
/// later row chunk while earlier chunks are being encoded and written by the
/// bounded worker queue.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct PackedExportPublishReport {
    /// Per-row-chunk data file timings, sorted by publish part index.
    pub data_files: Vec<PackedExportDataFileTiming>,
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

/// Callback shape for observing each completed streamed Parquet data file.
pub type PackedExportProgressObserver = dyn Fn(&PackedExportDataFileTiming) + Send + Sync + 'static;

fn export_columns_are_empty(columns: &ExportColumns) -> bool {
    columns.is_empty()
}

struct ScannedInitialDataBatch {
    batch: IcebergColumnBatch,
    row_count: u64,
    scan_decode_elapsed: Duration,
}

struct InitialDataFilePartResult {
    part_idx: usize,
    descriptor: IcebergSpecDataFile,
    timing: PackedExportDataFileTiming,
}

pub(super) struct InitialDataFileDescriptors {
    pub(super) descriptors: Vec<IcebergSpecDataFile>,
    pub(super) timing_report: PackedExportPublishReport,
}

struct InitialShardScanTask {
    shard_idx: usize,
    meta: ShardMeta,
    range: TableRowKeyRange,
}

struct InitialScannedShardBatch {
    shard_idx: usize,
    scanned: ScannedInitialDataBatch,
    _pending_data_memory: InitialDataFilePendingDataMemoryGuard,
}

/// Stateful row-chunk builder for one shard-aligned snapshot pass.
///
/// Keeping one pass per shard avoids reopening the same shard snapshot for
/// every row-limited Parquet chunk while preserving bounded chunk handoff.
struct InitialShardScanStream {
    table: Arc<ResolvedExportTable>,
    schema_batch: Arc<IcebergColumnBatch>,
    row_schema: ExportRowSchema,
    shard_idx: usize,
    sender: mpsc::Sender<Result<InitialScannedShardBatch>>,
    columns: ExportColumns,
    row_count: usize,
    row_limit: usize,
    chunk_started: Instant,

    pending_data_quota: InitialDataFilePendingDataMemoryQuota,
    chunk_reserved_bytes: usize,
    pending_data_memory: Option<InitialDataFilePendingDataMemoryGuard>,
}

impl InitialShardScanStream {
    // TODO: remove this.
    fn new(
        table: Arc<ResolvedExportTable>,
        schema_batch: Arc<IcebergColumnBatch>,
        shard_idx: usize,
        sender: mpsc::Sender<Result<InitialScannedShardBatch>>,
        row_limit: usize,
        pending_data_quota: InitialDataFilePendingDataMemoryQuota,
        chunk_reserved_bytes: usize,
    ) -> Result<Self> {
        assert!(row_limit > 0, "row chunk limit must be positive");
        let row_schema = ExportRowSchema::new(&table.table_info)?;
        let columns = new_initial_data_file_columns(&row_schema, row_limit);
        Ok(Self {
            table,
            schema_batch,
            row_schema,
            columns,
            shard_idx,
            sender,
            row_count: 0,
            row_limit,
            chunk_started: Instant::now(),
            pending_data_quota,
            chunk_reserved_bytes,
            pending_data_memory: None,
        })
    }

    async fn reserve_next_chunk(&mut self) {
        if self.pending_data_memory.is_some() {
            return;
        }
        let guard = self
            .pending_data_quota
            .reserve(self.chunk_reserved_bytes)
            .await;
        self.pending_data_memory = Some(guard);
    }

    async fn scan_range(
        mut self,
        read_ts: txn_types::TimeStamp,
        snapshot_range: Option<crate::snapshot_reader::PackedSnapshotRange>,
    ) -> Result<bool> {
        if let Some(snapshot_range) = snapshot_range {
            let crate::snapshot_reader::PackedSnapshotRange { snap, start, end } = snapshot_range;
            let row_schema = self.row_schema.clone();
            let mut visitor = InitialShardScanBatchVisitor {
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
            new_initial_data_file_columns(&self.row_schema, self.row_limit),
        );
        self.row_count = 0;
        let pending_data_memory = self
            .pending_data_memory
            .take()
            .expect("scan stream must reserve pending data memory before flushing");
        let scanned = build_scanned_initial_data_batch_from_columns(
            self.table.as_ref(),
            self.schema_batch.as_ref(),
            chunk_columns,
            scan_decode_elapsed,
        )?
        .expect("row-limited shard scan must not flush an empty chunk");
        let sent = send_initial_scan_batch(
            &self.sender,
            Ok(InitialScannedShardBatch {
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

struct InitialShardScanBatchVisitor<'a> {
    stream: &'a mut InitialShardScanStream,
    receiver_open: bool,
}

#[async_trait]
impl DecodedColumnBatchVisitor for InitialShardScanBatchVisitor<'_> {
    fn next_decode_batch_rows(&mut self) -> usize {
        self.stream
            .row_limit
            .saturating_sub(self.stream.row_count)
            .min(INITIAL_DATA_FILE_DECODE_BATCH_ROWS)
    }

    async fn visit_decoded_column_batch(&mut self, batch: ExportColumns) -> Result<bool> {
        if self.stream.row_count == 0 {
            self.stream.reserve_next_chunk().await;
        }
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

async fn send_initial_scan_batch(
    sender: &mpsc::Sender<Result<InitialScannedShardBatch>>,
    batch: Result<InitialScannedShardBatch>,
) -> bool {
    sender.send(batch).await.is_ok()
}

fn new_initial_data_file_columns(row_schema: &ExportRowSchema, row_limit: usize) -> ExportColumns {
    ExportColumns::from_schema_with_capacity(row_schema, row_limit.min(16_384))
}

async fn write_initial_data_file_part_task(
    io: Arc<PackedExportIo>,
    data_location: ObjectLocation,
    part_idx: usize,
    shard_idx: usize,
    scanned: ScannedInitialDataBatch,
) -> Result<InitialDataFilePartResult> {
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

    Ok(InitialDataFilePartResult {
        part_idx: timing.part_index,
        descriptor: parquet_facts.describe_at_location(data_location.location())?,
        timing,
    })
}

fn initial_data_file_descriptors_from_results(
    mut results: Vec<InitialDataFilePartResult>,
) -> InitialDataFileDescriptors {
    results.sort_by_key(|result| result.part_idx);
    let mut descriptors = Vec::with_capacity(results.len());
    let mut data_files = Vec::with_capacity(results.len());
    for result in results {
        descriptors.push(result.descriptor);
        data_files.push(result.timing);
    }
    InitialDataFileDescriptors {
        descriptors,
        timing_report: PackedExportPublishReport { data_files },
    }
}

fn initial_data_file_join_error(error: tokio::task::JoinError) -> crate::Error {
    ErrorKind::RawMessage(
        format_args!("initial data file encode/write worker failed: {error}").to_string(),
    )
    .into()
}

fn initial_data_file_scan_join_error(error: tokio::task::JoinError) -> crate::Error {
    ErrorKind::RawMessage(format_args!("initial data file scan worker failed: {error}").to_string())
        .into()
}

fn build_scanned_initial_data_batch_from_columns(
    table: &ResolvedExportTable,
    schema_batch: &IcebergColumnBatch,
    columns: ExportColumns,
    scan_decode_elapsed: Duration,
) -> Result<Option<ScannedInitialDataBatch>> {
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
    Ok(Some(ScannedInitialDataBatch {
        batch,
        row_count,
        scan_decode_elapsed,
    }))
}

#[derive(Clone)]
pub(super) struct InitialDataFilePipelineConfig {
    pub(super) row_limit: usize,
    pub(super) read_ts: txn_types::TimeStamp,
    pub(super) pending_data_memory_quota_bytes: usize,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct InitialDataFilePipelineRuntimeState {
    pub(super) pending_data_memory_quota_bytes: usize,
    pub(super) pending_data_memory_used_bytes: usize,
    pub(super) scan_tasks_remaining: usize,
    pub(super) scan_tasks_in_flight: usize,
    pub(super) write_tasks_in_flight: usize,
}

// TODO: remove this. Merge it with runtime event.
pub(super) enum InitialDataFilePipelineEvent {
    DataFileWritten(PackedExportDataFileTiming),
    ScanTaskFinished,
}

// TODO: make it FnMut.
pub(super) type InitialDataFilePipelineHook = dyn Fn(&InitialDataFilePipelineRuntimeState, InitialDataFilePipelineEvent)
    + Send
    + Sync
    + 'static;

#[derive(Clone)]
struct InitialDataFilePendingDataMemoryQuota {
    // TODO: use a soft counter.
    // Allow exceeding memory quota. Just stop spawn new task when it exceeds.
    semaphore: Arc<Semaphore>,
    quota_bytes: usize,
}

#[derive(Debug)]
struct InitialDataFilePendingDataMemoryGuard {
    _permit: tokio::sync::OwnedSemaphorePermit,
}

impl InitialDataFilePendingDataMemoryQuota {
    const GRANULARITY_BYTES: usize = 64 * 1024;

    fn new(quota_bytes: usize) -> Self {
        let permits = Self::bytes_to_permits(quota_bytes);
        Self {
            semaphore: Arc::new(Semaphore::new(permits as usize)),
            quota_bytes,
        }
    }

    async fn reserve(&self, bytes: usize) -> InitialDataFilePendingDataMemoryGuard {
        let permits = Self::bytes_to_permits(bytes);
        let permit = self
            .semaphore
            .clone()
            .acquire_many_owned(permits)
            .await
            .expect("pending data memory semaphore must not be closed");
        InitialDataFilePendingDataMemoryGuard { _permit: permit }
    }

    fn quota_bytes(&self) -> usize {
        self.quota_bytes
    }

    fn used_bytes(&self) -> usize {
        self.quota_bytes
            .saturating_sub(self.semaphore.available_permits() * Self::GRANULARITY_BYTES)
    }

    fn bytes_to_permits(bytes: usize) -> u32 {
        let permits = bytes.saturating_add(Self::GRANULARITY_BYTES.saturating_sub(1))
            / Self::GRANULARITY_BYTES;
        u32::try_from(permits.max(1)).unwrap_or(u32::MAX)
    }
}

pub(super) struct InitialDataFilePipeline {
    config: InitialDataFilePipelineConfig,
    hook: Option<Arc<InitialDataFilePipelineHook>>,

    table_root: IcebergTableLocation,
    /// The canonical empty batch used to validate shard scan batches and to
    /// write an empty Parquet file when a table has zero rows.
    ///
    /// Shard scan batches carry real row data. This batch carries only schema
    /// (fresh field ids) and is never expected to contain decoded values.
    canonical_schema_batch: Arc<IcebergColumnBatch>,

    scan: InitialDataFileScanStage,
    write: InitialDataFileWriteStage,
    pending_data_quota: InitialDataFilePendingDataMemoryQuota,
}

impl InitialDataFilePipeline {
    pub(super) fn new(
        io: Arc<PackedExportIo>,
        config: InitialDataFilePipelineConfig,
        table: Arc<ResolvedExportTable>,
        table_root: IcebergTableLocation,
        canonical_schema_batch: Arc<IcebergColumnBatch>,
    ) -> Self {
        let pending_data_quota =
            InitialDataFilePendingDataMemoryQuota::new(config.pending_data_memory_quota_bytes);
        let write = InitialDataFileWriteStage::new(io.clone(), table_root.clone());
        let scan = InitialDataFileScanStage::new(
            io,
            config.read_ts,
            config.row_limit,
            table.clone(),
            canonical_schema_batch.clone(),
            pending_data_quota.clone(),
        );
        Self {
            config,
            hook: None,
            table_root,
            canonical_schema_batch,
            scan,
            write,
            pending_data_quota,
        }
    }

    // TODO: make its arg impl Hook, also make the hook a FnMut and remove the Send + Sync
    // requirement: Only execute the hook in main loop.
    pub(super) fn with_hook(mut self, hook: Option<Arc<InitialDataFilePipelineHook>>) -> Self {
        self.hook = hook;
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
        .map(|(shard_idx, (meta, start, end))| InitialShardScanTask {
            shard_idx,
            meta,
            range: TableRowKeyRange::from_bounds(start, end),
        })
        .collect::<std::collections::VecDeque<_>>();
        self.scan.set_tasks(scan_tasks);
        self
    }

    pub(super) async fn run(mut self) -> Result<InitialDataFileDescriptors> {
        assert!(self.config.row_limit > 0, "row limit must be positive");
        assert!(
            self.config.pending_data_memory_quota_bytes > 0,
            "pending data memory quota must be positive"
        );

        let scan_parallelism = self.scan_parallelism();
        self.scan.spawn_initial_tasks(scan_parallelism)?;

        while self.has_pending_work() {
            if self.scan.is_idle() {
                self.scan.close_receiver();
            }

            if let Some(event) = self.next_event().await? {
                self.handle_event(event).await?;
            }
        }

        let mut published = initial_data_file_descriptors_from_results(self.write.take_results());
        if published.descriptors.is_empty() {
            let data_location = self.table_root.initial_data_location_for_batch(0, 1);
            published.descriptors.push(
                write_initial_empty_data_file(
                    self.write.io.clone(),
                    data_location,
                    self.canonical_schema_batch.as_ref(),
                )
                .await?,
            );
        }
        Ok(published)
    }

    fn scan_parallelism(&self) -> usize {
        let chunk_bytes = self.scan.chunk_reserved_bytes;
        if chunk_bytes == 0 {
            return 1;
        }
        let parallelism = self
            .config
            .pending_data_memory_quota_bytes
            .saturating_div(chunk_bytes)
            .max(1);
        parallelism.min(self.scan.tasks.len().max(1))
    }

    fn runtime_state(&self) -> InitialDataFilePipelineRuntimeState {
        InitialDataFilePipelineRuntimeState {
            pending_data_memory_quota_bytes: self.pending_data_quota.quota_bytes(),
            pending_data_memory_used_bytes: self.pending_data_quota.used_bytes(),
            scan_tasks_remaining: self.scan.tasks.len(),
            scan_tasks_in_flight: self.scan.join_set.len(),
            write_tasks_in_flight: self.write.join_set.len(),
        }
    }

    fn has_pending_work(&self) -> bool {
        self.scan.has_pending_work() || self.write.has_pending_work()
    }

    async fn next_event(&mut self) -> Result<Option<InitialDataFilePipelineRuntimeEvent>> {
        tokio::select! {
            joined = self.scan.join_set.join_next(), if !self.scan.join_set.is_empty() => {
                joined
                    .expect("scan join set is non-empty")
                    .map_err(initial_data_file_scan_join_error)??;
                Ok(Some(InitialDataFilePipelineRuntimeEvent::ScanTaskFinished))
            }
            joined = self.write.join_set.join_next(), if !self.write.join_set.is_empty() => {
                let write_result = joined
                    .expect("write join set is non-empty")
                    .map_err(initial_data_file_join_error)??;
                Ok(Some(InitialDataFilePipelineRuntimeEvent::WriteDone(write_result)))
            }
            scanned = self.scan.receiver.recv(), if self.scan.receiver_open => {
                match scanned {
                    Some(Ok(batch)) => Ok(Some(InitialDataFilePipelineRuntimeEvent::ScannedBatch(batch))),
                    Some(Err(err)) => Err(err),
                    None => {
                        if !self.scan.is_idle() {
                            return Err(crate::Error::from(ErrorKind::RawMessage(
                                "initial data file scan channel closed before scan workers finished".to_string(),
                            )));
                        }
                        self.scan.receiver_open = false;
                        Ok(None)
                    }
                }
            }
        }
    }

    async fn handle_event(&mut self, event: InitialDataFilePipelineRuntimeEvent) -> Result<()> {
        match event {
            InitialDataFilePipelineRuntimeEvent::ScannedBatch(scanned) => {
                self.write.spawn_write_task(scanned);
                Ok(())
            }
            InitialDataFilePipelineRuntimeEvent::ScanTaskFinished => {
                if let Some(hook) = &self.hook {
                    let state = self.runtime_state();
                    hook(&state, InitialDataFilePipelineEvent::ScanTaskFinished);
                }

                self.scan.spawn_tasks_until_full()?;
                Ok(())
            }
            InitialDataFilePipelineRuntimeEvent::WriteDone(write_result) => {
                let timing = write_result.timing.clone();
                self.write.record_result(write_result);
                if let Some(hook) = &self.hook {
                    let state = self.runtime_state();
                    hook(
                        &state,
                        InitialDataFilePipelineEvent::DataFileWritten(timing),
                    );
                }
                Ok(())
            }
        }
    }
}

struct InitialDataFileScanStage {
    io: Arc<PackedExportIo>,
    read_ts: txn_types::TimeStamp,
    row_limit: usize,
    table: Arc<ResolvedExportTable>,
    canonical_schema_batch: Arc<IcebergColumnBatch>,
    pending_data_quota: InitialDataFilePendingDataMemoryQuota,

    // TODO: remove this.
    // Reimplement the memory quota:
    // Memory quota should be calculated AFTER a scan finished, use size of the output.
    // Don't Use `std::mem::size_of`.
    chunk_reserved_bytes: usize,
    max_in_flight_tasks: usize,

    tasks: std::collections::VecDeque<InitialShardScanTask>,
    sender: mpsc::Sender<Result<InitialScannedShardBatch>>,
    receiver: mpsc::Receiver<Result<InitialScannedShardBatch>>,
    join_set: tokio::task::JoinSet<Result<usize>>,
    receiver_open: bool,
}

impl InitialDataFileScanStage {
    fn new(
        io: Arc<PackedExportIo>,
        read_ts: txn_types::TimeStamp,
        row_limit: usize,
        table: Arc<ResolvedExportTable>,
        canonical_schema_batch: Arc<IcebergColumnBatch>,
        pending_data_quota: InitialDataFilePendingDataMemoryQuota,
    ) -> Self {
        let (sender, receiver) = mpsc::channel(1);
        let bytes_per_cell = std::mem::size_of::<tidb_query_datatype::codec::Datum>();
        let chunk_reserved_bytes = row_limit
            .saturating_mul(canonical_schema_batch.columns.len())
            .saturating_mul(bytes_per_cell)
            .max(1);
        Self {
            io,
            read_ts,
            row_limit,
            table,
            canonical_schema_batch,
            pending_data_quota,
            chunk_reserved_bytes,
            max_in_flight_tasks: 0,
            tasks: std::collections::VecDeque::new(),
            sender,
            receiver,
            join_set: tokio::task::JoinSet::new(),
            receiver_open: true,
        }
    }

    fn set_tasks(&mut self, tasks: std::collections::VecDeque<InitialShardScanTask>) {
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

    fn spawn_initial_tasks(&mut self, max_in_flight_tasks: usize) -> Result<()> {
        self.max_in_flight_tasks = max_in_flight_tasks;
        self.spawn_tasks_until_full()
    }

    fn spawn_tasks_until_full(&mut self) -> Result<()> {
        while self.join_set.len() < self.max_in_flight_tasks {
            if self.tasks.is_empty() {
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
        let canonical_schema_batch = self.canonical_schema_batch.clone();
        let pending_data_quota = self.pending_data_quota.clone();
        let chunk_reserved_bytes = self.chunk_reserved_bytes;

        self.join_set.spawn(async move {
            let shard_idx = task.shard_idx;
            // TODO: inline this.
            let mut stream = InitialShardScanStream::new(
                table,
                canonical_schema_batch,
                shard_idx,
                sender.clone(),
                row_limit,
                pending_data_quota,
                chunk_reserved_bytes,
            )?;
            stream.reserve_next_chunk().await;

            let InitialShardScanTask { meta, range, .. } = task;
            let scan_result = async {
                let snapshot_range = io.open_shard_snapshot_range(meta, &range).await?;
                stream.scan_range(read_ts, snapshot_range).await
            }
            .await;
            if let Err(err) = scan_result {
                let _ = send_initial_scan_batch(&sender, Err(err)).await;
            }
            Ok(shard_idx)
        });
        Ok(())
    }
}

struct InitialDataFileWriteStage {
    io: Arc<PackedExportIo>,
    table_root: IcebergTableLocation,
    join_set: tokio::task::JoinSet<Result<InitialDataFilePartResult>>,
    results: Vec<InitialDataFilePartResult>,
    part_idx: usize,
}

impl InitialDataFileWriteStage {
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

    fn spawn_write_task(&mut self, scanned: InitialScannedShardBatch) {
        let data_location = self
            .table_root
            .initial_data_location_for_part(self.part_idx);
        let part_idx_for_task = self.part_idx;
        self.part_idx += 1;
        let io = self.io.clone();
        self.join_set.spawn(async move {
            let InitialScannedShardBatch {
                shard_idx,
                scanned,
                _pending_data_memory,
            } = scanned;
            write_initial_data_file_part_task(
                io,
                data_location,
                part_idx_for_task,
                shard_idx,
                scanned,
            )
            .await
        });
    }

    fn record_result(&mut self, result: InitialDataFilePartResult) {
        self.results.push(result);
    }

    fn take_results(&mut self) -> Vec<InitialDataFilePartResult> {
        std::mem::take(&mut self.results)
    }
}

async fn write_initial_empty_data_file(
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

enum InitialDataFilePipelineRuntimeEvent {
    ScannedBatch(InitialScannedShardBatch),
    ScanTaskFinished,
    WriteDone(InitialDataFilePartResult),
}
