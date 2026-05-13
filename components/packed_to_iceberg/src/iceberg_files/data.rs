// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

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
pub(crate) const INITIAL_DATA_FILE_ROW_LIMIT: usize = 500_000;
const INITIAL_DATA_FILE_DECODE_BATCH_ROWS: usize = 8192;

/// Maximum number of row chunks allowed to encode and write concurrently while
/// the foreground publisher keeps scanning the next chunks.
pub(crate) const INITIAL_DATA_FILE_WRITE_CONCURRENCY: usize = 3;

/// Maximum number of shard/range scan workers allowed to decode rows ahead of
/// the existing bounded data-file write queue.
///
/// Three workers cover the current TPCC300 `order_line` shard fan-out under the
/// four-core playground budget while preserving a bounded queue between scan
/// and Parquet/object writing.
pub(crate) const INITIAL_DATA_FILE_SCAN_CONCURRENCY: usize = 3;

/// Upper bound for test-only publish worker knobs under the ten-core
/// playground budget.
#[cfg(test)]
pub(crate) const INITIAL_DATA_FILE_PLAYGROUND_MAX_CONCURRENCY: usize = 10;

/// Bounded worker counts for the packed-snapshot streamed publish pipeline.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct InitialDataFileConcurrencyLimits {
    pub(crate) max_parallel_scans: usize,
    pub(crate) max_parallel_writes: usize,
}

impl InitialDataFileConcurrencyLimits {
    pub(crate) const fn defaults() -> Self {
        Self {
            max_parallel_scans: INITIAL_DATA_FILE_SCAN_CONCURRENCY,
            max_parallel_writes: INITIAL_DATA_FILE_WRITE_CONCURRENCY,
        }
    }

    #[cfg(test)]
    pub(crate) fn for_playground(
        max_parallel_scans: usize,
        max_parallel_writes: usize,
    ) -> Result<Self> {
        validate_playground_initial_data_file_concurrency("scan", max_parallel_scans)?;
        validate_playground_initial_data_file_concurrency("write", max_parallel_writes)?;
        Ok(Self {
            max_parallel_scans,
            max_parallel_writes,
        })
    }
}

#[cfg(test)]
fn validate_playground_initial_data_file_concurrency(kind: &str, value: usize) -> Result<()> {
    if value == 0 {
        return Err(ErrorKind::RawMessage(
            format_args!("playground publish {kind} concurrency must be positive").to_string(),
        )
        .into());
    }
    if value > INITIAL_DATA_FILE_PLAYGROUND_MAX_CONCURRENCY {
        return Err(ErrorKind::RawMessage(
            format_args!(
                "playground publish {kind} concurrency {value} exceeds bounded cap {}",
                INITIAL_DATA_FILE_PLAYGROUND_MAX_CONCURRENCY
            )
            .to_string(),
        )
        .into());
    }
    Ok(())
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
}

impl InitialShardScanStream {
    fn new(
        table: Arc<ResolvedExportTable>,
        schema_batch: Arc<IcebergColumnBatch>,
        shard_idx: usize,
        sender: mpsc::Sender<Result<InitialScannedShardBatch>>,
        row_limit: usize,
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
        })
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
    pub(super) max_parallel_scans: usize,
    pub(super) max_parallel_writes: usize,
}

pub(super) enum InitialDataFilePipelineEvent {
    DataFileWritten(PackedExportDataFileTiming),
    ScanTaskFinished,
}

pub(super) type InitialDataFilePipelineHook =
    dyn Fn(InitialDataFilePipelineEvent) + Send + Sync + 'static;

pub(super) struct InitialDataFilePipeline {
    io: Arc<PackedExportIo>,
    config: InitialDataFilePipelineConfig,
    hook: Option<Arc<InitialDataFilePipelineHook>>,
    table: Option<Arc<ResolvedExportTable>>,
    table_root: Option<IcebergTableLocation>,
    schema_batch: Option<Arc<IcebergColumnBatch>>,
    scan: InitialDataFileScanStage,
    write: InitialDataFileWriteStage,
}

impl InitialDataFilePipeline {
    pub(super) fn new(io: Arc<PackedExportIo>, config: InitialDataFilePipelineConfig) -> Self {
        Self {
            io,
            config,
            hook: None,
            table: None,
            table_root: None,
            schema_batch: None,
            scan: InitialDataFileScanStage::new(),
            write: InitialDataFileWriteStage::new(),
        }
    }

    pub(super) fn with_hook(mut self, hook: Option<Arc<InitialDataFilePipelineHook>>) -> Self {
        self.hook = hook;
        self
    }

    pub(super) fn with_table(mut self, table: Arc<ResolvedExportTable>) -> Self {
        self.table = Some(table);
        self
    }

    pub(super) fn with_table_root(mut self, table_root: IcebergTableLocation) -> Self {
        self.table_root = Some(table_root);
        self
    }

    pub(super) fn with_schema_batch(mut self, schema_batch: Arc<IcebergColumnBatch>) -> Self {
        self.schema_batch = Some(schema_batch);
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
        let table = self.table.take().ok_or_else(|| {
            crate::Error::from(ErrorKind::RawMessage(
                "initial shard data file writer requires a table".to_string(),
            ))
        })?;
        let table_root = self.table_root.take().ok_or_else(|| {
            crate::Error::from(ErrorKind::RawMessage(
                "initial shard data file writer requires a table root".to_string(),
            ))
        })?;
        let schema_batch = self.schema_batch.take().ok_or_else(|| {
            crate::Error::from(ErrorKind::RawMessage(
                "initial shard data file writer requires a schema batch".to_string(),
            ))
        })?;

        assert!(
            self.config.max_parallel_scans > 0,
            "parallel scan limit must be positive"
        );
        assert!(
            self.config.max_parallel_writes > 0,
            "parallel write limit must be positive"
        );

        self.scan.spawn_initial_tasks(
            self.config.max_parallel_scans,
            self.io.clone(),
            self.config.read_ts,
            self.config.row_limit,
            table.clone(),
            schema_batch.clone(),
        )?;

        while self.has_pending_work() {
            self.write.flush_buffered_scans(
                self.config.max_parallel_writes,
                self.io.clone(),
                self.hook.clone(),
                &table_root,
            );

            if self.scan.is_idle() {
                self.scan.close_receiver();
            }

            if let Some(event) = self.next_event().await? {
                self.handle_event(event, &table_root, &table, &schema_batch)
                    .await?;
            }
        }

        let mut published = initial_data_file_descriptors_from_results(self.write.take_results());
        if published.descriptors.is_empty() {
            let data_location = table_root.initial_data_location_for_batch(0, 1);
            published.descriptors.push(
                write_initial_empty_data_file(
                    self.io.clone(),
                    data_location,
                    schema_batch.as_ref(),
                )
                .await?,
            );
        }
        Ok(published)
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

    async fn handle_event(
        &mut self,
        event: InitialDataFilePipelineRuntimeEvent,
        table_root: &IcebergTableLocation,
        table: &Arc<ResolvedExportTable>,
        schema_batch: &Arc<IcebergColumnBatch>,
    ) -> Result<()> {
        match event {
            InitialDataFilePipelineRuntimeEvent::ScannedBatch(scanned) => {
                self.write.push_scanned_batch(
                    self.config.max_parallel_writes,
                    self.io.clone(),
                    self.hook.clone(),
                    table_root,
                    scanned,
                );
                Ok(())
            }
            InitialDataFilePipelineRuntimeEvent::ScanTaskFinished => {
                if let Some(hook) = &self.hook {
                    hook(InitialDataFilePipelineEvent::ScanTaskFinished);
                }

                if self.scan.join_set.len() < self.config.max_parallel_scans {
                    self.scan.spawn_next_task(
                        self.io.clone(),
                        self.config.read_ts,
                        self.config.row_limit,
                        table.clone(),
                        schema_batch.clone(),
                    )?;
                }

                Ok(())
            }
            InitialDataFilePipelineRuntimeEvent::WriteDone(write_result) => {
                self.write.record_result(write_result);
                Ok(())
            }
        }
    }
}

struct InitialDataFileScanStage {
    tasks: std::collections::VecDeque<InitialShardScanTask>,
    sender: mpsc::Sender<Result<InitialScannedShardBatch>>,
    receiver: mpsc::Receiver<Result<InitialScannedShardBatch>>,
    join_set: tokio::task::JoinSet<Result<usize>>,
    receiver_open: bool,
}

impl InitialDataFileScanStage {
    fn new() -> Self {
        let (sender, receiver) = mpsc::channel(1);
        Self {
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

    fn spawn_initial_tasks(
        &mut self,
        max_parallel_scans: usize,
        io: Arc<PackedExportIo>,
        read_ts: txn_types::TimeStamp,
        row_limit: usize,
        table: Arc<ResolvedExportTable>,
        schema_batch: Arc<IcebergColumnBatch>,
    ) -> Result<()> {
        for _ in 0..max_parallel_scans {
            self.spawn_next_task(
                io.clone(),
                read_ts,
                row_limit,
                table.clone(),
                schema_batch.clone(),
            )?;
        }
        Ok(())
    }

    fn spawn_next_task(
        &mut self,
        io: Arc<PackedExportIo>,
        read_ts: txn_types::TimeStamp,
        row_limit: usize,
        table: Arc<ResolvedExportTable>,
        schema_batch: Arc<IcebergColumnBatch>,
    ) -> Result<()> {
        let Some(task) = self.tasks.pop_front() else {
            return Ok(());
        };
        let sender = self.sender.clone();
        self.join_set.spawn(async move {
            let shard_idx = task.shard_idx;
            let stream = InitialShardScanStream::new(
                table,
                schema_batch,
                shard_idx,
                sender.clone(),
                row_limit,
            )?;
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
    join_set: tokio::task::JoinSet<Result<InitialDataFilePartResult>>,
    results: Vec<InitialDataFilePartResult>,
    part_idx: usize,
    buffered_scans: std::collections::VecDeque<InitialScannedShardBatch>,
}

impl InitialDataFileWriteStage {
    fn new() -> Self {
        Self {
            join_set: tokio::task::JoinSet::new(),
            results: Vec::new(),
            part_idx: 0,
            buffered_scans: std::collections::VecDeque::new(),
        }
    }

    fn has_pending_work(&self) -> bool {
        !self.join_set.is_empty() || !self.buffered_scans.is_empty()
    }

    fn flush_buffered_scans(
        &mut self,
        max_parallel_writes: usize,
        io: Arc<PackedExportIo>,
        hook: Option<Arc<InitialDataFilePipelineHook>>,
        table_root: &IcebergTableLocation,
    ) {
        while self.join_set.len() < max_parallel_writes {
            let Some(scanned) = self.buffered_scans.pop_front() else {
                return;
            };
            self.spawn_write_task(io.clone(), hook.clone(), table_root, scanned);
        }
    }

    fn push_scanned_batch(
        &mut self,
        max_parallel_writes: usize,
        io: Arc<PackedExportIo>,
        hook: Option<Arc<InitialDataFilePipelineHook>>,
        table_root: &IcebergTableLocation,
        scanned: InitialScannedShardBatch,
    ) {
        if self.join_set.len() >= max_parallel_writes {
            self.buffered_scans.push_back(scanned);
        } else {
            self.spawn_write_task(io, hook, table_root, scanned);
        }
    }

    fn record_result(&mut self, result: InitialDataFilePartResult) {
        self.results.push(result);
    }

    fn take_results(&mut self) -> Vec<InitialDataFilePartResult> {
        std::mem::take(&mut self.results)
    }

    fn spawn_write_task(
        &mut self,
        io: Arc<PackedExportIo>,
        hook: Option<Arc<InitialDataFilePipelineHook>>,
        table_root: &IcebergTableLocation,
        scanned: InitialScannedShardBatch,
    ) {
        let data_location = table_root.initial_data_location_for_part(self.part_idx);
        let part_idx_for_task = self.part_idx;
        self.part_idx += 1;
        self.join_set.spawn(async move {
            let result = write_initial_data_file_part_task(
                io,
                data_location,
                part_idx_for_task,
                scanned.shard_idx,
                scanned.scanned,
            )
            .await?;
            if let Some(hook) = hook {
                hook(InitialDataFilePipelineEvent::DataFileWritten(
                    result.timing.clone(),
                ));
            }
            Ok(result)
        });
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
