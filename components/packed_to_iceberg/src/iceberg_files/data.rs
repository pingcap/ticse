// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    collections::VecDeque,
    mem,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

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
    ResolvedExportTable, Result, ResultContext,
    context::{PackedExportContext, PackedExportIo, PackedExportObjectWriter},
    export::TableRowKeyRange,
    snapshot_reader::PackedSnapshotScanner,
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

struct InitialDataFileScanQueue {
    receiver: mpsc::Receiver<Result<InitialScannedShardBatch>>,
    join_set: tokio::task::JoinSet<Result<()>>,
}

impl InitialDataFileScanQueue {
    fn spawn(
        io: Arc<PackedExportIo>,
        read_ts: txn_types::TimeStamp,
        table: ResolvedExportTable,
        schema_batch: IcebergColumnBatch,
        scan_tasks: Vec<InitialShardScanTask>,
        row_limit: usize,
        max_parallel_scans: usize,
    ) -> Self {
        assert!(
            max_parallel_scans > 0,
            "parallel scan limit must be positive"
        );
        assert!(row_limit > 0, "row chunk limit must be positive");
        let worker_count = max_parallel_scans.min(scan_tasks.len());
        let task_queue = Arc::new(InitialShardScanTaskQueue::new(scan_tasks));
        let (sender, receiver) = mpsc::channel(1);
        let mut join_set = tokio::task::JoinSet::new();
        for _ in 0..worker_count {
            let io = io.clone();
            let table = table.clone();
            let schema_batch = schema_batch.clone();
            let task_queue = task_queue.clone();
            let sender = sender.clone();
            join_set.spawn(async move {
                tokio::task::spawn_blocking(move || {
                    scan_initial_shard_worker(
                        io,
                        read_ts,
                        table,
                        schema_batch,
                        task_queue,
                        sender,
                        row_limit,
                    )
                })
                .await
                .map_err(initial_data_file_scan_join_error)?
            });
        }
        drop(sender);
        Self { receiver, join_set }
    }

    async fn recv(&mut self) -> Result<Option<InitialScannedShardBatch>> {
        self.receiver.recv().await.transpose()
    }

    async fn finish(mut self) -> Result<()> {
        while let Some(result) = self.join_set.join_next().await {
            result.map_err(initial_data_file_scan_join_error)??;
        }
        Ok(())
    }
}

struct InitialShardScanTaskQueue {
    tasks: Mutex<VecDeque<InitialShardScanTask>>,
}

impl InitialShardScanTaskQueue {
    fn new(tasks: Vec<InitialShardScanTask>) -> Self {
        Self {
            tasks: Mutex::new(VecDeque::from(tasks)),
        }
    }

    fn pop(&self) -> Result<Option<InitialShardScanTask>> {
        self.tasks
            .lock()
            .map(|mut tasks| tasks.pop_front())
            .map_err(|_| {
                crate::Error::from(ErrorKind::RawMessage(
                    "initial data file scan task queue is poisoned".to_string(),
                ))
            })
    }
}

fn scan_initial_shard_worker(
    io: Arc<PackedExportIo>,
    read_ts: txn_types::TimeStamp,
    table: ResolvedExportTable,
    schema_batch: IcebergColumnBatch,
    task_queue: Arc<InitialShardScanTaskQueue>,
    sender: mpsc::Sender<Result<InitialScannedShardBatch>>,
    row_limit: usize,
) -> Result<()> {
    while let Some(shard) = task_queue.pop()? {
        match scan_initial_shard_range(
            &io,
            read_ts,
            &table,
            &schema_batch,
            shard,
            &sender,
            row_limit,
        ) {
            Ok(true) => {}
            Ok(false) => return Ok(()),
            Err(err) => {
                let _ = send_initial_scan_batch(&sender, Err(err));
                return Ok(());
            }
        }
    }
    Ok(())
}

fn scan_initial_shard_range(
    io: &Arc<PackedExportIo>,
    read_ts: txn_types::TimeStamp,
    table: &ResolvedExportTable,
    schema_batch: &IcebergColumnBatch,
    shard: InitialShardScanTask,
    sender: &mpsc::Sender<Result<InitialScannedShardBatch>>,
    row_limit: usize,
) -> Result<bool> {
    let scanner = io.open_shard_scanner(read_ts, shard.meta)?;
    InitialShardScanStream::new(table, schema_batch, shard.shard_idx, sender, row_limit)?
        .scan_range(io, &scanner, &shard.range)
}

/// Stateful row-chunk builder for one shard-aligned scanner pass.
///
/// Keeping one pass per shard avoids reopening the same shard iterator for
/// every row-limited Parquet chunk while preserving bounded chunk handoff.
struct InitialShardScanStream<'a> {
    table: &'a ResolvedExportTable,
    schema_batch: &'a IcebergColumnBatch,
    row_schema: ExportRowSchema,
    shard_idx: usize,
    sender: &'a mpsc::Sender<Result<InitialScannedShardBatch>>,
    columns: ExportColumns,
    pending_pairs: Vec<(Vec<u8>, Vec<u8>)>,
    row_count: usize,
    row_limit: usize,
    chunk_started: Instant,
    scan_error: Option<crate::Error>,
    receiver_open: bool,
}

impl<'a> InitialShardScanStream<'a> {
    fn new(
        table: &'a ResolvedExportTable,
        schema_batch: &'a IcebergColumnBatch,
        shard_idx: usize,
        sender: &'a mpsc::Sender<Result<InitialScannedShardBatch>>,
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
            pending_pairs: Vec::with_capacity(INITIAL_DATA_FILE_DECODE_BATCH_ROWS),
            shard_idx,
            sender,
            row_count: 0,
            row_limit,
            chunk_started: Instant::now(),
            scan_error: None,
            receiver_open: true,
        })
    }

    fn scan_range(
        mut self,
        io: &PackedExportIo,
        scanner: &PackedSnapshotScanner,
        range: &TableRowKeyRange,
    ) -> Result<bool> {
        io.runtime()
            .block_on(scanner.for_each_visible_kv_in_range_async(
                range.start(),
                range.end(),
                |key, _, value| self.push_visible_key_value(key, value),
            ))
            .map_err(|e| ErrorKind::RawMessage(e.to_string()))?;
        if let Some(err) = self.scan_error {
            return Err(err);
        }
        if !self.receiver_open {
            return Ok(false);
        }
        self.finish()
    }

    fn push_visible_key_value(&mut self, key: &[u8], value: &[u8]) -> bool {
        self.pending_pairs.push((key.to_vec(), value.to_vec()));
        let remaining_rows = self.row_limit - self.row_count;
        let decode_rows = remaining_rows.min(INITIAL_DATA_FILE_DECODE_BATCH_ROWS);
        if self.pending_pairs.len() < decode_rows {
            return true;
        }
        match self.drain_pending_pairs() {
            Ok(true) => true,
            Ok(false) => {
                self.receiver_open = false;
                false
            }
            Err(err) => {
                self.scan_error = Some(err);
                false
            }
        }
    }

    fn drain_pending_pairs(&mut self) -> Result<bool> {
        if self.pending_pairs.is_empty() {
            return Ok(true);
        }
        let pending_pairs = mem::replace(
            &mut self.pending_pairs,
            Vec::with_capacity(INITIAL_DATA_FILE_DECODE_BATCH_ROWS),
        );
        let pending_row_count = pending_pairs.len();
        let decoded_rows = self
            .columns
            .append_visible_key_values(&self.row_schema, pending_pairs)?;
        if decoded_rows != pending_row_count {
            return Err(ErrorKind::RawMessage(
                format_args!(
                    "decoded {decoded_rows} row(s) from {pending_row_count} pending KV pair(s)"
                )
                .to_string(),
            )
            .into());
        }
        self.row_count += decoded_rows;
        if self.row_count < self.row_limit {
            return Ok(true);
        }
        self.flush(self.chunk_started.elapsed())
    }

    fn finish(&mut self) -> Result<bool> {
        if !self.drain_pending_pairs()? {
            return Ok(false);
        }
        if self.row_count == 0 {
            return Ok(true);
        }
        self.flush(self.chunk_started.elapsed())
    }

    fn flush(&mut self, scan_decode_elapsed: Duration) -> Result<bool> {
        let chunk_columns = mem::replace(
            &mut self.columns,
            new_initial_data_file_columns(&self.row_schema, self.row_limit),
        );
        self.row_count = 0;
        let scanned = build_scanned_initial_data_batch_from_columns(
            self.table,
            self.schema_batch,
            chunk_columns,
            scan_decode_elapsed,
        )?
        .expect("row-limited shard scan must not flush an empty chunk");
        let sent = send_initial_scan_batch(
            self.sender,
            Ok(InitialScannedShardBatch {
                shard_idx: self.shard_idx,
                scanned,
            }),
        );
        if sent {
            self.chunk_started = Instant::now();
        }
        Ok(sent)
    }
}

fn send_initial_scan_batch(
    sender: &mpsc::Sender<Result<InitialScannedShardBatch>>,
    mut batch: Result<InitialScannedShardBatch>,
) -> bool {
    // Row-limit flushes happen inside the scanner's async iterator callback.
    // Use try-send backpressure here instead of Tokio's blocking_send, which
    // panics when called from an entered runtime.
    loop {
        match sender.try_send(batch) {
            Ok(()) => return true,
            Err(mpsc::error::TrySendError::Closed(_)) => return false,
            Err(mpsc::error::TrySendError::Full(returned_batch)) => {
                batch = returned_batch;
                std::thread::sleep(Duration::from_millis(1));
            }
        }
    }
}

fn new_initial_data_file_columns(row_schema: &ExportRowSchema, row_limit: usize) -> ExportColumns {
    ExportColumns::from_schema_with_capacity(row_schema, row_limit.min(16_384))
}

struct InitialDataFileWriteQueue {
    writer: PackedExportObjectWriter,
    max_parallel_writes: usize,
    progress_observer: Option<Arc<PackedExportProgressObserver>>,
    join_set: tokio::task::JoinSet<Result<InitialDataFilePartResult>>,
    results: Vec<InitialDataFilePartResult>,
}

impl InitialDataFileWriteQueue {
    fn new(
        writer: PackedExportObjectWriter,
        max_parallel_writes: usize,
        progress_observer: Option<Arc<PackedExportProgressObserver>>,
    ) -> Self {
        assert!(
            max_parallel_writes > 0,
            "parallel write limit must be positive"
        );
        Self {
            writer,
            max_parallel_writes,
            progress_observer,
            join_set: tokio::task::JoinSet::new(),
            results: Vec::new(),
        }
    }

    async fn push(
        &mut self,
        data_location: ObjectLocation,
        part_idx: usize,
        shard_idx: usize,
        scanned: ScannedInitialDataBatch,
    ) -> Result<()> {
        let writer = self.writer.clone();
        let progress_observer = self.progress_observer.clone();
        self.join_set.spawn(async move {
            let result = write_initial_data_file_part_task(
                writer,
                data_location,
                part_idx,
                shard_idx,
                scanned,
            )
            .await?;
            if let Some(observer) = progress_observer {
                observer(&result.timing);
            }
            Ok(result)
        });
        if self.join_set.len() >= self.max_parallel_writes {
            self.collect_next().await?;
        }
        Ok(())
    }

    async fn finish(mut self) -> Result<InitialDataFileDescriptors> {
        while !self.join_set.is_empty() {
            self.collect_next().await?;
        }
        Ok(initial_data_file_descriptors_from_results(self.results))
    }

    async fn collect_next(&mut self) -> Result<()> {
        let result = self
            .join_set
            .join_next()
            .await
            .ok_or_else(|| {
                ErrorKind::RawMessage("initial data file write queue is empty".to_string())
            })?
            .map_err(initial_data_file_join_error)??;
        self.results.push(result);
        Ok(())
    }
}

async fn write_initial_data_file_part_task(
    writer: PackedExportObjectWriter,
    data_location: ObjectLocation,
    part_idx: usize,
    shard_idx: usize,
    scanned: ScannedInitialDataBatch,
) -> Result<InitialDataFilePartResult> {
    let encode_started = Instant::now();
    let parquet = tokio::task::spawn_blocking(move || scanned.batch.encode_parquet_bytes())
        .await
        .map_err(initial_data_file_join_error)??;
    let parquet_encode_elapsed = encode_started.elapsed();
    let write_started = Instant::now();
    let parquet_facts = writer
        .write_parquet_object(&parquet, data_location.key())
        .await?;
    let dfs_write_elapsed = write_started.elapsed();

    build_initial_data_file_part_result(
        PackedExportDataFileTiming {
            part_index: part_idx,
            shard_index: shard_idx,
            row_count: scanned.row_count,
            parquet_bytes: parquet_facts.file_size_bytes,
            scan_decode_elapsed: scanned.scan_decode_elapsed,
            parquet_encode_elapsed,
            dfs_write_elapsed,
        },
        parquet_facts,
        data_location,
    )
}

fn build_initial_data_file_part_result(
    timing: PackedExportDataFileTiming,
    parquet_facts: IcebergDataFileFacts,
    data_location: ObjectLocation,
) -> Result<InitialDataFilePartResult> {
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

impl PackedExportContext {
    pub(super) async fn write_initial_data_file_descriptors(
        &mut self,
        table_root: &IcebergTableLocation,
        batches: &[IcebergColumnBatch],
    ) -> Result<Vec<IcebergSpecDataFile>> {
        let mut descriptors = Vec::with_capacity(batches.len());
        for (batch_idx, batch) in batches.iter().enumerate() {
            descriptors.push(
                self.write_initial_batch_data_file(table_root, batch_idx, batches.len(), batch)
                    .await?,
            );
        }
        Ok(descriptors)
    }

    pub(super) async fn write_initial_shard_data_file_descriptors(
        &mut self,
        table: &ResolvedExportTable,
        table_root: &IcebergTableLocation,
        schema_batch: &IcebergColumnBatch,
    ) -> Result<InitialDataFileDescriptors> {
        self.write_initial_shard_data_file_descriptors_parallel(table, table_root, schema_batch)
            .await
    }

    async fn write_initial_shard_data_file_descriptors_parallel(
        &mut self,
        table: &ResolvedExportTable,
        table_root: &IcebergTableLocation,
        schema_batch: &IcebergColumnBatch,
    ) -> Result<InitialDataFileDescriptors> {
        let tasks = self.initial_data_file_scan_tasks_from_shards(table);
        let concurrency = self.initial_data_file_concurrency_limits();
        let mut scans = InitialDataFileScanQueue::spawn(
            self.io(),
            self.read_ts(),
            table.clone(),
            schema_batch.clone(),
            tasks,
            self.initial_data_file_row_limit(),
            concurrency.max_parallel_scans,
        );
        let mut writes = InitialDataFileWriteQueue::new(
            self.object_writer(),
            concurrency.max_parallel_writes,
            self.publish_progress_observer(),
        );
        let mut part_idx = 0;
        while let Some(scanned) = scans.recv().await? {
            let data_location = table_root.initial_data_location_for_part(part_idx);
            writes
                .push(data_location, part_idx, scanned.shard_idx, scanned.scanned)
                .await?;
            part_idx += 1;
        }
        scans.finish().await?;
        let mut published = writes.finish().await?;
        if published.descriptors.is_empty() {
            published.descriptors.push(
                self.write_initial_batch_data_file(table_root, 0, 1, schema_batch)
                    .await?,
            );
        }
        Ok(published)
    }

    fn initial_data_file_scan_tasks_from_shards(
        &self,
        table: &ResolvedExportTable,
    ) -> Vec<InitialShardScanTask> {
        let range = TableRowKeyRange::new(self.keyspace_id(), table.table_info.id);
        self.shard_scan_ranges_with_metas(&range)
            .into_iter()
            .enumerate()
            .map(|(shard_idx, (meta, range))| InitialShardScanTask {
                shard_idx,
                meta,
                range,
            })
            .collect()
    }

    async fn write_initial_batch_data_file(
        &mut self,
        table_root: &IcebergTableLocation,
        batch_idx: usize,
        batch_count: usize,
        batch: &IcebergColumnBatch,
    ) -> Result<IcebergSpecDataFile> {
        let data_location = table_root.initial_data_location_for_batch(batch_idx, batch_count);
        self.write_initial_data_file_at(data_location, batch).await
    }

    async fn write_initial_data_file_at(
        &mut self,
        data_location: ObjectLocation,
        batch: &IcebergColumnBatch,
    ) -> Result<IcebergSpecDataFile> {
        let parquet = batch.encode_parquet_bytes()?;
        let parquet_facts = self
            .write_parquet_object(&parquet, data_location.key())
            .await?;
        parquet_facts.describe_at_location(data_location.location())
    }
}
