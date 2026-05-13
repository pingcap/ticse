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
    ResolvedExportTable, Result, ResultContext,
    context::{PackedExportContext, PackedExportIo, PackedExportObjectWriter},
    export::TableRowKeyRange,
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

fn spawn_initial_shard_scan(
    join_set: &mut tokio::task::JoinSet<Result<()>>,
    io: Arc<PackedExportIo>,
    read_ts: txn_types::TimeStamp,
    table: Arc<ResolvedExportTable>,
    schema_batch: Arc<IcebergColumnBatch>,
    sender: mpsc::Sender<Result<InitialScannedShardBatch>>,
    shard: InitialShardScanTask,
    row_limit: usize,
) -> Result<()> {
    let stream = InitialShardScanStream::new(
        table,
        schema_batch,
        shard.shard_idx,
        sender.clone(),
        row_limit,
    )?;
    join_set.spawn(async move {
        if let Err(err) = scan_initial_shard_range(io, read_ts, shard, stream).await {
            let _ = send_initial_scan_batch(&sender, Err(err)).await;
        }
        Ok(())
    });
    Ok(())
}

async fn scan_initial_shard_range(
    io: Arc<PackedExportIo>,
    read_ts: txn_types::TimeStamp,
    shard: InitialShardScanTask,
    stream: InitialShardScanStream,
) -> Result<bool> {
    let snapshot_range = io
        .open_shard_snapshot_range(shard.meta, &shard.range)
        .await?;
    stream.scan_range(read_ts, snapshot_range).await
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
            if !self
                .scan_snapshot_range(
                    read_ts,
                    snapshot_range.snap,
                    &snapshot_range.start,
                    &snapshot_range.end,
                )
                .await?
            {
                return Ok(false);
            }
        }
        self.finish().await
    }

    async fn scan_snapshot_range(
        &mut self,
        read_ts: txn_types::TimeStamp,
        snap: kvengine::SnapAccess,
        start: &[u8],
        end: &[u8],
    ) -> Result<bool> {
        let row_schema = self.row_schema.clone();
        let mut visitor = InitialShardScanBatchVisitor {
            stream: self,
            receiver_open: true,
        };
        row_schema
            .visit_snapshot_range_decoded_batches(read_ts, snap, start, end, &mut visitor)
            .await?;
        Ok(visitor.receiver_open)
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
    let parquet = scanned.batch.encode_parquet_bytes()?;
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

async fn push_initial_scanned_batch_write(
    writes: &mut InitialDataFileWriteQueue,
    table_root: &IcebergTableLocation,
    part_idx: &mut usize,
    scanned: InitialScannedShardBatch,
) -> Result<()> {
    let data_location = table_root.initial_data_location_for_part(*part_idx);
    writes
        .push(data_location, *part_idx, scanned.shard_idx, scanned.scanned)
        .await?;
    *part_idx += 1;
    Ok(())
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
        let concurrency = self.initial_data_file_concurrency_limits();
        assert!(
            concurrency.max_parallel_scans > 0,
            "parallel scan limit must be positive"
        );
        let mut scan_tasks = self
            .initial_data_file_scan_tasks_from_shards(table)
            .into_iter();
        let (scan_sender, mut scan_receiver) = mpsc::channel(1);
        let mut scan_sender = Some(scan_sender);
        let mut scan_join_set = tokio::task::JoinSet::new();
        let scan_io = self.io();
        let scan_read_ts = self.read_ts();
        let scan_table = Arc::new(table.clone());
        let scan_schema_batch = Arc::new(schema_batch.clone());
        let scan_row_limit = self.initial_data_file_row_limit();
        let mut active_scan_tasks = 0;
        for _ in 0..concurrency.max_parallel_scans {
            let Some(task) = scan_tasks.next() else {
                break;
            };
            spawn_initial_shard_scan(
                &mut scan_join_set,
                scan_io.clone(),
                scan_read_ts,
                scan_table.clone(),
                scan_schema_batch.clone(),
                scan_sender
                    .as_ref()
                    .expect("initial data file scan sender must be open")
                    .clone(),
                task,
                scan_row_limit,
            )?;
            active_scan_tasks += 1;
        }
        if active_scan_tasks == 0 {
            scan_sender.take();
        }

        let mut writes = InitialDataFileWriteQueue::new(
            self.object_writer(),
            concurrency.max_parallel_writes,
            self.publish_progress_observer(),
        );
        let mut part_idx = 0;
        while active_scan_tasks > 0 {
            tokio::select! {
                scanned = scan_receiver.recv() => {
                    let scanned = scanned.ok_or_else(|| {
                        crate::Error::from(ErrorKind::RawMessage(
                            "initial data file scan channel closed before scan workers finished".to_string(),
                        ))
                    })??;
                    push_initial_scanned_batch_write(&mut writes, table_root, &mut part_idx, scanned).await?;
                }
                joined = scan_join_set.join_next() => {
                    joined
                        .ok_or_else(|| {
                            crate::Error::from(ErrorKind::RawMessage(
                                "initial data file scan worker set is empty".to_string(),
                            ))
                        })?
                        .map_err(initial_data_file_scan_join_error)??;
                    active_scan_tasks -= 1;
                    if let Some(task) = scan_tasks.next() {
                        spawn_initial_shard_scan(
                            &mut scan_join_set,
                            scan_io.clone(),
                            scan_read_ts,
                            scan_table.clone(),
                            scan_schema_batch.clone(),
                            scan_sender
                                .as_ref()
                                .expect("initial data file scan sender must be open")
                                .clone(),
                            task,
                            scan_row_limit,
                        )?;
                        active_scan_tasks += 1;
                    } else if active_scan_tasks == 0 {
                        scan_sender.take();
                    }
                }
            }
        }
        while let Some(scanned) = scan_receiver.recv().await.transpose()? {
            push_initial_scanned_batch_write(&mut writes, table_root, &mut part_idx, scanned)
                .await?;
        }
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
        let range = TableRowKeyRange::for_table(self.keyspace_id(), &table.table_info);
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
