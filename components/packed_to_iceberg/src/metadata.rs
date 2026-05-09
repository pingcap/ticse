// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    collections::{HashMap, VecDeque},
    mem,
    sync::{Arc, Mutex},
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use bytes::Bytes;
use iceberg::{
    TableCreation,
    io::FileIOBuilder as IcebergFileIOBuilder,
    spec::{
        DataContentType as IcebergSpecDataContentType, DataFile as IcebergSpecDataFile,
        DataFileBuilder as IcebergSpecDataFileBuilder, DataFileFormat as IcebergSpecDataFileFormat,
        FormatVersion as IcebergSpecFormatVersion, MAIN_BRANCH as ICEBERG_MAIN_BRANCH,
        Manifest as IcebergSpecManifest, ManifestContentType as IcebergSpecManifestContentType,
        ManifestEntry as IcebergSpecManifestEntry, ManifestFile as IcebergSpecManifestFile,
        ManifestListWriter as IcebergSpecManifestListWriter,
        ManifestMetadata as IcebergSpecManifestMetadata,
        ManifestStatus as IcebergSpecManifestStatus, ManifestWriter as IcebergSpecManifestWriter,
        Operation as IcebergSpecOperation, Schema as IcebergSpecSchema,
        Snapshot as IcebergSpecSnapshot, Struct as IcebergSpecStruct,
        Summary as IcebergSpecSummary, TableMetadata as IcebergSpecTableMetadata,
        TableMetadataBuilder as IcebergSpecTableMetadataBuilder,
    },
};
use native_br::snapshot_reader::SnapshotKvScanner;
use tokio::sync::mpsc;
use url::Url;
use uuid::Uuid;

use crate::{
    ErrorKind, ExportColumns, ExportRowSchema, IcebergColumnBatch, IcebergDataFileFacts,
    ResolvedExportTable, Result, ResultContext,
    context::{PackedExportContext, PackedExportObjectWriter},
    export::TableRowKeyRange,
    row_schema::ExportRowDecoder,
};

async fn read_staged_iceberg_bytes(
    file_io: &iceberg::io::FileIO,
    staged_location: &str,
) -> Result<Bytes> {
    file_io
        .new_input(staged_location)
        .with_context(format_args!(
            "failed to reopen iceberg staging output {staged_location}"
        ))?
        .read()
        .await
        .with_context(format_args!(
            "failed to read staged iceberg avro bytes from {staged_location}"
        ))
}

/// Minimal persisted object facts returned after writing one Iceberg file.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WrittenIcebergObject {
    pub object_key: String,
    pub location: String,
    pub file_size_bytes: u64,
}

/// Minimal persisted-file facts returned after writing the first Iceberg table
/// metadata JSON to one DFS/object-store key.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct IcebergMetadataFileFacts {
    pub metadata_file: WrittenIcebergObject,
}

/// Minimal persisted-file facts returned after writing the first manifest file
/// plus its manifest-list companion for one snapshot.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct IcebergSnapshotManifestFacts {
    pub manifest_file: WrittenIcebergObject,
    pub manifest_list_file: WrittenIcebergObject,
}

struct WrittenManifestFile {
    object: WrittenIcebergObject,
    manifest_file: IcebergSpecManifestFile,
}

impl IcebergColumnBatch {
    /// Convert the current batch columns into an official Iceberg schema.
    pub fn to_iceberg_schema(&self) -> Result<IcebergSpecSchema> {
        let iceberg_fields = self
            .columns
            .iter()
            .map(|column| Arc::new(column.field.clone()))
            .collect::<Vec<_>>();
        IcebergSpecSchema::builder()
            .with_fields(iceberg_fields)
            .build()
            .with_context("failed to build iceberg schema")
    }

    /// Assemble the official Iceberg table-creation input for this table once
    /// the caller has chosen the table root location.
    pub fn to_iceberg_table_creation(
        &self,
        table_location: impl Into<String>,
    ) -> Result<TableCreation> {
        let table_location = table_location.into();
        if table_location.is_empty() {
            return Err(ErrorKind::EmptyIcebergValue {
                name: "iceberg table location",
            }
            .into());
        }

        Ok(TableCreation::builder()
            .name(self.table_name.clone())
            .location(table_location)
            .schema(self.to_iceberg_schema()?)
            .build())
    }

    /// Build the first Iceberg table metadata for a brand-new table.
    ///
    /// This path normalizes field ids through `with_fresh_field_ids()` before
    /// invoking Iceberg's new-table metadata builder, so metadata uses the
    /// same fresh-id authority as the matching parquet path.
    pub fn build_initial_table_metadata(
        &self,
        table_location: impl Into<String>,
    ) -> Result<IcebergSpecTableMetadata> {
        let fresh = self.with_fresh_field_ids()?;
        let table_creation = fresh.to_iceberg_table_creation(table_location.into())?;
        let builder = IcebergSpecTableMetadataBuilder::from_table_creation(table_creation)
            .with_context(format_args!(
                "failed to start iceberg table metadata builder for {}.{}",
                self.database_name, self.table_name
            ))?;

        builder
            .build()
            .map(|result| result.metadata)
            .with_context(format_args!(
                "failed to build iceberg table metadata for {}.{}",
                self.database_name, self.table_name
            ))
    }
}

/// Extra table-metadata construction used by the packed export path.
pub trait IcebergTableMetadataExt {
    /// Add the first append snapshot edge to brand-new table metadata,
    /// pointing at the already-written data files.
    fn with_initial_append_snapshot_files(
        &self,
        added_data_files: &[IcebergSpecDataFile],
    ) -> Result<IcebergSpecTableMetadata>;

    fn initial_append_snapshot(
        &self,
        added_data_files: &[IcebergSpecDataFile],
    ) -> Result<IcebergSpecSnapshot>;

    fn manifest_for_snapshot_added_files(
        &self,
        snapshot: &IcebergSpecSnapshot,
        added_data_files: &[IcebergSpecDataFile],
    ) -> Result<IcebergSpecManifest>;
}

impl IcebergTableMetadataExt for IcebergSpecTableMetadata {
    fn with_initial_append_snapshot_files(
        &self,
        added_data_files: &[IcebergSpecDataFile],
    ) -> Result<IcebergSpecTableMetadata> {
        validate_initial_append_metadata(self)?;
        let snapshot = self.initial_append_snapshot(added_data_files)?;
        metadata_with_initial_append_snapshot(self, snapshot)
    }

    fn initial_append_snapshot(
        &self,
        added_data_files: &[IcebergSpecDataFile],
    ) -> Result<IcebergSpecSnapshot> {
        require_data_files(
            added_data_files,
            "create initial iceberg append snapshot",
            format_args!("at {}", self.location()).to_string(),
        )?;

        let mut snapshot_bytes = [0u8; 8];
        snapshot_bytes.copy_from_slice(&Uuid::new_v4().as_bytes()[..8]);
        let snapshot_id = i64::from_be_bytes(snapshot_bytes) & i64::MAX;
        let timestamp_ms = i64::try_from(
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .with_context("system clock drifted before unix epoch")?
                .as_millis(),
        )
        .with_context("current unix timestamp exceeded i64 milliseconds")?;
        let manifest_list = IcebergTableLocation::from_location(self.location())?
            .initial_manifest_list_location(snapshot_id)
            .location();
        let summary = initial_append_snapshot_summary(self, added_data_files)?;

        Ok(IcebergSpecSnapshot::builder()
            .with_snapshot_id(snapshot_id)
            .with_sequence_number(self.next_sequence_number())
            .with_timestamp_ms(timestamp_ms)
            .with_manifest_list(manifest_list)
            .with_summary(summary)
            .with_schema_id(self.current_schema_id())
            .build())
    }

    fn manifest_for_snapshot_added_files(
        &self,
        snapshot: &IcebergSpecSnapshot,
        added_data_files: &[IcebergSpecDataFile],
    ) -> Result<IcebergSpecManifest> {
        require_data_files(
            added_data_files,
            "build iceberg manifest",
            format_args!("for snapshot {}", snapshot.snapshot_id()).to_string(),
        )?;

        let entries = added_data_files
            .iter()
            .map(|added_data_file| initial_added_manifest_entry(self, snapshot, added_data_file))
            .collect();
        Ok(IcebergSpecManifest::new(
            initial_manifest_metadata(self),
            entries,
        ))
    }
}

fn validate_initial_append_metadata(metadata: &IcebergSpecTableMetadata) -> Result<()> {
    if metadata.current_snapshot_id().is_some() || !metadata.history().is_empty() {
        return Err(ErrorKind::InvalidIcebergOperation {
            operation: "add initial append snapshot",
            reason: format_args!(
                "table metadata at {} already has snapshot history",
                metadata.location()
            )
            .to_string(),
        }
        .into());
    }
    Ok(())
}

fn metadata_with_initial_append_snapshot(
    metadata: &IcebergSpecTableMetadata,
    snapshot: IcebergSpecSnapshot,
) -> Result<IcebergSpecTableMetadata> {
    metadata
        .clone()
        .into_builder(None)
        .set_branch_snapshot(snapshot, ICEBERG_MAIN_BRANCH)
        .with_context(format_args!(
            "failed to add initial iceberg append snapshot for {}",
            metadata.location()
        ))?
        .build()
        .map(|result| result.metadata)
        .with_context(format_args!(
            "failed to finalize initial iceberg append snapshot for {}",
            metadata.location()
        ))
}

fn require_data_files(
    added_data_files: &[IcebergSpecDataFile],
    operation: &'static str,
    target: String,
) -> Result<()> {
    if added_data_files.is_empty() {
        return Err(ErrorKind::InvalidIcebergOperation {
            operation,
            reason: format_args!("missing data files {target}").to_string(),
        }
        .into());
    }
    Ok(())
}

fn initial_append_snapshot_summary(
    metadata: &IcebergSpecTableMetadata,
    added_data_files: &[IcebergSpecDataFile],
) -> Result<IcebergSpecSummary> {
    Ok(IcebergSpecSummary {
        operation: IcebergSpecOperation::Append,
        additional_properties: HashMap::from([
            (
                "added-data-files".to_owned(),
                added_data_files.len().to_string(),
            ),
            (
                "added-records".to_owned(),
                checked_data_file_sum(metadata, added_data_files, "added-records", |file| {
                    file.record_count()
                })?
                .to_string(),
            ),
            (
                "added-files-size".to_owned(),
                checked_data_file_sum(metadata, added_data_files, "added-files-size", |file| {
                    file.file_size_in_bytes()
                })?
                .to_string(),
            ),
        ]),
    })
}

fn checked_data_file_sum(
    metadata: &IcebergSpecTableMetadata,
    data_files: &[IcebergSpecDataFile],
    metric_name: &'static str,
    value: impl Fn(&IcebergSpecDataFile) -> u64,
) -> Result<u64> {
    data_files.iter().try_fold(0u64, |total, file| {
        total.checked_add(value(file)).ok_or_else(|| {
            ErrorKind::IcebergSnapshotSummaryOverflow {
                metric: metric_name,
                location: metadata.location().to_owned(),
            }
            .into()
        })
    })
}

fn initial_manifest_metadata(metadata: &IcebergSpecTableMetadata) -> IcebergSpecManifestMetadata {
    IcebergSpecManifestMetadata::builder()
        .schema(metadata.current_schema().clone())
        .schema_id(metadata.current_schema_id())
        .format_version(metadata.format_version())
        .partition_spec(metadata.default_partition_spec().as_ref().clone())
        .content(IcebergSpecManifestContentType::Data)
        .build()
}

fn initial_added_manifest_entry(
    metadata: &IcebergSpecTableMetadata,
    snapshot: &IcebergSpecSnapshot,
    added_data_file: &IcebergSpecDataFile,
) -> IcebergSpecManifestEntry {
    let entry_builder = IcebergSpecManifestEntry::builder()
        .status(IcebergSpecManifestStatus::Added)
        .data_file(added_data_file.clone());

    match metadata.format_version() {
        IcebergSpecFormatVersion::V1 => entry_builder.snapshot_id(snapshot.snapshot_id()).build(),
        IcebergSpecFormatVersion::V2 => entry_builder.build(),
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

/// Default row bound for one streamed Parquet data file in the packed publish
/// path. It keeps real TPCC-sized shards from becoming single giant payloads.
pub(crate) const INITIAL_DATA_FILE_ROW_LIMIT: usize = 500_000;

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

struct InitialDataFileDescriptors {
    descriptors: Vec<IcebergSpecDataFile>,
    timing_report: PackedExportPublishReport,
}

struct InitialShardScanTask {
    shard_idx: usize,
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
        scanner: Arc<SnapshotKvScanner>,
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
            let scanner = scanner.clone();
            let table = table.clone();
            let schema_batch = schema_batch.clone();
            let task_queue = task_queue.clone();
            let sender = sender.clone();
            join_set.spawn(async move {
                tokio::task::spawn_blocking(move || {
                    scan_initial_shard_worker(
                        scanner,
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
    scanner: Arc<SnapshotKvScanner>,
    table: ResolvedExportTable,
    schema_batch: IcebergColumnBatch,
    task_queue: Arc<InitialShardScanTaskQueue>,
    sender: mpsc::Sender<Result<InitialScannedShardBatch>>,
    row_limit: usize,
) -> Result<()> {
    while let Some(shard) = task_queue.pop()? {
        match scan_initial_shard_range(
            &scanner,
            &table,
            &schema_batch,
            &shard.range,
            shard.shard_idx,
            &sender,
            row_limit,
        ) {
            Ok(true) => {}
            Ok(false) => return Ok(()),
            Err(err) => {
                let _ = sender.blocking_send(Err(err));
                return Ok(());
            }
        }
    }
    Ok(())
}

fn scan_initial_shard_range(
    scanner: &SnapshotKvScanner,
    table: &ResolvedExportTable,
    schema_batch: &IcebergColumnBatch,
    range: &TableRowKeyRange,
    shard_idx: usize,
    sender: &mpsc::Sender<Result<InitialScannedShardBatch>>,
    row_limit: usize,
) -> Result<bool> {
    InitialShardScanStream::new(table, schema_batch, shard_idx, sender, row_limit)?
        .scan_range(scanner, range)
}

/// Stateful row-chunk builder for one shard-aligned scanner pass.
///
/// Keeping one pass per shard avoids reopening the same shard iterator for
/// every row-limited Parquet chunk while preserving bounded chunk handoff.
struct InitialShardScanStream<'a> {
    table: &'a ResolvedExportTable,
    schema_batch: &'a IcebergColumnBatch,
    row_decoder: ExportRowDecoder,
    shard_idx: usize,
    sender: &'a mpsc::Sender<Result<InitialScannedShardBatch>>,
    columns: ExportColumns,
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
            row_decoder: row_schema.into_decoder(),
            columns,
            shard_idx,
            sender,
            row_count: 0,
            row_limit,
            chunk_started: Instant::now(),
            scan_error: None,
            receiver_open: true,
        })
    }

    fn scan_range(mut self, scanner: &SnapshotKvScanner, range: &TableRowKeyRange) -> Result<bool> {
        scanner
            .for_each_visible_kv_in_range(range.start(), range.end(), |key, _, value| {
                self.push_visible_key_value(key, value)
            })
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
        if let Err(err) =
            self.columns
                .push_visible_key_value_with_decoder(&mut self.row_decoder, key, value)
        {
            self.scan_error = Some(err);
            return false;
        }
        self.row_count += 1;
        if self.row_count < self.row_limit {
            return true;
        }
        match self.flush(self.chunk_started.elapsed()) {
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

    fn finish(&mut self) -> Result<bool> {
        if self.row_count == 0 {
            return Ok(true);
        }
        self.flush(self.chunk_started.elapsed())
    }

    fn flush(&mut self, scan_decode_elapsed: Duration) -> Result<bool> {
        let chunk_columns = mem::replace(
            &mut self.columns,
            new_initial_data_file_columns(self.row_decoder.schema(), self.row_limit),
        );
        self.row_count = 0;
        let scanned = build_scanned_initial_data_batch_from_columns(
            self.table,
            self.schema_batch,
            chunk_columns,
            scan_decode_elapsed,
        )?
        .expect("row-limited shard scan must not flush an empty chunk");
        let sent = self
            .sender
            .blocking_send(Ok(InitialScannedShardBatch {
                shard_idx: self.shard_idx,
                scanned,
            }))
            .is_ok();
        if sent {
            self.chunk_started = Instant::now();
        }
        Ok(sent)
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
    pub(crate) async fn publish_initial_table_by_shard(
        &mut self,
        table: &ResolvedExportTable,
        table_object_key: String,
    ) -> Result<IcebergMetadataFileFacts> {
        if tokio::runtime::Handle::try_current().is_ok() {
            self.publish_initial_table_by_shard_inner(table, table_object_key)
                .await
        } else {
            let object_dfs = self.object_dfs();
            object_dfs
                .get_runtime()
                .block_on(self.publish_initial_table_by_shard_inner(table, table_object_key))
        }
    }

    async fn publish_initial_table_by_shard_inner(
        &mut self,
        table: &ResolvedExportTable,
        table_object_key: String,
    ) -> Result<IcebergMetadataFileFacts> {
        self.clear_last_publish_report();
        let schema_batch = table
            .build_iceberg_table_batch(table.empty_export_columns()?)?
            .into_fresh_field_ids()?;
        let table_location = self.object_location(&table_object_key)?;
        let table_root = IcebergTableLocation::new(table_location.clone());
        let InitialDataFileDescriptors {
            descriptors,
            timing_report,
        } = self
            .write_initial_shard_data_file_descriptors(table, &table_root, &schema_batch)
            .await?;
        self.set_last_publish_report(timing_report);
        let metadata = schema_batch.build_initial_table_metadata(table_location.location())?;
        let appended = metadata.with_initial_append_snapshot_files(&descriptors)?;

        self.write_initial_snapshot_manifest_files(&appended, &descriptors)
            .await?;
        self.write_initial_metadata(&appended).await
    }

    /// Publish compatible in-memory batches as one brand-new Iceberg table.
    pub async fn publish_initial_table_batches(
        &mut self,
        batches: &[IcebergColumnBatch],
        table_object_key: impl Into<String>,
    ) -> Result<IcebergMetadataFileFacts> {
        self.clear_last_publish_report();
        let table_object_key = table_object_key.into();
        let (first_batch, rest_batches) =
            batches
                .split_first()
                .ok_or_else(|| ErrorKind::InvalidIcebergOperation {
                    operation: "publish iceberg table",
                    reason: "missing input batches".to_string(),
                })?;
        let fresh_batches = first_batch.fresh_publish_batches_with(rest_batches)?;
        let table_location = self.object_location(&table_object_key)?;
        let table_root = IcebergTableLocation::new(table_location.clone());
        let descriptors = self
            .write_initial_data_file_descriptors(&table_root, &fresh_batches)
            .await?;
        let metadata = fresh_batches[0].build_initial_table_metadata(table_location.location())?;
        let appended = metadata.with_initial_append_snapshot_files(&descriptors)?;

        self.write_initial_snapshot_manifest_files(&appended, &descriptors)
            .await?;
        self.write_initial_metadata(&appended).await
    }

    /// Write the first table metadata JSON to object storage.
    pub async fn write_initial_metadata(
        &mut self,
        metadata: &IcebergSpecTableMetadata,
    ) -> Result<IcebergMetadataFileFacts> {
        let metadata_location =
            IcebergTableLocation::new(self.object_location_from_location(metadata.location())?)
                .initial_metadata_location();
        let json_bytes =
            serde_json::to_vec(metadata)
                .map(Bytes::from)
                .with_context(format_args!(
                    "failed to serialize iceberg table metadata for {}",
                    metadata.location()
                ))?;
        let written = self
            .write_iceberg_object(metadata_location, json_bytes, "table metadata")
            .await?;

        Ok(IcebergMetadataFileFacts {
            metadata_file: written,
        })
    }

    /// Write the first manifest file and manifest-list avro for this table's
    /// current snapshot when it references several data files.
    pub async fn write_initial_snapshot_manifest_files(
        &mut self,
        metadata: &IcebergSpecTableMetadata,
        added_data_files: &[IcebergSpecDataFile],
    ) -> Result<IcebergSnapshotManifestFacts> {
        let snapshot = metadata
            .current_snapshot()
            .map(AsRef::as_ref)
            .ok_or_else(|| ErrorKind::InvalidIcebergOperation {
                operation: "materialize iceberg snapshot manifest files",
                reason: format_args!(
                    "table metadata at {} has no current snapshot",
                    metadata.location()
                )
                .to_string(),
            })?;
        let WrittenManifestFile {
            object: manifest,
            manifest_file,
        } = self
            .write_initial_snapshot_manifest_file(metadata, snapshot, added_data_files)
            .await?;
        let manifest_list = self
            .write_initial_snapshot_manifest_list_file(metadata, snapshot, manifest_file)
            .await?;

        Ok(IcebergSnapshotManifestFacts {
            manifest_file: manifest,
            manifest_list_file: manifest_list,
        })
    }

    async fn write_initial_data_file_descriptors(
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

    async fn write_initial_shard_data_file_descriptors(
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
            self.scanner(),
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
        self.shard_scan_ranges(&range)
            .into_iter()
            .enumerate()
            .map(|(shard_idx, range)| InitialShardScanTask { shard_idx, range })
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

    async fn write_initial_snapshot_manifest_file(
        &mut self,
        metadata: &IcebergSpecTableMetadata,
        snapshot: &IcebergSpecSnapshot,
        added_data_files: &[IcebergSpecDataFile],
    ) -> Result<WrittenManifestFile> {
        let manifest_location =
            IcebergTableLocation::new(self.object_location_from_location(metadata.location())?)
                .initial_manifest_location();
        let manifest_location_string = manifest_location.location();
        let manifest = metadata.manifest_for_snapshot_added_files(snapshot, added_data_files)?;
        let (manifest_bytes, manifest_file) = self
            .stage_manifest_avro(manifest, snapshot.snapshot_id(), &manifest_location_string)
            .await?;
        let object = self
            .write_iceberg_object(manifest_location, manifest_bytes, "manifest")
            .await?;

        Ok(WrittenManifestFile {
            object,
            manifest_file,
        })
    }

    async fn write_initial_snapshot_manifest_list_file(
        &mut self,
        metadata: &IcebergSpecTableMetadata,
        snapshot: &IcebergSpecSnapshot,
        manifest_file: IcebergSpecManifestFile,
    ) -> Result<WrittenIcebergObject> {
        let manifest_list_location =
            self.object_location_from_location(snapshot.manifest_list())?;
        let manifest_list_bytes = self
            .stage_manifest_list_avro(metadata, snapshot, manifest_file)
            .await?;
        self.write_iceberg_object(manifest_list_location, manifest_list_bytes, "manifest list")
            .await
    }

    async fn write_iceberg_object(
        &mut self,
        object_location: ObjectLocation,
        bytes: Bytes,
        object_kind: &str,
    ) -> Result<WrittenIcebergObject> {
        let object_key = object_location.key();
        let location = object_location.location();
        let file_size_bytes = u64::try_from(bytes.len()).with_context(format_args!(
            "failed to report size for iceberg {object_kind} object {object_key}"
        ))?;
        self.put_object(object_key.clone(), bytes).await?;

        Ok(WrittenIcebergObject {
            object_key,
            location,
            file_size_bytes,
        })
    }

    async fn stage_manifest_avro(
        &mut self,
        manifest: IcebergSpecManifest,
        snapshot_id: i64,
        manifest_location: &str,
    ) -> Result<(Bytes, IcebergSpecManifestFile)> {
        let staged_location = format!(
            "memory:///packed-to-iceberg/{}/manifest.avro",
            Uuid::new_v4()
        );
        let file_io = self.iceberg_memory_file_io()?;
        let output = file_io
            .new_output(&staged_location)
            .with_context(format_args!(
                "failed to open iceberg staging output {staged_location}"
            ))?;
        let mut manifest_file = IcebergSpecManifestWriter::new(output, snapshot_id, vec![])
            .write(manifest)
            .await
            .with_context(format_args!(
                "failed to stage iceberg manifest for snapshot {snapshot_id} at {manifest_location}"
            ))?;
        manifest_file.manifest_path = manifest_location.to_owned();
        let bytes = read_staged_iceberg_bytes(&file_io, &staged_location).await?;
        Ok((bytes, manifest_file))
    }

    async fn stage_manifest_list_avro(
        &mut self,
        metadata: &IcebergSpecTableMetadata,
        snapshot: &IcebergSpecSnapshot,
        manifest_file: IcebergSpecManifestFile,
    ) -> Result<Bytes> {
        let staged_location = format!(
            "memory:///packed-to-iceberg/{}/manifest-list.avro",
            Uuid::new_v4()
        );
        let file_io = self.iceberg_memory_file_io()?;
        let output = file_io
            .new_output(&staged_location)
            .with_context(format_args!(
                "failed to open iceberg staging output {staged_location}"
            ))?;
        let mut writer = match metadata.format_version() {
            IcebergSpecFormatVersion::V1 => IcebergSpecManifestListWriter::v1(
                output,
                snapshot.snapshot_id(),
                snapshot.parent_snapshot_id(),
            ),
            IcebergSpecFormatVersion::V2 => IcebergSpecManifestListWriter::v2(
                output,
                snapshot.snapshot_id(),
                snapshot.parent_snapshot_id(),
                snapshot.sequence_number(),
            ),
        };
        writer
            .add_manifests(std::iter::once(manifest_file))
            .with_context(format_args!(
                "failed to stage iceberg manifest list for snapshot {} at {}",
                snapshot.snapshot_id(),
                snapshot.manifest_list(),
            ))?;
        writer.close().await.with_context(format_args!(
            "failed to finalize iceberg manifest list for snapshot {} at {}",
            snapshot.snapshot_id(),
            snapshot.manifest_list(),
        ))?;
        read_staged_iceberg_bytes(&file_io, &staged_location).await
    }

    fn iceberg_memory_file_io(&mut self) -> Result<iceberg::io::FileIO> {
        IcebergFileIOBuilder::new("memory")
            .build()
            .with_context("failed to build in-memory iceberg file io for avro staging")
    }
}

impl IcebergColumnBatch {
    fn fresh_publish_batches_with(&self, rest: &[Self]) -> Result<Vec<Self>> {
        let fresh_first = self.with_fresh_field_ids()?;
        let mut fresh_batches = Vec::with_capacity(rest.len() + 1);
        fresh_batches.push(fresh_first.clone());
        fresh_first.append_compatible_fresh_batches(rest, &mut fresh_batches)?;
        Ok(fresh_batches)
    }

    fn append_compatible_fresh_batches(
        &self,
        rest: &[Self],
        fresh_batches: &mut Vec<Self>,
    ) -> Result<()> {
        for batch in rest {
            let fresh_batch = batch.with_fresh_field_ids()?;
            self.validate_same_publish_table(&fresh_batch)?;
            self.validate_same_publish_schema(&fresh_batch)?;
            fresh_batches.push(fresh_batch);
        }
        Ok(())
    }

    fn validate_same_publish_table(&self, actual: &Self) -> Result<()> {
        if actual.database_name != self.database_name || actual.table_name != self.table_name {
            return Err(ErrorKind::IncompatibleIcebergBatches {
                reason: format_args!(
                    "expected {}.{}, got {}.{}",
                    self.database_name, self.table_name, actual.database_name, actual.table_name,
                )
                .to_string(),
            }
            .into());
        }
        Ok(())
    }

    fn validate_same_publish_schema(&self, actual: &Self) -> Result<()> {
        let expected_fields = self.columns.iter().map(|column| &column.field);
        let actual_fields = actual.columns.iter().map(|column| &column.field);
        if !actual_fields.eq(expected_fields) {
            return Err(ErrorKind::IncompatibleIcebergBatches {
                reason: format_args!(
                    "schemas differ for {}.{}",
                    self.database_name, self.table_name,
                )
                .to_string(),
            }
            .into());
        }
        Ok(())
    }
}

/// Verified object-store location used by Iceberg metadata and DFS writes.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct ObjectLocation {
    bucket: String,
    storage_schema: String,
    segments: Vec<String>,
}

impl ObjectLocation {
    pub(crate) const S3_STORAGE_SCHEMA: &'static str = "s3";

    pub(crate) fn from_s3_key(bucket: impl Into<String>, key: impl Into<String>) -> Result<Self> {
        let key = key.into();
        let segments = key.split('/').map(str::to_owned).collect::<Vec<_>>();
        Self::from_s3_segments(bucket, segments, &key)
    }

    fn from_s3_segments(
        bucket: impl Into<String>,
        segments: Vec<String>,
        source: &str,
    ) -> Result<Self> {
        let bucket = bucket.into();
        Self::validate_s3_bucket(&bucket)?;
        if segments.is_empty() || segments.iter().any(|segment| segment.is_empty()) {
            return Err(ErrorKind::InvalidIcebergObjectLocation {
                location: source.to_owned(),
                reason: "object key must be normalized".to_string(),
            }
            .into());
        }

        Ok(Self {
            bucket,
            storage_schema: Self::S3_STORAGE_SCHEMA.to_owned(),
            segments,
        })
    }

    pub(crate) fn from_location(location: &str) -> Result<Self> {
        let url = Url::parse(location).with_context(format_args!(
            "failed to parse iceberg object location {location}"
        ))?;
        Self::validate_no_unsupported_location_parts(&url, location)?;
        Self::validate_s3_location_scheme(&url, location)?;

        let bucket = url
            .host_str()
            .ok_or_else(|| ErrorKind::InvalidIcebergObjectLocation {
                location: location.to_owned(),
                reason: "missing bucket".to_string(),
            })?;
        let segments = url
            .path_segments()
            .ok_or_else(|| ErrorKind::InvalidIcebergObjectLocation {
                location: location.to_owned(),
                reason: "missing object key".to_string(),
            })?
            .map(str::to_owned)
            .collect::<Vec<_>>();
        Self::from_s3_segments(bucket, segments, location)
    }

    pub(crate) fn from_location_for_s3_bucket(
        bucket: impl AsRef<str>,
        location: &str,
    ) -> Result<Self> {
        let bucket = bucket.as_ref();
        let object_location = Self::from_location(location)?;
        object_location.validate_bucket(bucket, location)?;
        Ok(object_location)
    }

    fn validate_s3_bucket(bucket: &str) -> Result<()> {
        if bucket.is_empty() {
            return Err(ErrorKind::EmptyIcebergValue {
                name: "iceberg object location bucket",
            }
            .into());
        }

        let base_url = Url::parse(&format!("{}://{bucket}/", Self::S3_STORAGE_SCHEMA))
            .with_context(format_args!(
                "failed to build iceberg object location for bucket {bucket}"
            ))?;
        if base_url.host_str() != Some(bucket) || base_url.path() != "/" {
            return Err(ErrorKind::InvalidIcebergObjectLocation {
                location: bucket.to_owned(),
                reason: "invalid bucket".to_string(),
            }
            .into());
        }
        Ok(())
    }

    fn validate_no_unsupported_location_parts(url: &Url, location: &str) -> Result<()> {
        if !url.username().is_empty()
            || url.password().is_some()
            || url.port().is_some()
            || url.query().is_some()
            || url.fragment().is_some()
        {
            return Err(ErrorKind::InvalidIcebergObjectLocation {
                location: location.to_owned(),
                reason: "unsupported URI parts".to_string(),
            }
            .into());
        }
        Ok(())
    }

    fn validate_s3_location_scheme(url: &Url, location: &str) -> Result<()> {
        if url.scheme() != Self::S3_STORAGE_SCHEMA {
            return Err(ErrorKind::InvalidIcebergObjectLocation {
                location: location.to_owned(),
                reason: format_args!("unsupported object storage schema {}", url.scheme())
                    .to_string(),
            }
            .into());
        }
        Ok(())
    }

    fn validate_bucket(&self, bucket: &str, location: &str) -> Result<()> {
        if self.bucket != bucket {
            return Err(ErrorKind::InvalidIcebergObjectLocation {
                location: location.to_owned(),
                reason: format_args!("not under {}://{bucket}", Self::S3_STORAGE_SCHEMA)
                    .to_string(),
            }
            .into());
        }
        Ok(())
    }

    pub(crate) fn key(&self) -> String {
        self.segments.join("/")
    }

    pub(crate) fn location(&self) -> String {
        let mut url = Url::parse(&format!("{}://{}/", self.storage_schema, self.bucket))
            .expect("verified object location must have a valid storage root");
        {
            let mut segments = url
                .path_segments_mut()
                .expect("verified object location must be hierarchical");
            segments.clear();
            for segment in &self.segments {
                segments.push(segment);
            }
        }
        url.to_string()
    }

    fn child(&self, child_dir: &str, file_name: &str) -> Self {
        let mut segments = self.segments.clone();
        segments.push(child_dir.to_owned());
        segments.push(file_name.to_owned());
        Self {
            bucket: self.bucket.clone(),
            storage_schema: self.storage_schema.clone(),
            segments,
        }
    }
}

struct IcebergTableLocation {
    table_location: ObjectLocation,
}

impl IcebergTableLocation {
    fn new(table_location: ObjectLocation) -> Self {
        Self { table_location }
    }

    fn from_location(table_location: &str) -> Result<Self> {
        Ok(Self::new(ObjectLocation::from_location(table_location)?))
    }

    fn initial_data_location_for_batch(
        &self,
        batch_idx: usize,
        batch_count: usize,
    ) -> ObjectLocation {
        let file_name = if batch_count <= 1 {
            format!("00000-{}.parquet", Uuid::new_v4())
        } else {
            format!("00000-{batch_idx:05}-{}.parquet", Uuid::new_v4())
        };
        self.child_location("data", &file_name)
    }

    fn initial_data_location_for_part(&self, part_idx: usize) -> ObjectLocation {
        self.child_location(
            "data",
            &format!("00000-{part_idx:05}-{}.parquet", Uuid::new_v4()),
        )
    }

    fn initial_metadata_location(&self) -> ObjectLocation {
        self.child_location(
            "metadata",
            &format!("00000-{}.metadata.json", Uuid::new_v4()),
        )
    }

    fn initial_manifest_location(&self) -> ObjectLocation {
        self.child_location("metadata", &format!("{}-m0.avro", Uuid::new_v4()))
    }

    fn initial_manifest_list_location(&self, snapshot_id: i64) -> ObjectLocation {
        self.child_location(
            "metadata",
            &format!("snap-{snapshot_id}-1-{}.avro", Uuid::new_v4()),
        )
    }

    fn child_location(&self, child_dir: &str, file_name: &str) -> ObjectLocation {
        self.table_location.child(child_dir, file_name)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use ::parquet::file::reader::{FileReader, SerializedFileReader};
    use engine_traits::GetObjectOptions;
    use futures::executor::block_on;
    use iceberg::spec::{
        DataContentType as IcebergSpecDataContentType, DataFileFormat as IcebergSpecDataFileFormat,
        MAIN_BRANCH as ICEBERG_MAIN_BRANCH, Operation as IcebergSpecOperation,
        PrimitiveType as IcebergSpecPrimitiveType, TableMetadata as IcebergSpecTableMetadata,
        TableMetadataBuilder as IcebergSpecTableMetadataBuilder, Type as IcebergSpecType,
    };
    use kvengine::dfs::Dfs;
    use tidb_query_datatype::codec::Datum;
    use uuid::Uuid;

    use super::*;
    use crate::test_util::*;

    #[test]
    fn publish_max_file_rows_caps_snapshot_chunks() {
        let mut fixture = SnapshotOrdersFixture::with_order_rows(
            &[
                (1, b"alice".as_ref()),
                (2, b"bob".as_ref()),
                (3, b"carol".as_ref()),
            ],
            false,
        );
        fixture
            .ctx
            .set_playground_initial_data_file_row_limit(2)
            .unwrap();

        let facts = fixture.publish_orders_under("warehouse/max-file-rows");
        let published = StoredPublishedIcebergTable::load(fixture.object_dfs.as_ref(), facts);
        let publish_report = fixture.ctx.last_publish_report().unwrap();

        published.assert_manifest_record_counts(&[2, 1]);
        assert_eq!(
            publish_report
                .data_files
                .iter()
                .map(|timing| timing.row_count)
                .collect::<Vec<_>>(),
            vec![2, 1]
        );
    }

    #[test]
    fn iceberg_table_batch_converts_to_official_schema() {
        let batch = IcebergColumnBatch {
            database_name: "Analytics".to_owned(),
            table_name: "Orders".to_owned(),
            columns: vec![
                test_iceberg_column(
                    test_iceberg_field(1, "id", true, IcebergSpecPrimitiveType::Long),
                    vec![],
                ),
                test_iceberg_column(
                    test_iceberg_field(2, "name", false, IcebergSpecPrimitiveType::String),
                    vec![],
                ),
            ],
        };

        let schema = batch.to_iceberg_schema().unwrap();
        let id = schema.field_by_id(1).unwrap();
        let name = schema.field_by_id(2).unwrap();

        assert_eq!(schema.highest_field_id(), 2);
        assert_eq!(id.name, "id");
        assert!(id.required);
        assert_eq!(
            id.field_type.as_ref(),
            &IcebergSpecType::Primitive(IcebergSpecPrimitiveType::Long)
        );
        assert_eq!(name.name, "name");
        assert!(!name.required);
        assert_eq!(
            name.field_type.as_ref(),
            &IcebergSpecType::Primitive(IcebergSpecPrimitiveType::String)
        );
    }

    #[test]
    fn fresh_iceberg_field_ids_match_parquet_and_new_table_metadata() {
        let batch = IcebergColumnBatch {
            database_name: "Analytics".to_owned(),
            table_name: "Orders".to_owned(),
            columns: vec![
                test_iceberg_column(
                    test_iceberg_field(101, "id", true, IcebergSpecPrimitiveType::Long),
                    vec![],
                ),
                test_iceberg_column(
                    test_iceberg_field(205, "name", false, IcebergSpecPrimitiveType::String),
                    vec![],
                ),
            ],
        };
        let table_location = "s3://mock-bucket/warehouse/analytics/orders".to_owned();

        let drifted_metadata = IcebergSpecTableMetadataBuilder::from_table_creation(
            batch
                .to_iceberg_table_creation(table_location.clone())
                .unwrap(),
        )
        .unwrap()
        .build()
        .unwrap()
        .metadata;
        assert!(drifted_metadata.current_schema().field_by_id(101).is_none());

        let fresh = batch.with_fresh_field_ids().unwrap();
        let parquet = fresh.encode_parquet_bytes().unwrap();
        let parquet_reader = SerializedFileReader::new(parquet.bytes.clone()).unwrap();
        let parquet_fields = parquet_reader
            .metadata()
            .file_metadata()
            .schema()
            .get_fields();
        let metadata = IcebergSpecTableMetadataBuilder::from_table_creation(
            fresh
                .to_iceberg_table_creation(table_location.clone())
                .unwrap(),
        )
        .unwrap()
        .build()
        .unwrap()
        .metadata;

        assert_eq!(fresh.columns[0].field.id, 1);
        assert_eq!(fresh.columns[1].field.id, 2);
        assert_eq!(
            parquet_fields[0].get_basic_info().id(),
            fresh.columns[0].field.id
        );
        assert_eq!(
            parquet_fields[1].get_basic_info().id(),
            fresh.columns[1].field.id
        );
        assert_eq!(metadata.current_schema().field_by_id(1).unwrap().name, "id");
        assert_eq!(
            metadata.current_schema().field_by_id(2).unwrap().name,
            "name"
        );
        assert_eq!(metadata.current_schema().highest_field_id(), 2);
        assert_eq!(metadata.location(), table_location.as_str());
    }

    #[test]
    fn build_initial_iceberg_table_metadata_artifact() {
        let batch = IcebergColumnBatch {
            database_name: "Analytics".to_owned(),
            table_name: "Orders".to_owned(),
            columns: vec![
                test_iceberg_column(
                    test_iceberg_field(101, "id", true, IcebergSpecPrimitiveType::Long),
                    vec![Datum::I64(7)],
                ),
                test_iceberg_column(
                    test_iceberg_field(205, "name", false, IcebergSpecPrimitiveType::String),
                    vec![Datum::Bytes(b"alice".to_vec())],
                ),
            ],
        };
        let table_location = "s3://mock-bucket/warehouse/analytics/orders".to_owned();

        let metadata = batch
            .build_initial_table_metadata(table_location.clone())
            .unwrap();
        let json_bytes = serde_json::to_vec(&metadata).unwrap();
        let parsed = serde_json::from_slice::<IcebergSpecTableMetadata>(&json_bytes).unwrap();
        let metadata_json = serde_json::from_slice::<serde_json::Value>(&json_bytes).unwrap();

        assert_eq!(metadata, parsed);
        assert!(metadata.current_schema().field_by_id(101).is_none());
        assert_eq!(metadata.current_schema().field_by_id(1).unwrap().name, "id");
        assert_eq!(
            metadata.current_schema().field_by_id(2).unwrap().name,
            "name"
        );
        assert_eq!(metadata.current_schema().highest_field_id(), 2);
        assert_eq!(metadata.location(), table_location.as_str());
        assert_eq!(metadata_json["format-version"], 2);
        assert_eq!(metadata_json["location"], table_location);
        assert_eq!(metadata_json["last-column-id"], 2);
    }

    #[test]
    fn add_initial_append_snapshot_to_iceberg_table_metadata_artifact() {
        let batch = IcebergColumnBatch {
            database_name: "Analytics".to_owned(),
            table_name: "Orders".to_owned(),
            columns: vec![
                test_iceberg_column(
                    test_iceberg_field(101, "id", true, IcebergSpecPrimitiveType::Long),
                    vec![Datum::I64(7), Datum::I64(8)],
                ),
                test_iceberg_column(
                    test_iceberg_field(205, "name", false, IcebergSpecPrimitiveType::String),
                    vec![Datum::Bytes(b"alice".to_vec()), Datum::Null],
                ),
            ],
        };
        let metadata = batch
            .build_initial_table_metadata("s3://mock-bucket/warehouse/analytics/orders".to_owned())
            .unwrap();
        let descriptor = IcebergDataFileFacts {
            object_key: "warehouse/analytics/orders/data/00000.parquet".to_owned(),
            file_size_bytes: 517,
            row_count: 2,
        }
        .describe_at_location("s3://mock-bucket/warehouse/analytics/orders/data/00000.parquet")
        .unwrap();

        let appended = metadata
            .with_initial_append_snapshot_files(std::slice::from_ref(&descriptor))
            .unwrap();
        let json_bytes = serde_json::to_vec(&appended).unwrap();
        let parsed = serde_json::from_slice::<IcebergSpecTableMetadata>(&json_bytes).unwrap();
        let snapshot = appended.current_snapshot().unwrap();
        let manifest_file_name = snapshot.manifest_list().rsplit('/').next().unwrap();

        assert_eq!(appended, parsed);
        assert_eq!(appended.current_snapshot_id(), Some(snapshot.snapshot_id()));
        assert_eq!(appended.history().len(), 1);
        assert_eq!(
            appended
                .snapshot_for_ref(ICEBERG_MAIN_BRANCH)
                .unwrap()
                .snapshot_id(),
            snapshot.snapshot_id()
        );
        assert_eq!(snapshot.sequence_number(), 1);
        assert_eq!(snapshot.schema_id(), Some(appended.current_schema_id()));
        assert_eq!(snapshot.summary().operation, IcebergSpecOperation::Append);
        assert_eq!(
            snapshot
                .summary()
                .additional_properties
                .get("added-data-files")
                .unwrap(),
            "1"
        );
        assert_eq!(
            snapshot
                .summary()
                .additional_properties
                .get("added-records")
                .unwrap(),
            "2"
        );
        assert_eq!(
            snapshot
                .summary()
                .additional_properties
                .get("added-files-size")
                .unwrap(),
            "517"
        );
        assert!(
            snapshot
                .manifest_list()
                .starts_with("s3://mock-bucket/warehouse/analytics/orders/metadata/snap-")
        );
        assert!(manifest_file_name.starts_with(&format!("snap-{}-1-", snapshot.snapshot_id())));
        assert!(manifest_file_name.ends_with(".avro"));
    }

    #[test]
    fn write_initial_iceberg_table_metadata_for_s3_dfs() {
        let batch = IcebergColumnBatch {
            database_name: "Analytics".to_owned(),
            table_name: "Orders".to_owned(),
            columns: vec![
                test_iceberg_column(
                    test_iceberg_field(101, "id", true, IcebergSpecPrimitiveType::Long),
                    vec![Datum::I64(7)],
                ),
                test_iceberg_column(
                    test_iceberg_field(205, "name", false, IcebergSpecPrimitiveType::String),
                    vec![Datum::Bytes(b"alice".to_vec())],
                ),
            ],
        };
        let metadata = batch
            .build_initial_table_metadata("s3://mock-bucket/warehouse/analytics/orders".to_owned())
            .unwrap();
        let dfs = Arc::new(MockObjectDfs::new());
        let mut ctx = test_io_context(dfs.clone());

        let facts = block_on(ctx.write_initial_metadata(&metadata)).unwrap();
        let stored = block_on(dfs.get_object(
            facts.metadata_file.object_key.clone(),
            facts.metadata_file.object_key.clone(),
            GetObjectOptions::default(),
        ))
        .unwrap();
        let file_name = facts.metadata_file.object_key.rsplit('/').next().unwrap();
        let metadata_uuid = file_name
            .strip_prefix("00000-")
            .unwrap()
            .strip_suffix(".metadata.json")
            .unwrap();

        assert_eq!(
            serde_json::from_slice::<IcebergSpecTableMetadata>(&stored).unwrap(),
            metadata
        );
        assert!(
            facts
                .metadata_file
                .object_key
                .starts_with("warehouse/analytics/orders/metadata/00000-")
        );
        assert!(facts.metadata_file.object_key.ends_with(".metadata.json"));
        Uuid::parse_str(metadata_uuid).unwrap();
        assert_eq!(
            facts.metadata_file.location,
            format!("s3://mock-bucket/{}", facts.metadata_file.object_key)
        );
        assert_eq!(
            facts.metadata_file.file_size_bytes,
            serde_json::to_vec(&metadata).unwrap().len() as u64
        );
    }

    #[test]
    fn write_initial_iceberg_snapshot_manifests_for_s3_dfs() {
        let batch = IcebergColumnBatch {
            database_name: "Analytics".to_owned(),
            table_name: "Orders".to_owned(),
            columns: vec![
                test_iceberg_column(
                    test_iceberg_field(101, "id", true, IcebergSpecPrimitiveType::Long),
                    vec![Datum::I64(7), Datum::I64(8)],
                ),
                test_iceberg_column(
                    test_iceberg_field(205, "name", false, IcebergSpecPrimitiveType::String),
                    vec![Datum::Bytes(b"alice".to_vec()), Datum::Null],
                ),
            ],
        };
        let descriptor = IcebergDataFileFacts {
            object_key: "warehouse/analytics/orders/data/00000.parquet".to_owned(),
            file_size_bytes: 517,
            row_count: 2,
        }
        .describe_at_location("s3://mock-bucket/warehouse/analytics/orders/data/00000.parquet")
        .unwrap();
        let appended = batch
            .build_initial_table_metadata("s3://mock-bucket/warehouse/analytics/orders".to_owned())
            .unwrap()
            .with_initial_append_snapshot_files(std::slice::from_ref(&descriptor))
            .unwrap();
        let dfs = Arc::new(MockObjectDfs::new());
        let mut ctx = test_io_context(dfs.clone());

        let facts = block_on(
            ctx.write_initial_snapshot_manifest_files(&appended, std::slice::from_ref(&descriptor)),
        )
        .unwrap();
        let snapshot = appended.current_snapshot().unwrap();
        let stored = StoredSnapshotManifests::load(dfs.as_ref(), &facts, &appended);

        stored.assert_written_locations(&facts, snapshot);
        stored.assert_single_added_file(&facts, snapshot, &descriptor);
    }

    #[test]
    fn publish_initial_iceberg_table_to_s3_dfs() {
        let batch = IcebergColumnBatch {
            database_name: "Analytics".to_owned(),
            table_name: "Orders".to_owned(),
            columns: vec![
                test_iceberg_column(
                    test_iceberg_field(101, "id", true, IcebergSpecPrimitiveType::Long),
                    vec![Datum::I64(7), Datum::I64(8)],
                ),
                test_iceberg_column(
                    test_iceberg_field(205, "name", false, IcebergSpecPrimitiveType::String),
                    vec![Datum::Bytes(b"alice".to_vec()), Datum::Null],
                ),
            ],
        };
        let dfs = Arc::new(MockObjectDfs::new());
        let mut ctx = test_io_context(dfs.clone());

        let facts = block_on(ctx.publish_initial_table_batches(
            std::slice::from_ref(&batch),
            "warehouse/analytics/orders",
        ))
        .unwrap();
        let published = StoredPublishedIcebergTable::load(dfs.as_ref(), facts);

        published.assert_initial_metadata_file(
            "mock-bucket",
            "warehouse/analytics/orders/metadata/00000-",
        );
        published.assert_schema_uses_fresh_field_ids(2, 101);
        published.assert_single_parquet_file(
            dfs.as_ref(),
            "warehouse/analytics/orders/data/00000-",
            2,
            &[1, 2],
        );
    }

    #[test]
    fn publish_initial_iceberg_table_batches_to_s3_dfs() {
        let batch = IcebergColumnBatch {
            database_name: "Analytics".to_owned(),
            table_name: "Orders".to_owned(),
            columns: vec![
                test_iceberg_column(
                    test_iceberg_field(101, "id", true, IcebergSpecPrimitiveType::Long),
                    vec![Datum::I64(7), Datum::I64(8), Datum::I64(9)],
                ),
                test_iceberg_column(
                    test_iceberg_field(205, "name", false, IcebergSpecPrimitiveType::String),
                    vec![
                        Datum::Bytes(b"alice".to_vec()),
                        Datum::Null,
                        Datum::Bytes(b"carol".to_vec()),
                    ],
                ),
            ],
        };
        let batches = split_iceberg_columnar_batch(&batch, 2);
        let dfs = Arc::new(MockObjectDfs::new());
        let mut ctx = test_io_context(dfs.clone());

        let facts =
            block_on(ctx.publish_initial_table_batches(&batches, "warehouse/analytics/orders"))
                .unwrap();
        let storage_name = dfs.get_storage_name();
        let published = StoredPublishedIcebergTable::load(dfs.as_ref(), facts);

        assert_eq!(published.snapshot_summary_value("added-data-files"), "2");
        assert_eq!(published.snapshot_summary_value("added-records"), "3");
        published.assert_manifest_counts(1, 2);
        published.assert_manifest_record_counts(&[2, 1]);
        published.assert_parquet_object_keys_under(
            &storage_name,
            "warehouse/analytics/orders/data/00000-",
        );
    }

    #[test]
    fn describe_iceberg_data_file_for_s3_dfs() {
        let facts = IcebergDataFileFacts {
            object_key: "tmp/packed to iceberg/analytics/orders.parquet".to_owned(),
            file_size_bytes: 517,
            row_count: 2,
        };
        let dfs = Arc::new(MockObjectDfs::new());
        let ctx = test_io_context(dfs.clone());

        let descriptor = ctx.describe_data_file(&facts).unwrap();

        assert_eq!(
            descriptor.file_path(),
            "s3://mock-bucket/tmp/packed%20to%20iceberg/analytics/orders.parquet"
        );
        assert_eq!(descriptor.file_format(), IcebergSpecDataFileFormat::Parquet);
        assert_eq!(descriptor.file_size_in_bytes(), 517);
        assert_eq!(descriptor.record_count(), 2);
    }

    #[test]
    fn iceberg_data_file_descriptor_converts_to_official_data_file() {
        let data_file = IcebergDataFileFacts {
            object_key: "tmp/packed-to-iceberg/orders.parquet".to_owned(),
            file_size_bytes: 517,
            row_count: 2,
        }
        .describe_at_location("s3://mock-bucket/tmp/packed-to-iceberg/orders.parquet")
        .unwrap();

        assert_eq!(data_file.content_type(), IcebergSpecDataContentType::Data);
        assert_eq!(
            data_file.file_path(),
            "s3://mock-bucket/tmp/packed-to-iceberg/orders.parquet"
        );
        assert_eq!(data_file.file_format(), IcebergSpecDataFileFormat::Parquet);
        assert_eq!(data_file.file_size_in_bytes(), 517);
        assert_eq!(data_file.record_count(), 2);
        assert!(data_file.partition().fields().is_empty());
    }
}
