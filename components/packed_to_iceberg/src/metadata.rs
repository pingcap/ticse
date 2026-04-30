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

#[cfg(test)]
use crate::export::{
    PackedExportByteSplitRange, PackedExportRowKeyKind, byte_split_table_row_key_ranges,
};
use crate::{
    ErrorKind, ExportColumns, ExportRowSchema, IcebergColumnBatch, IcebergDataFileFacts,
    PackedExportRowKeyRange, PackedExportTableSplitPlan, ResolvedExportTable, Result,
    ResultContext,
    context::{PackedExportContext, PackedExportObjectWriter, ScannedExportColumnChunk},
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
    /// Row-key split planning facts when publish used planned key ranges.
    pub row_key_split_plan: Option<PackedExportRowKeySplitPublishReport>,
}

/// Compact planning facts for one row-key-split-backed publish.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PackedExportRowKeySplitPublishReport {
    /// Desired maximum row count for each planned subrange.
    pub target_rows_per_range: u64,
    /// Number of shard-aligned table ranges considered by the planner.
    pub shard_count: usize,
    /// Number of row-key ranges handed to publish scan workers.
    pub range_count: usize,
    /// Total visible rows counted while planning.
    pub row_count: u64,
    /// Time spent deriving safe row-key ranges before data-file scanning.
    pub elapsed: Duration,
}

impl PackedExportRowKeySplitPublishReport {
    fn from_plan(plan: &PackedExportTableSplitPlan, elapsed: Duration) -> Self {
        Self {
            target_rows_per_range: plan.target_rows_per_range,
            shard_count: plan.shard_count,
            range_count: plan.ranges.len(),
            row_count: plan.row_count,
            elapsed,
        }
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

/// Callback shape for observing each completed streamed Parquet data file.
pub type PackedExportProgressObserver = dyn Fn(&PackedExportDataFileTiming) + Send + Sync + 'static;

fn export_columns_are_empty(columns: &ExportColumns) -> bool {
    columns.is_empty()
}

struct ScannedInitialDataBatch {
    batch: IcebergColumnBatch,
    next_start: Option<Vec<u8>>,
    row_count: u64,
    scan_decode_elapsed: Duration,
}

struct InitialDataFilePartTiming {
    part_idx: usize,
    shard_idx: usize,
    row_count: u64,
    scan_decode_elapsed: Duration,
    parquet_encode_elapsed: Duration,
    dfs_write_elapsed: Duration,
}

impl InitialDataFilePartTiming {
    fn into_public_timing(self, parquet_bytes: u64) -> PackedExportDataFileTiming {
        PackedExportDataFileTiming {
            part_index: self.part_idx,
            shard_index: self.shard_idx,
            row_count: self.row_count,
            parquet_bytes,
            scan_decode_elapsed: self.scan_decode_elapsed,
            parquet_encode_elapsed: self.parquet_encode_elapsed,
            dfs_write_elapsed: self.dfs_write_elapsed,
        }
    }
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

struct InitialDataFileScanTasks {
    tasks: Vec<InitialShardScanTask>,
    row_key_split_plan: Option<PackedExportRowKeySplitPublishReport>,
}

#[derive(Clone, Copy)]
enum InitialDataFileScanTaskSource<'a> {
    ContextIntent,
    SuppliedRowKeySplitPlan(&'a PackedExportTableSplitPlan),
    #[cfg(test)]
    ByteSplitRanges {
        ranges_per_shard: usize,
    },
}

struct InitialShardScanRange<'a> {
    idx: usize,
    range: &'a TableRowKeyRange,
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

fn initial_scan_tasks_from_split_plan(
    plan: PackedExportTableSplitPlan,
) -> Vec<InitialShardScanTask> {
    let ranges = plan
        .ranges
        .into_iter()
        .map(|range| {
            (
                range.shard_index,
                TableRowKeyRange::from_bounds(range.start_key, range.end_key),
            )
        })
        .collect::<Vec<_>>();
    initial_scan_tasks_from_shard_ranges(plan.shard_count, ranges)
}

#[cfg(test)]
fn initial_scan_tasks_from_byte_split_ranges(
    shard_count: usize,
    ranges: Vec<PackedExportByteSplitRange>,
) -> Vec<InitialShardScanTask> {
    let ranges = ranges
        .into_iter()
        .map(|range| {
            (
                range.shard_index,
                TableRowKeyRange::from_bounds(range.start_key, range.end_key),
            )
        })
        .collect::<Vec<_>>();
    initial_scan_tasks_from_shard_ranges(shard_count, ranges)
}

fn initial_scan_tasks_from_shard_ranges(
    shard_count: usize,
    ranges: Vec<(usize, TableRowKeyRange)>,
) -> Vec<InitialShardScanTask> {
    let mut ranges_by_shard = (0..shard_count).map(|_| Vec::new()).collect::<Vec<_>>();
    for (shard_index, range) in ranges {
        ranges_by_shard[shard_index].push(InitialShardScanTask {
            shard_idx: shard_index,
            range,
        });
    }
    // Feed the dynamic scan queue in shard rounds: workers start on different
    // shards, then any worker that finishes early can take the next range.
    interleave_initial_scan_tasks_by_shard(ranges_by_shard)
}

fn interleave_initial_scan_tasks_by_shard(
    ranges_by_shard: Vec<Vec<InitialShardScanTask>>,
) -> Vec<InitialShardScanTask> {
    let task_count = ranges_by_shard.iter().map(Vec::len).sum();
    let mut shard_iters = ranges_by_shard
        .into_iter()
        .map(Vec::into_iter)
        .collect::<Vec<_>>();
    let mut tasks = Vec::with_capacity(task_count);
    loop {
        let task_count_before_round = tasks.len();
        for shard in &mut shard_iters {
            if let Some(task) = shard.next() {
                tasks.push(task);
            }
        }
        if tasks.len() == task_count_before_round {
            return tasks;
        }
    }
}

fn validate_supplied_row_key_split_plan(
    table: &ResolvedExportTable,
    plan: &PackedExportTableSplitPlan,
    shard_ranges: &[TableRowKeyRange],
) -> Result<()> {
    validate_supplied_row_key_split_plan_header(table, plan, shard_ranges)?;
    let mut ranges_by_shard = (0..shard_ranges.len())
        .map(|_| Vec::new())
        .collect::<Vec<_>>();
    for range in &plan.ranges {
        validate_supplied_row_key_split_range(range, shard_ranges)?;
        ranges_by_shard[range.shard_index].push(range);
    }
    if plan.row_count > 0 {
        validate_supplied_row_key_split_shard_coverage(&ranges_by_shard)?;
    }
    for (shard_index, ranges) in ranges_by_shard.iter().enumerate() {
        validate_supplied_row_key_split_shard_chain(
            shard_index,
            ranges,
            &shard_ranges[shard_index],
        )?;
    }
    Ok(())
}

fn validate_supplied_row_key_split_plan_header(
    table: &ResolvedExportTable,
    plan: &PackedExportTableSplitPlan,
    shard_ranges: &[TableRowKeyRange],
) -> Result<()> {
    if !plan
        .database_name
        .eq_ignore_ascii_case(&table.database_name)
        || !plan
            .table_name
            .eq_ignore_ascii_case(&table.table_info.name.o)
    {
        return Err(invalid_supplied_row_key_split_plan(format_args!(
            "plan is for {}.{}, not {}.{}",
            plan.database_name, plan.table_name, table.database_name, table.table_info.name.o
        )));
    }
    if plan.shard_count != shard_ranges.len() {
        return Err(invalid_supplied_row_key_split_plan(format_args!(
            "plan shard_count {} does not match current shard_count {}",
            plan.shard_count,
            shard_ranges.len()
        )));
    }
    if plan.target_rows_per_range == 0 {
        return Err(invalid_supplied_row_key_split_plan(format_args!(
            "target_rows_per_range must be positive"
        )));
    }
    validate_supplied_row_key_split_row_count(plan)
}

fn validate_supplied_row_key_split_row_count(plan: &PackedExportTableSplitPlan) -> Result<()> {
    let mut row_count = 0u64;
    for range in &plan.ranges {
        row_count = row_count.checked_add(range.row_count).ok_or_else(|| {
            invalid_supplied_row_key_split_plan(format_args!("row_count overflow"))
        })?;
    }
    if row_count != plan.row_count {
        return Err(invalid_supplied_row_key_split_plan(format_args!(
            "range row_count sum {} does not match plan row_count {}",
            row_count, plan.row_count
        )));
    }
    Ok(())
}

fn validate_supplied_row_key_split_range(
    range: &PackedExportRowKeyRange,
    shard_ranges: &[TableRowKeyRange],
) -> Result<()> {
    let Some(shard_range) = shard_ranges.get(range.shard_index) else {
        return Err(invalid_supplied_row_key_split_plan(format_args!(
            "range references missing shard {}",
            range.shard_index
        )));
    };
    if range.start_key.as_slice() >= range.end_key.as_slice() {
        return Err(invalid_supplied_row_key_split_plan(format_args!(
            "shard {} split {} has an empty or reversed key range",
            range.shard_index, range.split_index
        )));
    }
    if range.start_key.as_slice() < shard_range.start()
        || range.end_key.as_slice() > shard_range.end()
    {
        return Err(invalid_supplied_row_key_split_plan(format_args!(
            "shard {} split {} is outside the current table shard bounds",
            range.shard_index, range.split_index
        )));
    }
    Ok(())
}

fn validate_supplied_row_key_split_shard_coverage(
    ranges_by_shard: &[Vec<&PackedExportRowKeyRange>],
) -> Result<()> {
    if let Some(shard_index) = ranges_by_shard.iter().position(Vec::is_empty) {
        return Err(invalid_supplied_row_key_split_plan(format_args!(
            "non-empty plan does not cover shard {}",
            shard_index
        )));
    }
    Ok(())
}

fn validate_supplied_row_key_split_shard_chain(
    shard_index: usize,
    ranges: &[&PackedExportRowKeyRange],
    shard_range: &TableRowKeyRange,
) -> Result<()> {
    let Some(first) = ranges.first() else {
        return Ok(());
    };
    if first.start_key.as_slice() != shard_range.start() {
        return Err(invalid_supplied_row_key_split_plan(format_args!(
            "shard {} first split does not start at the current shard bound",
            shard_index
        )));
    }
    for (expected_split_index, range) in ranges.iter().enumerate() {
        if range.split_index != expected_split_index {
            return Err(invalid_supplied_row_key_split_plan(format_args!(
                "shard {} split index {} should be {}",
                shard_index, range.split_index, expected_split_index
            )));
        }
    }
    for pair in ranges.windows(2) {
        if pair[0].end_key.as_slice() != pair[1].start_key.as_slice() {
            return Err(invalid_supplied_row_key_split_plan(format_args!(
                "shard {} split ranges do not form a contiguous chain",
                shard_index
            )));
        }
    }
    if ranges.last().unwrap().end_key.as_slice() != shard_range.end() {
        return Err(invalid_supplied_row_key_split_plan(format_args!(
            "shard {} last split does not end at the current shard bound",
            shard_index
        )));
    }
    Ok(())
}

fn invalid_supplied_row_key_split_plan(reason: std::fmt::Arguments<'_>) -> crate::Error {
    ErrorKind::RawMessage(format_args!("invalid supplied row-key split plan: {reason}").to_string())
        .into()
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
        InitialDataFilePartTiming {
            part_idx,
            shard_idx,
            row_count: scanned.row_count,
            scan_decode_elapsed: scanned.scan_decode_elapsed,
            parquet_encode_elapsed,
            dfs_write_elapsed,
        },
        parquet_facts,
        data_location,
    )
}

fn build_initial_data_file_part_result(
    timing: InitialDataFilePartTiming,
    parquet_facts: IcebergDataFileFacts,
    data_location: ObjectLocation,
) -> Result<InitialDataFilePartResult> {
    let part_idx = timing.part_idx;
    let timing = timing.into_public_timing(parquet_facts.file_size_bytes);
    Ok(InitialDataFilePartResult {
        part_idx,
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
        timing_report: PackedExportPublishReport {
            data_files,
            ..Default::default()
        },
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

fn build_scanned_initial_data_batch(
    table: &ResolvedExportTable,
    schema_batch: &IcebergColumnBatch,
    chunk: ScannedExportColumnChunk,
    scan_decode_elapsed: Duration,
) -> Result<Option<ScannedInitialDataBatch>> {
    let mut scanned = build_scanned_initial_data_batch_from_columns(
        table,
        schema_batch,
        chunk.columns,
        scan_decode_elapsed,
    )?;
    if let Some(scanned) = &mut scanned {
        scanned.next_start = chunk.next_start;
    }
    Ok(scanned)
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
        next_start: None,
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
        self.publish_initial_table_by_shard_from_scan_source(
            table,
            table_object_key,
            InitialDataFileScanTaskSource::ContextIntent,
        )
        .await
    }

    pub(crate) async fn publish_initial_table_by_shard_with_row_key_split_plan(
        &mut self,
        table: &ResolvedExportTable,
        table_object_key: String,
        plan: &PackedExportTableSplitPlan,
    ) -> Result<IcebergMetadataFileFacts> {
        self.publish_initial_table_by_shard_from_scan_source(
            table,
            table_object_key,
            InitialDataFileScanTaskSource::SuppliedRowKeySplitPlan(plan),
        )
        .await
    }

    #[cfg(test)]
    pub(crate) async fn publish_initial_table_under_with_byte_splits_for_playground(
        &mut self,
        table: &ResolvedExportTable,
        warehouse_root_object_key: impl AsRef<str>,
        ranges_per_shard: usize,
    ) -> Result<IcebergMetadataFileFacts> {
        self.publish_initial_table_by_shard_from_scan_source(
            table,
            table.table_object_key_under(warehouse_root_object_key)?,
            InitialDataFileScanTaskSource::ByteSplitRanges { ranges_per_shard },
        )
        .await
    }

    async fn publish_initial_table_by_shard_from_scan_source(
        &mut self,
        table: &ResolvedExportTable,
        table_object_key: String,
        scan_task_source: InitialDataFileScanTaskSource<'_>,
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
            .write_initial_shard_data_file_descriptors(
                table,
                &table_root,
                &schema_batch,
                scan_task_source,
            )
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
        scan_task_source: InitialDataFileScanTaskSource<'_>,
    ) -> Result<InitialDataFileDescriptors> {
        if tokio::runtime::Handle::try_current().is_ok() {
            self.write_initial_shard_data_file_descriptors_parallel(
                table,
                table_root,
                schema_batch,
                scan_task_source,
            )
            .await
        } else {
            self.write_initial_shard_data_file_descriptors_sequential(
                table,
                table_root,
                schema_batch,
                scan_task_source,
            )
            .await
        }
    }

    async fn write_initial_shard_data_file_descriptors_parallel(
        &mut self,
        table: &ResolvedExportTable,
        table_root: &IcebergTableLocation,
        schema_batch: &IcebergColumnBatch,
        scan_task_source: InitialDataFileScanTaskSource<'_>,
    ) -> Result<InitialDataFileDescriptors> {
        let InitialDataFileScanTasks {
            tasks,
            row_key_split_plan,
        } = self
            .initial_data_file_scan_tasks(table, scan_task_source)
            .await?;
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
        published.timing_report.row_key_split_plan = row_key_split_plan;
        if published.descriptors.is_empty() {
            published.descriptors.push(
                self.write_initial_batch_data_file(table_root, 0, 1, schema_batch)
                    .await?,
            );
        }
        Ok(published)
    }

    async fn write_initial_shard_data_file_descriptors_sequential(
        &mut self,
        table: &ResolvedExportTable,
        table_root: &IcebergTableLocation,
        schema_batch: &IcebergColumnBatch,
        scan_task_source: InitialDataFileScanTaskSource<'_>,
    ) -> Result<InitialDataFileDescriptors> {
        let InitialDataFileScanTasks {
            tasks,
            row_key_split_plan,
        } = self
            .initial_data_file_scan_tasks(table, scan_task_source)
            .await?;
        let mut results = Vec::with_capacity(tasks.len().max(1));
        let mut part_idx = 0;
        for task in &tasks {
            self.write_initial_shard_range_data_files(
                table,
                table_root,
                schema_batch,
                InitialShardScanRange {
                    idx: task.shard_idx,
                    range: &task.range,
                },
                &mut part_idx,
                &mut results,
            )
            .await?;
        }
        let mut published = initial_data_file_descriptors_from_results(results);
        published.timing_report.row_key_split_plan = row_key_split_plan;
        if published.descriptors.is_empty() {
            published.descriptors.push(
                self.write_initial_batch_data_file(table_root, 0, 1, schema_batch)
                    .await?,
            );
        }
        Ok(published)
    }

    async fn initial_data_file_scan_tasks(
        &mut self,
        table: &ResolvedExportTable,
        scan_task_source: InitialDataFileScanTaskSource<'_>,
    ) -> Result<InitialDataFileScanTasks> {
        match scan_task_source {
            InitialDataFileScanTaskSource::ContextIntent => {
                self.initial_data_file_scan_tasks_from_context_intent(table)
                    .await
            }
            InitialDataFileScanTaskSource::SuppliedRowKeySplitPlan(plan) => {
                self.initial_data_file_scan_tasks_from_supplied_split_plan(table, plan)
            }
            #[cfg(test)]
            InitialDataFileScanTaskSource::ByteSplitRanges { ranges_per_shard } => {
                self.initial_data_file_scan_tasks_from_byte_split_ranges(table, ranges_per_shard)
            }
        }
    }

    async fn initial_data_file_scan_tasks_from_context_intent(
        &mut self,
        table: &ResolvedExportTable,
    ) -> Result<InitialDataFileScanTasks> {
        if let Some(target_rows) = self.publish_row_key_split_target_rows() {
            let started = Instant::now();
            let plan = self.plan_table_row_key_splits(table, target_rows).await?;
            let row_key_split_plan = Some(PackedExportRowKeySplitPublishReport::from_plan(
                &plan,
                started.elapsed(),
            ));
            let tasks = initial_scan_tasks_from_split_plan(plan);
            return Ok(InitialDataFileScanTasks {
                tasks,
                row_key_split_plan,
            });
        }
        self.initial_data_file_scan_tasks_from_shards(table)
    }

    fn initial_data_file_scan_tasks_from_supplied_split_plan(
        &self,
        table: &ResolvedExportTable,
        plan: &PackedExportTableSplitPlan,
    ) -> Result<InitialDataFileScanTasks> {
        let table_range = TableRowKeyRange::new(self.keyspace_id(), table.table_info.id);
        let shard_ranges = self.shard_scan_ranges(&table_range);
        validate_supplied_row_key_split_plan(table, plan, &shard_ranges)?;
        let row_key_split_plan = Some(PackedExportRowKeySplitPublishReport::from_plan(
            plan,
            Duration::ZERO,
        ));
        let tasks = initial_scan_tasks_from_split_plan(plan.clone());
        Ok(InitialDataFileScanTasks {
            tasks,
            row_key_split_plan,
        })
    }

    #[cfg(test)]
    fn initial_data_file_scan_tasks_from_byte_split_ranges(
        &self,
        table: &ResolvedExportTable,
        ranges_per_shard: usize,
    ) -> Result<InitialDataFileScanTasks> {
        let table_range = TableRowKeyRange::new(self.keyspace_id(), table.table_info.id);
        let shard_ranges = self.shard_scan_ranges(&table_range);
        let split_ranges = byte_split_table_row_key_ranges(
            &table_range,
            &shard_ranges,
            ranges_per_shard,
            PackedExportRowKeyKind::from_table_info(&table.table_info),
        )?;
        let tasks = initial_scan_tasks_from_byte_split_ranges(shard_ranges.len(), split_ranges);
        Ok(InitialDataFileScanTasks {
            tasks,
            row_key_split_plan: None,
        })
    }

    fn initial_data_file_scan_tasks_from_shards(
        &self,
        table: &ResolvedExportTable,
    ) -> Result<InitialDataFileScanTasks> {
        let range = TableRowKeyRange::new(self.keyspace_id(), table.table_info.id);
        let tasks = self
            .shard_scan_ranges(&range)
            .into_iter()
            .enumerate()
            .map(|(shard_idx, range)| InitialShardScanTask { shard_idx, range })
            .collect();
        Ok(InitialDataFileScanTasks {
            tasks,
            row_key_split_plan: None,
        })
    }

    async fn write_initial_shard_range_data_files(
        &mut self,
        table: &ResolvedExportTable,
        table_root: &IcebergTableLocation,
        schema_batch: &IcebergColumnBatch,
        shard: InitialShardScanRange<'_>,
        part_idx: &mut usize,
        results: &mut Vec<InitialDataFilePartResult>,
    ) -> Result<()> {
        let mut next_start = Some(shard.range.start().to_vec());
        while let Some(start) = next_start {
            let range = TableRowKeyRange::from_bounds(start, shard.range.end().to_vec());
            let Some(mut scanned) = self
                .scan_next_initial_data_batch(table, schema_batch, &range)
                .await?
            else {
                break;
            };
            let next = scanned.next_start.take();
            let result = self
                .write_initial_data_file_part(table_root, *part_idx, shard.idx, scanned)
                .await?;
            self.observe_publish_data_file(&result.timing);
            results.push(result);
            *part_idx += 1;
            next_start = next;
        }
        Ok(())
    }

    async fn scan_next_initial_data_batch(
        &mut self,
        table: &ResolvedExportTable,
        schema_batch: &IcebergColumnBatch,
        range: &TableRowKeyRange,
    ) -> Result<Option<ScannedInitialDataBatch>> {
        let scan_started = Instant::now();
        let chunk = self
            .scan_table_column_chunk_in_range(table, range, self.initial_data_file_row_limit())
            .await?;
        build_scanned_initial_data_batch(table, schema_batch, chunk, scan_started.elapsed())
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

    async fn write_initial_data_file_part(
        &mut self,
        table_root: &IcebergTableLocation,
        part_idx: usize,
        shard_idx: usize,
        scanned: ScannedInitialDataBatch,
    ) -> Result<InitialDataFilePartResult> {
        let data_location = table_root.initial_data_location_for_part(part_idx);
        let encode_started = Instant::now();
        let parquet = scanned.batch.encode_parquet_bytes()?;
        let parquet_encode_elapsed = encode_started.elapsed();
        let write_started = Instant::now();
        let parquet_facts = self
            .write_parquet_object(&parquet, data_location.key())
            .await?;
        let dfs_write_elapsed = write_started.elapsed();
        build_initial_data_file_part_result(
            InitialDataFilePartTiming {
                part_idx,
                shard_idx,
                row_count: scanned.row_count,
                scan_decode_elapsed: scanned.scan_decode_elapsed,
                parquet_encode_elapsed,
                dfs_write_elapsed,
            },
            parquet_facts,
            data_location,
        )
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
