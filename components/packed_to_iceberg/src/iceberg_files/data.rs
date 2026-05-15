// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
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
use tidb_query_datatype::codec::Datum;
use tokio::sync::mpsc;

use super::metadata::{IcebergTableLocation, ObjectLocation};
use crate::{
    ErrorKind, ExportColumns, IcebergColumnBatch, IcebergDataFileFacts, ResolvedExportTable,
    Result, ResultContext, TiDbSchema,
    context::{PackedExportIo, PackedExportMemoryConfig},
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

pub(crate) const DATA_FILE_DECODE_BATCH_ROWS: usize = 8192;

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

fn export_columns_are_empty(columns: &ExportColumns) -> bool {
    columns.is_empty()
}

pub(super) struct ScannedDataBatch {
    batch: IcebergColumnBatch,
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
    table: Arc<ResolvedExportTable>,
    schema_batch: Arc<IcebergColumnBatch>,
    row_schema: TiDbSchema,
    shard_idx: usize,
    shard_id: u64,
    shard_data_sequence: u64,
    sender: mpsc::UnboundedSender<Result<ScannedShardBatch>>,
    columns: ExportColumns,
    memory_budget: DataFileMemoryBudget,
    snap_memory: Option<DataFileMemoryReservation>,
}

impl ShardScanStream {
    async fn scan_range(
        mut self,
        read_ts: txn_types::TimeStamp,
        snapshot_range: Option<crate::snapshot_reader::PackedSnapshotRange>,
    ) -> Result<bool> {
        let scan_started = Instant::now();
        if let Some(snapshot_range) = snapshot_range {
            let crate::snapshot_reader::PackedSnapshotRange { snap, start, end } = snapshot_range;
            let row_schema = self.row_schema.clone();
            let mut visitor = ShardScanBatchVisitor { stream: &mut self };
            row_schema
                .visit_snapshot_range_decoded_batches(read_ts, snap, &start, &end, &mut visitor)
                .await?;
        }
        drop(self.snap_memory.take());
        self.finish(scan_started.elapsed()).await
    }

    async fn finish(self, scan_decode_elapsed: Duration) -> Result<bool> {
        let Self {
            table,
            schema_batch,
            row_schema: _,
            shard_idx,
            shard_id,
            shard_data_sequence,
            sender,
            columns,
            memory_budget,
            snap_memory: _,
        } = self;

        if columns.is_empty() {
            return Ok(true);
        }
        let scanned = build_scanned_data_batch_from_columns(
            table.as_ref(),
            schema_batch.as_ref(),
            columns,
            scan_decode_elapsed,
            &memory_budget,
        )?
        .expect("shard scan must not publish an empty shard batch");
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

    async fn visit_decoded_column_batch(&mut self, batch: ExportColumns) -> Result<bool> {
        self.stream.columns.append_decoded_batch(batch)?;
        Ok(true)
    }
}

fn send_scan_batch(
    sender: &mpsc::UnboundedSender<Result<ScannedShardBatch>>,
    batch: Result<ScannedShardBatch>,
) -> bool {
    sender.send(batch).is_ok()
}

fn new_data_file_columns(row_schema: &TiDbSchema) -> ExportColumns {
    ExportColumns::from_schema_with_capacity(row_schema, DATA_FILE_DECODE_BATCH_ROWS)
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
        add_saturating(&self.inner.in_use_bytes, bytes);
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
        sub_saturating(&self.inner.in_use_bytes, bytes);
    }
}

impl Drop for DataFileMemoryReservation {
    fn drop(&mut self) {
        self.budget.release(self.bytes);
    }
}

fn add_saturating(value: &AtomicUsize, bytes: usize) {
    let _ = value.fetch_update(Ordering::Relaxed, Ordering::Relaxed, |current| {
        Some(current.saturating_add(bytes))
    });
}

fn sub_saturating(value: &AtomicUsize, bytes: usize) {
    let _ = value.fetch_update(Ordering::Relaxed, Ordering::Relaxed, |current| {
        Some(current.saturating_sub(bytes))
    });
}

fn estimated_shard_memory_bytes(meta: &ShardMeta) -> usize {
    meta.all_files()
        .values()
        .filter(|file| file.is_sst_file())
        .map(|file| file.l0_size as usize)
        .fold(0usize, usize::saturating_add)
}

fn iceberg_batch_datum_data_size(batch: &IcebergColumnBatch) -> usize {
    batch
        .columns
        .iter()
        .flat_map(|column| &column.values)
        .map(datum_data_size)
        .fold(0usize, usize::saturating_add)
}

fn datum_data_size(datum: &Datum) -> usize {
    match datum {
        Datum::Null | Datum::Min | Datum::Max => 1,
        Datum::I64(_) | Datum::U64(_) | Datum::F64(_) | Datum::Dur(_) => 8,
        Datum::Bytes(bytes) => bytes.len(),
        Datum::Dec(decimal) => std::mem::size_of_val(decimal),
        Datum::Time(time) => std::mem::size_of_val(time),
        Datum::Json(json) => std::mem::size_of_val(json),
        Datum::VectorFloat32(vector) => std::mem::size_of_val(vector),
        Datum::Enum(value) => value.name().len() + 8,
        Datum::Set(value) => std::mem::size_of_val(value),
    }
}

fn build_scanned_data_batch_from_columns(
    table: &ResolvedExportTable,
    schema_batch: &IcebergColumnBatch,
    columns: ExportColumns,
    scan_decode_elapsed: Duration,
    memory_budget: &DataFileMemoryBudget,
) -> Result<Option<ScannedDataBatch>> {
    if export_columns_are_empty(&columns) {
        return Ok(None);
    }
    let batch = table
        .build_iceberg_table_batch(columns)?
        .into_fresh_field_ids()?;
    let row_count = u64::try_from(batch.row_count()).with_context(format_args!(
        "failed to report row count for {}.{} data file shard batch",
        batch.database_name, batch.table_name
    ))?;
    schema_batch.validate_same_publish_table(&batch)?;
    schema_batch.validate_same_publish_schema(&batch)?;
    let memory = memory_budget.reserve(iceberg_batch_datum_data_size(&batch));
    Ok(Some(ScannedDataBatch {
        batch,
        row_count,
        scan_decode_elapsed,
        _memory: memory,
    }))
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
    /// The canonical empty batch used to validate shard scan batches and to
    /// write an empty Parquet file when a table has zero rows.
    ///
    /// Shard scan batches carry real row data. This batch carries only schema
    /// (fresh field ids) and is never expected to contain decoded values.
    canonical_schema_batch: Arc<IcebergColumnBatch>,

    scan: DataFileScanStage,
    write: DataFileWriteStage,
}

impl<'a> DataFilePipeline<'a> {
    pub(super) fn new(
        io: Arc<PackedExportIo>,
        config: DataFilePipelineConfig,
        table: Arc<ResolvedExportTable>,
        table_root: IcebergTableLocation,
        canonical_schema_batch: Arc<IcebergColumnBatch>,
    ) -> Self {
        let write = DataFileWriteStage::new(io.clone(), table_root.clone(), config.cluster_id);
        let scan = DataFileScanStage::new(
            io,
            config.read_ts,
            table.clone(),
            canonical_schema_batch.clone(),
            config.memory_config,
        );
        Self {
            config,
            hook: None,
            table_root,
            canonical_schema_batch,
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
    table: Arc<ResolvedExportTable>,
    canonical_schema_batch: Arc<IcebergColumnBatch>,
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
        table: Arc<ResolvedExportTable>,
        canonical_schema_batch: Arc<IcebergColumnBatch>,
        memory_config: PackedExportMemoryConfig,
    ) -> Self {
        let (sender, receiver) = mpsc::unbounded_channel();
        Self {
            io,
            read_ts,
            table,
            canonical_schema_batch,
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
        let table = self.table.clone();
        let schema_batch = self.canonical_schema_batch.clone();
        let memory_budget = self.memory_budget.clone();
        let snap_memory = memory_budget.reserve(estimated_shard_memory_bytes(&task.meta));
        let row_schema = table.row_schema()?;
        let columns = new_data_file_columns(&row_schema);

        self.join_set.spawn(async move {
            let shard_idx = task.shard_idx;
            let shard_id = task.meta.id;
            let shard_data_sequence = task.meta.data_persisted_log_index();
            let stream = ShardScanStream {
                table,
                schema_batch,
                row_schema,
                shard_idx,
                shard_id,
                shard_data_sequence,
                sender: sender.clone(),
                columns,
                memory_budget,
                snap_memory: Some(snap_memory),
            };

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
    schema_batch: &IcebergColumnBatch,
) -> Result<IcebergSpecDataFile> {
    let parquet = schema_batch.encode_parquet_bytes()?;
    let parquet_facts = io
        .write_parquet_object(&parquet, data_location.key())
        .await?;
    parquet_facts.describe_at_location(data_location.location())
}
