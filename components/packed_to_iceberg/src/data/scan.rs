// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::{collections::VecDeque, sync::Arc};

use api_version::{ApiV2, KvFormat, api_v2::KEYSPACE_PREFIX_LEN};
use async_trait::async_trait;
use kvengine::{ShardMeta, SnapAccess, dfs::FileType, table::columnar::HANDLE_COL_ID};
use kvproto::coprocessor::KeyRange;
use rfstore::store::RegionSnapshot;
use tidb_query_common::{
    execute_stats::{BatchExecType, ExecuteStats},
    storage::Storage,
};
use tidb_query_datatype::{codec::table::decode_record_key_handle_range, expr::EvalConfig};
use tidb_query_executors::{
    BatchEnsureDecodedExecutor, BatchProjectionExecutor, BatchTableScanExecutor, ColumnarScanner,
    build_columnar_scanner,
    interface::{BatchExecuteResult, BatchExecutor},
};
use tikv::{coprocessor::dag::TikvStorage, storage::txn::CloudStore};
use tikv_util::codec::number::NumberEncoder;
use tokio::sync::mpsc;
use txn_types::{TimeStamp, TsSet};

use super::{
    ArrowRecordBatchBuilder, DATA_FILE_DECODE_BATCH_ROWS, DataFileMemoryBudget,
    DataFileMemoryReservation, DataFilePipelineConfig, DecodedColumnBatch, PackedArrowBatch,
    PipelinePerfEvent, PipelinePerfEventKind, PipelineScanPerfEventKind,
    PipelineSchedulerPerfEventKind, ScannedDataBatch, data_file_scan_join_error,
    new_record_batch_builder,
};
use crate::{
    ErrorKind, ResolvedExportTable, Result, ResultContext, Schemas,
    context::PackedExportIo,
    snapshot_reader::PackedSnapshotRange,
    utils::{Range, RangeRef},
};

// Same estimate as native_br: 16MB / (16MB - typical 360KB table meta).
const TABLE_SIZE_MULTIPLIER: f64 = 1.022;

/// Async sink for decoded row batches emitted by the table-scan decoder.
#[async_trait]
trait DecodedColumnBatchVisitor {
    /// Return the next decoder batch size.
    fn next_decode_batch_rows(&mut self) -> usize;

    /// Handle one decoded batch; return `false` to stop the scan early.
    async fn visit_decoded_column_batch(
        &mut self,
        batch: DecodedColumnBatch,
        executor_stats: ExecuteStats,
    ) -> Result<bool>;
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

pub(crate) async fn scan_table_arrow_batch(
    io: Arc<PackedExportIo>,
    read_ts: TimeStamp,
    table: ResolvedExportTable,
    shard_ranges: Vec<(ShardMeta, Range)>,
) -> Result<PackedArrowBatch> {
    let table_schema = Arc::new(Schemas::new(&table)?);
    let mut builder = new_record_batch_builder(table_schema.clone(), DATA_FILE_DECODE_BATCH_ROWS);
    let decoder = PackedExportScanDecoder::new(table_schema);
    for (meta, range) in shard_ranges {
        let snapshot_range = io.open_shard_snapshot_range(meta, &range).await?;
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

pub(super) struct ShardScanTask {
    pub(super) meta: ShardMeta,
    pub(super) range: Range,
}

pub(super) struct ScannedShardBatch {
    pub(super) shard_id: u64,
    pub(super) shard_data_sequence: u64,
    pub(super) batch_idx: usize,
    pub(super) scanned: ScannedDataBatch,
}

pub(super) enum ScanStageEvent {
    ScannedBatch(ScannedShardBatch),
    Perf(PipelinePerfEvent),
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

/// Stateful batch builder for one shard-aligned snapshot pass.
///
/// Keeping one pass per shard avoids reopening the same shard snapshot and
/// bounds each non-empty shard batch before it is written as a data file.
struct ShardScanStream {
    decoder: PackedExportScanDecoder,
    shard_id: u64,
    shard_data_sequence: u64,
    sender: mpsc::UnboundedSender<Result<ScanStageEvent>>,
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
    async fn scan_range(
        mut self,
        read_ts: txn_types::TimeStamp,
        snapshot_range: PackedSnapshotRange,
    ) -> Result<bool> {
        let PackedSnapshotRange { snap, range } = snapshot_range;
        let decoder = PackedExportScanDecoder::new(self.decoder.schema().clone());
        let mut visitor = ShardScanBatchVisitor { stream: &mut self };
        let result = decoder
            .visit_snapshot_range_decoded_batches(read_ts, snap, range.as_range_ref(), &mut visitor)
            .await?;
        self.add_pending_executor_stats(result.executor_stats);
        drop(self.snap_memory.take());
        self.finish().await
    }

    fn emit_perf_event(&self, kind: PipelinePerfEventKind) -> bool {
        self.sender
            .send(Ok(ScanStageEvent::Perf(PipelinePerfEvent::new(kind))))
            .is_ok()
    }

    fn ensure_current_batch_started(&mut self) -> bool {
        if self.current_batch_started {
            return true;
        }
        self.current_batch_started = true;
        self.emit_perf_event(PipelinePerfEventKind::Scan(
            PipelineScanPerfEventKind::BatchStarted {
                shard_id: self.shard_id,
                batch_index: self.current_batch_idx,
            },
        ))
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
            new_record_batch_builder(schema.clone(), DATA_FILE_DECODE_BATCH_ROWS),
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
        if !self.emit_perf_event(PipelinePerfEventKind::Scan(
            PipelineScanPerfEventKind::BatchCreated {
                shard_id: self.shard_id,
                batch_index: batch_idx,
                row_count,
                arrow_memory_bytes,
                total_memory_bytes: self.memory_budget.in_use_bytes(),
            },
        )) {
            return Ok(false);
        }
        let event = Ok(ScanStageEvent::ScannedBatch(ScannedShardBatch {
            shard_id: self.shard_id,
            shard_data_sequence: self.shard_data_sequence,
            batch_idx,
            scanned,
        }));
        let sent = self.sender.send(event).is_ok();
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

pub(super) struct DataFileScanStage {
    io: Arc<PackedExportIo>,
    config: DataFilePipelineConfig,
    schema: Arc<Schemas>,
    memory_budget: DataFileMemoryBudget,

    tasks: VecDeque<ShardScanTask>,
    sender: Option<mpsc::UnboundedSender<Result<ScanStageEvent>>>,
    receiver: mpsc::UnboundedReceiver<Result<ScanStageEvent>>,
    receiver_drained: bool,
    join_set: tokio::task::JoinSet<Result<u64>>,
    memory_blocked_reported: bool,
}

impl DataFileScanStage {
    pub(super) fn new(
        io: Arc<PackedExportIo>,
        config: DataFilePipelineConfig,
        schema: Arc<Schemas>,
    ) -> Self {
        let (sender, receiver) = mpsc::unbounded_channel();
        let memory_budget = DataFileMemoryBudget::new(&config);
        Self {
            io,
            config,
            schema,
            memory_budget,
            tasks: VecDeque::new(),
            sender: Some(sender),
            receiver,
            receiver_drained: false,
            join_set: tokio::task::JoinSet::new(),
            memory_blocked_reported: false,
        }
    }

    /// Return whether the scan stage can still affect the pipeline.
    ///
    /// A receiver that has not reached `None` counts as pending work because
    /// buffered scan events must be drained even after all scan tasks finish.
    pub(super) fn has_pending_work(&self) -> bool {
        self.has_pending_tasks() || !self.receiver_drained
    }

    /// Return whether a scan task is queued or still needs to be joined.
    ///
    /// A task in the `JoinSet` may already be finished but still needs its
    /// result observed. When this is false, no scan worker can send more
    /// events, but buffered events may still remain in `receiver`.
    fn has_pending_tasks(&self) -> bool {
        self.has_queued_tasks() || !self.join_set.is_empty()
    }

    /// Return whether any scan task has not been spawned yet.
    ///
    /// Once this is false, the scan stage no longer needs its seed sender:
    /// already-spawned scan workers hold their own sender clones.
    fn has_queued_tasks(&self) -> bool {
        !self.tasks.is_empty()
    }

    fn memory_in_use_bytes(&self) -> usize {
        self.memory_budget.in_use_bytes()
    }

    /// Close the scan stage after all scan tasks are spawned.
    ///
    /// This drops only the seed sender. Worker tasks hold their own cloned
    /// senders, so the receiver terminates naturally after buffered events are
    /// consumed and those clones are dropped.
    fn close(&mut self) {
        self.sender = None;
    }

    pub(super) fn set_tasks(&mut self, tasks: VecDeque<ShardScanTask>) {
        self.tasks = tasks;
    }

    pub(super) async fn next_event(&mut self) -> Result<Option<ScanStageEvent>> {
        self.spawn_ready_tasks()?;
        self.close_if_all_tasks_spawned();
        tokio::select! {
            joined = self.join_set.join_next(), if !self.join_set.is_empty() => {
                let shard_id = joined
                    .expect("scan join set is non-empty")
                    .map_err(data_file_scan_join_error)??;
                let event = ScanStageEvent::Perf(PipelinePerfEvent::new(
                    PipelinePerfEventKind::Scan(PipelineScanPerfEventKind::TaskFinished {
                        shard_id,
                        total_memory_bytes: self.memory_in_use_bytes(),
                    }),
                ));
                self.spawn_ready_tasks()?;
                self.close_if_all_tasks_spawned();
                Ok(Some(event))
            }
            scanned = self.receiver.recv(), if !self.receiver_drained => {
                match scanned {
                    Some(Ok(event)) => Ok(Some(event)),
                    Some(Err(err)) => Err(err),
                    None => {
                        self.receiver_drained = true;
                        Ok(None)
                    }
                }
            }
        }
    }

    #[cfg(test)]
    pub(super) async fn join_next_task_for_test(&mut self) -> Result<u64> {
        self.spawn_ready_tasks()?;
        self.close_if_all_tasks_spawned();
        self.join_set
            .join_next()
            .await
            .expect("scan task should be spawned")
            .map_err(data_file_scan_join_error)?
    }

    fn close_if_all_tasks_spawned(&mut self) {
        if !self.has_queued_tasks() {
            self.close();
        }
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
            let event = Ok(ScanStageEvent::Perf(PipelinePerfEvent::new(
                PipelinePerfEventKind::Scheduler(
                    PipelineSchedulerPerfEventKind::ReadTaskSpawnBlocked {
                        total_memory_bytes: self.memory_budget.in_use_bytes(),
                        threshold_memory_bytes: self
                            .memory_budget
                            .read_task_spawn_threshold_bytes(),
                        tasks_remaining: self.tasks.len(),
                    },
                ),
            )));
            let _ = self
                .sender
                .as_ref()
                .expect("sender closed too early")
                .send(event);
            self.memory_blocked_reported = true;
        }
        Ok(())
    }

    fn spawn_next_task(&mut self) -> Result<()> {
        let Some(task) = self.tasks.pop_front() else {
            return Ok(());
        };

        let sender = self
            .sender
            .as_ref()
            .expect("scan seed sender is available while scan tasks remain")
            .clone();
        let io = self.io.clone();
        let read_ts = self.config.read_ts;
        let schema = self.schema.clone();
        let memory_budget = self.memory_budget.clone();
        let max_arrow_batch_size_bytes = self.config.max_arrow_batch_size_bytes;
        let snapshot_memory_bytes = estimated_shard_memory_bytes(&task.meta);
        let snap_memory = memory_budget.reserve(snapshot_memory_bytes);
        let event = Ok(ScanStageEvent::Perf(PipelinePerfEvent::new(
            PipelinePerfEventKind::Scan(PipelineScanPerfEventKind::TaskStarted {
                shard_id: task.meta.id,
                snapshot_memory_bytes,
                total_memory_bytes: memory_budget.in_use_bytes(),
            }),
        )));
        let _ = sender.send(event);

        self.join_set.spawn(async move {
            let shard_id = task.meta.id;
            let shard_data_sequence = task.meta.data_persisted_log_index();
            let stream = ShardScanStream {
                decoder: PackedExportScanDecoder::new(schema.clone()),
                shard_id,
                shard_data_sequence,
                sender: sender.clone(),
                builder: new_record_batch_builder(schema, DATA_FILE_DECODE_BATCH_ROWS),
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

            let ShardScanTask { meta, range } = task;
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
