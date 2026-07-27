// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::{collections::VecDeque, sync::Arc};

use api_version::{ApiV2, KvFormat, api_v2::KEYSPACE_PREFIX_LEN};
use kvengine::{ShardMeta, SnapAccess, dfs::FileType, table::columnar::HANDLE_COL_ID};
use kvproto::coprocessor::KeyRange;
use rfstore::store::RegionSnapshot;
use tidb_query_common::storage::Storage;
use tidb_query_datatype::{codec::table::decode_record_key_handle_range, expr::EvalConfig};
use tidb_query_executors::{
    BatchEnsureDecodedExecutor, BatchProjectionExecutor, BatchTableScanExecutor, ColumnarScanner,
    build_columnar_scanner, interface::BatchExecutor,
};
use tikv::{coprocessor::dag::TikvStorage, storage::txn::CloudStore};
use tikv_util::codec::number::NumberEncoder;
use tokio::sync::mpsc;
use txn_types::{TimeStamp, TsSet};

use super::{
    DATA_FILE_DECODE_BATCH_ROWS, DataFileMemoryBudget, DataFilePipelineConfig, PackedArrowBatch,
    PipelinePerfEvent, PipelinePerfEventKind, PipelineScanPerfEventKind,
    PipelineSchedulerPerfEventKind, ScannedDataBatch, data_file_scan_join_error,
    to_arrow::{ToArrow, ToArrowBatch},
};
use crate::{
    ErrorKind, ResolvedExportTable, Result, ResultContext, Schemas,
    context::PackedExportIo,
    snapshot_reader::PackedSnapshotRange,
    utils::{Range, RangeRef},
};

// Same estimate as native_br: 16MB / (16MB - typical 360KB table meta).
const TABLE_SIZE_MULTIPLIER: f64 = 1.022;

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

fn build_packed_export_executor<F: KvFormat, S: Storage>(
    schema: &Schemas,
    storage: S,
    range: &KeyRange,
    columnar_snap: &SnapAccess,
) -> Result<impl BatchExecutor<StorageStats = S::Statistics>> {
    let table_scan_request = build_table_scan(schema);
    let eval_config = Arc::new(EvalConfig::default());
    let columnar_scanner = build_packed_export_columnar_scanner(
        columnar_snap,
        range,
        &table_scan_request,
        storage.get_read_ts(),
    )?;
    let table_scan_executor = BatchTableScanExecutor::<_, F>::new_force_columnar(
        storage,
        eval_config.clone(),
        table_scan_request,
        columnar_scanner,
    )
    .map_err(|err| {
        ErrorKind::RawMessage(
            format_args!("failed to build packed export table scan executor: {err}").to_string(),
        )
    })?;
    let projection_executor = BatchProjectionExecutor::new(
        eval_config.clone(),
        table_scan_executor,
        build_export_projection_exprs(schema),
    )
    .map_err(|err| {
        ErrorKind::RawMessage(
            format_args!("failed to build packed export coprocessor projection: {err}").to_string(),
        )
    })?;
    Ok(BatchEnsureDecodedExecutor::new(eval_config, projection_executor).collect_summary(0))
}

fn build_packed_export_columnar_scanner(
    snap: &SnapAccess,
    range: &KeyRange,
    table_scan: &tipb::TableScan,
    read_ts: u64,
) -> Result<ColumnarScanner> {
    if let Some(scanner) =
        build_columnar_scanner(Some(snap), std::slice::from_ref(range), table_scan, read_ts)
            .map_err(|err| {
                ErrorKind::RawMessage(
                    format_args!("failed to build packed export columnar scanner: {err}")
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
    .map_err(|err| {
        ErrorKind::RawMessage(
            format_args!("failed to build packed export handle range: {err}").to_string(),
        )
    })?;
    let reader = snap
        .new_row_backed_columnar_mvcc_reader(
            table_scan.get_table_id(),
            table_scan.get_columns(),
            table_scan.get_primary_column_ids(),
            read_ts,
        )
        .map_err(|err| {
            ErrorKind::RawMessage(
                format_args!("failed to build packed export row-backed reader: {err}").to_string(),
            )
        })?;
    Ok(ColumnarScanner::new(
        Box::new(reader),
        columnar_output_offsets(table_scan),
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

fn build_table_scan(schema: &Schemas) -> tipb::TableScan {
    let mut table_scan = tipb::TableScan::default();
    table_scan.set_table_id(schema.table_id());
    table_scan.set_columns(
        schema
            .tipb_scan_columns()
            .cloned()
            .collect::<Vec<_>>()
            .into(),
    );
    table_scan.set_primary_column_ids(schema.primary_column_ids().to_vec());
    table_scan.set_primary_prefix_column_ids(schema.primary_prefix_column_ids().to_vec());
    table_scan
}

fn build_export_projection_exprs(schema: &Schemas) -> Vec<tipb::Expr> {
    schema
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

pub(crate) async fn scan_table_arrow_batches(
    io: Arc<PackedExportIo>,
    read_ts: TimeStamp,
    table: ResolvedExportTable,
    shard_ranges: Vec<(ShardMeta, Range)>,
) -> Result<Vec<PackedArrowBatch>> {
    let schema = Arc::new(Schemas::new(&table)?);
    let memory_budget = DataFileMemoryBudget::for_standalone_scan();
    let mut batches = Vec::new();
    for (meta, range) in shard_ranges {
        let snapshot_range = io.open_shard_snapshot_range(meta, &range).await?;
        let PackedSnapshotRange { snap, range } = snapshot_range;
        let range = key_range_from(range.as_range_ref());
        let range_batches = tikv_util::init_task_local(async {
            let storage = new_snapshot_tikv_storage(read_ts, snap.clone());
            let executor =
                build_packed_export_executor::<ApiV2, _>(&schema, storage, &range, &snap)?;
            let mut to_arrow = ToArrow::new(
                executor,
                schema.clone(),
                DATA_FILE_DECODE_BATCH_ROWS,
                usize::MAX,
                memory_budget.clone(),
            )?;
            let mut range_batches = Vec::new();
            while let Some(output) = to_arrow.next_record_batch().await? {
                range_batches.push(PackedArrowBatch::new(schema.clone(), output.record_batch));
            }
            Ok::<_, crate::Error>(range_batches)
        })
        .await?;
        batches.extend(range_batches);
    }
    Ok(batches)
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

/// Shared scan dependencies cloned as one unit into each shard worker.
#[derive(Clone)]
struct ShardScanContext {
    io: Arc<PackedExportIo>,
    read_ts: TimeStamp,
    schemas: Arc<Schemas>,
    memory_budget: DataFileMemoryBudget,
    max_arrow_batch_size_bytes: usize,
    /// The stage clears its copy after spawning all tasks. Worker clones keep
    /// the receiver alive until their buffered events have been sent.
    sender: Option<mpsc::UnboundedSender<Result<ScanStageEvent>>>,
}

impl ShardScanContext {
    fn sender(&self) -> &mpsc::UnboundedSender<Result<ScanStageEvent>> {
        self.sender
            .as_ref()
            .expect("scan sender is available while a scan context is active")
    }

    fn close(&mut self) {
        self.sender = None;
    }

    async fn scan_task(&self, task: ShardScanTask) -> Result<()> {
        let shard_id = task.meta.id;
        let shard_data_sequence = task.meta.data_persisted_log_index();
        let ShardScanTask { meta, range } = task;
        let snapshot_range = self.io.open_shard_snapshot_range(meta, &range).await?;
        let PackedSnapshotRange { snap, range } = snapshot_range;
        let range = key_range_from(range.as_range_ref());
        tikv_util::init_task_local(async {
            let storage = new_snapshot_tikv_storage(self.read_ts, snap.clone());
            let executor =
                build_packed_export_executor::<ApiV2, _>(&self.schemas, storage, &range, &snap)?;
            let to_arrow = ToArrow::new(
                executor,
                self.schemas.clone(),
                DATA_FILE_DECODE_BATCH_ROWS,
                self.max_arrow_batch_size_bytes,
                self.memory_budget.clone(),
            )?;
            self.send_arrow_batches(to_arrow, shard_id, shard_data_sequence)
                .await
        })
        .await
    }

    async fn send_arrow_batches<E: BatchExecutor>(
        &self,
        mut to_arrow: ToArrow<E>,
        shard_id: u64,
        shard_data_sequence: u64,
    ) -> Result<()> {
        let mut batch_idx = 0;
        loop {
            let started = PipelinePerfEvent::new(PipelinePerfEventKind::Scan(
                PipelineScanPerfEventKind::BatchStarted {
                    shard_id,
                    batch_index: batch_idx,
                },
            ));
            let Some(output) = to_arrow.next_record_batch().await? else {
                return Ok(());
            };
            let ToArrowBatch {
                record_batch,
                executor_stats,
                arrow_memory_bytes,
                memory,
            } = output;
            let row_count = u64::try_from(record_batch.num_rows()).with_context(format_args!(
                "failed to report row count for {}.{} data file shard batch",
                self.schemas.database_name(),
                self.schemas.table_name()
            ))?;
            let batch = PackedArrowBatch::new(self.schemas.clone(), record_batch);
            let scanned = ScannedDataBatch {
                batch,
                row_count,
                executor_stats,
                _memory: memory,
            };
            if self
                .sender()
                .send(Ok(ScanStageEvent::Perf(started)))
                .is_err()
            {
                return Ok(());
            }
            if self
                .sender()
                .send(Ok(ScanStageEvent::Perf(PipelinePerfEvent::new(
                    PipelinePerfEventKind::Scan(PipelineScanPerfEventKind::BatchCreated {
                        shard_id,
                        batch_index: batch_idx,
                        row_count,
                        arrow_memory_bytes,
                        total_memory_bytes: self.memory_budget.in_use_bytes(),
                    }),
                ))))
                .is_err()
            {
                return Ok(());
            }
            if self
                .sender()
                .send(Ok(ScanStageEvent::ScannedBatch(ScannedShardBatch {
                    shard_id,
                    shard_data_sequence,
                    batch_idx,
                    scanned,
                })))
                .is_err()
            {
                return Ok(());
            }
            batch_idx += 1;
        }
    }
}

pub(super) struct DataFileScanStage {
    scan_context: ShardScanContext,
    tasks: VecDeque<ShardScanTask>,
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
        let scan_context = ShardScanContext {
            io,
            read_ts: config.read_ts,
            schemas: schema,
            memory_budget,
            max_arrow_batch_size_bytes: config.max_arrow_batch_size_bytes,
            sender: Some(sender),
        };
        Self {
            scan_context,
            tasks: VecDeque::new(),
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
        self.scan_context.memory_budget.in_use_bytes()
    }

    /// Close the scan stage after all scan tasks are spawned.
    ///
    /// This drops only the seed sender. Worker tasks hold their own cloned
    /// senders, so the receiver terminates naturally after buffered events are
    /// consumed and those clones are dropped.
    fn close(&mut self) {
        self.scan_context.close();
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
        while !self.tasks.is_empty() && self.scan_context.memory_budget.can_spawn_read_task() {
            self.spawn_next_task()?;
            spawned = true;
        }
        if spawned {
            self.memory_blocked_reported = false;
        }
        if !self.tasks.is_empty()
            && !self.scan_context.memory_budget.can_spawn_read_task()
            && !self.memory_blocked_reported
        {
            let event = Ok(ScanStageEvent::Perf(PipelinePerfEvent::new(
                PipelinePerfEventKind::Scheduler(
                    PipelineSchedulerPerfEventKind::ReadTaskSpawnBlocked {
                        total_memory_bytes: self.scan_context.memory_budget.in_use_bytes(),
                        threshold_memory_bytes: self
                            .scan_context
                            .memory_budget
                            .read_task_spawn_threshold_bytes(),
                        tasks_remaining: self.tasks.len(),
                    },
                ),
            )));
            let _ = self.scan_context.sender().send(event);
            self.memory_blocked_reported = true;
        }
        Ok(())
    }

    fn spawn_next_task(&mut self) -> Result<()> {
        let Some(task) = self.tasks.pop_front() else {
            return Ok(());
        };

        let scan_context = self.scan_context.clone();
        let snapshot_memory_bytes = estimated_shard_memory_bytes(&task.meta);
        let snap_memory = scan_context.memory_budget.reserve(snapshot_memory_bytes);
        let event = Ok(ScanStageEvent::Perf(PipelinePerfEvent::new(
            PipelinePerfEventKind::Scan(PipelineScanPerfEventKind::TaskStarted {
                shard_id: task.meta.id,
                snapshot_memory_bytes,
                total_memory_bytes: scan_context.memory_budget.in_use_bytes(),
            }),
        )));
        let _ = scan_context.sender().send(event);

        self.join_set.spawn(async move {
            let shard_id = task.meta.id;
            let _snap_memory = snap_memory;
            let scan_result = scan_context.scan_task(task).await;
            if let Err(err) = scan_result {
                let _ = scan_context.sender().send(Err(err));
            }
            Ok(shard_id)
        });
        Ok(())
    }
}
