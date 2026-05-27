// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::{collections::VecDeque, sync::Arc};

use async_trait::async_trait;
use kvengine::{ShardMeta, dfs::FileType};
use tidb_query_common::execute_stats::ExecuteStats;
use tokio::sync::mpsc;

use super::{
    ArrowRecordBatchBuilder, DATA_FILE_DECODE_BATCH_ROWS, DataFileMemoryBudget,
    DataFileMemoryReservation, DataFilePipelineConfig, DataFilePipelineWorkEvent,
    DecodedColumnBatch, DecodedColumnBatchVisitor, PackedArrowBatch, PackedExportScanDecoder,
    PipelinePerfEvent, PipelinePerfEventKind, ScannedDataBatch, merge_execute_stats,
    new_decoded_execute_stats, new_record_batch_builder,
};
use crate::{
    Result, ResultContext, Schemas, context::PackedExportIo, snapshot_reader::PackedSnapshotRange,
    utils::Range,
};

// Same estimate as native_br: 16MB / (16MB - typical 360KB table meta).
const TABLE_SIZE_MULTIPLIER: f64 = 1.022;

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
    sender: mpsc::UnboundedSender<Result<DataFilePipelineWorkEvent>>,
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
            .send(Ok(DataFilePipelineWorkEvent::Perf(PipelinePerfEvent::new(
                kind,
            ))))
            .is_ok()
    }

    fn ensure_current_batch_started(&mut self) -> bool {
        if self.current_batch_started {
            return true;
        }
        self.current_batch_started = true;
        self.emit_perf_event(PipelinePerfEventKind::ScanBatchStarted {
            shard_id: self.shard_id,
            batch_index: self.current_batch_idx,
        })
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
        if !self.emit_perf_event(PipelinePerfEventKind::ScanBatchCreated {
            shard_id: self.shard_id,
            batch_index: batch_idx,
            row_count,
            arrow_memory_bytes,
            total_memory_bytes: self.memory_budget.in_use_bytes(),
        }) {
            return Ok(false);
        }
        let event = Ok(DataFilePipelineWorkEvent::ScannedBatch(ScannedShardBatch {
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

    pub(super) tasks: VecDeque<ShardScanTask>,
    sender: Option<mpsc::UnboundedSender<Result<DataFilePipelineWorkEvent>>>,
    pub(super) receiver: mpsc::UnboundedReceiver<Result<DataFilePipelineWorkEvent>>,
    pub(super) receiver_drained: bool,
    pub(super) join_set: tokio::task::JoinSet<Result<u64>>,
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
    pub(super) fn has_pending_tasks(&self) -> bool {
        self.has_queued_tasks() || !self.join_set.is_empty()
    }

    /// Return whether any scan task has not been spawned yet.
    ///
    /// Once this is false, the scan stage no longer needs its seed sender:
    /// already-spawned scan workers hold their own sender clones.
    pub(super) fn has_queued_tasks(&self) -> bool {
        !self.tasks.is_empty()
    }

    pub(super) fn memory_in_use_bytes(&self) -> usize {
        self.memory_budget.in_use_bytes()
    }

    /// Close the scan stage after all scan tasks are spawned.
    ///
    /// This drops only the seed sender. Worker tasks hold their own cloned
    /// senders, so the receiver terminates naturally after buffered events are
    /// consumed and those clones are dropped.
    pub(super) fn close(&mut self) {
        self.sender = None;
    }

    pub(super) fn spawn_ready_tasks(&mut self) -> Result<()> {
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
            let event = Ok(DataFilePipelineWorkEvent::Perf(PipelinePerfEvent::new(
                PipelinePerfEventKind::ReadTaskSpawnBlocked {
                    total_memory_bytes: self.memory_budget.in_use_bytes(),
                    threshold_memory_bytes: self.memory_budget.read_task_spawn_threshold_bytes(),
                    tasks_remaining: self.tasks.len(),
                },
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
        let event = Ok(DataFilePipelineWorkEvent::Perf(PipelinePerfEvent::new(
            PipelinePerfEventKind::ScanTaskStarted {
                shard_id: task.meta.id,
                snapshot_memory_bytes,
                total_memory_bytes: memory_budget.in_use_bytes(),
            },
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
