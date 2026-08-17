// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    collections::VecDeque,
    time::{Duration, Instant},
};

use arrow_array::RecordBatch;
use async_trait::async_trait;
use tidb_query_common::execute_stats::ExecuteStats;
use tidb_query_executors::interface::BatchExecutor;

mod scan;
mod to_arrow;

#[cfg(test)]
pub(crate) use scan::scan_table_arrow_batches;
pub(crate) use scan::{ShardScanTask, ShardScanner};

use crate::{ErrorKind, Result};

pub(crate) const DATA_FILE_DECODE_BATCH_ROWS: usize = 8192;

/// Aggregate writer-output facts for one completed shard pipeline.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FileStat {
    /// Physical shard id that produced this data file.
    pub shard_id: u64,
    /// Files emitted by the shard writer.
    pub file_count: usize,
    /// Rows represented by those files.
    pub row_count: u64,
    /// Encoded payload size across those files.
    pub bytes: u64,
}

/// Progress event emitted after one shard completes its full export pipeline.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ShardExportedEvent {
    /// Persisted data-file facts.
    pub stat: FileStat,
    /// Executor statistics collected from the table-scan decode pipeline.
    pub executor_stats: ExecuteStats,
    /// Time spent scanning, decoding, and building the shard's Arrow batch.
    pub scan_decode_elapsed: Duration,
    /// Time spent in the writer, including finalizing its shard output.
    pub write_elapsed: Duration,
}

fn data_file_join_error(error: tokio::task::JoinError) -> crate::Error {
    ErrorKind::RawMessage(format_args!("data file shard worker failed: {error}").to_string()).into()
}

pub(crate) struct ShardInfo {
    pub(crate) shard_id: u64,
    pub(crate) data_sequence: u64,
}

/// Writer-defined result of one completed shard.
pub(crate) trait ShardOutput: Send + 'static {
    fn statistics(&self) -> ShardOutputStatistics;
}

pub(crate) struct ShardOutputStatistics {
    pub(crate) file_count: usize,
    pub(crate) row_count: u64,
    pub(crate) bytes: u64,
}

#[async_trait]
pub(crate) trait ShardWriter: Send + 'static {
    type Output: ShardOutput;

    async fn write_batch(&mut self, batch: RecordBatch) -> Result<()>;
    async fn finish(self) -> Result<Self::Output>;
}

#[async_trait]
pub(crate) trait Writer: Send + Sized {
    type ShardOutput: ShardOutput;
    type Output;
    type ShardWriter: ShardWriter<Output = Self::ShardOutput>;

    fn open_shard(&self, shard: ShardInfo) -> Result<Self::ShardWriter>;
    async fn finish(self, shards: Vec<Self::ShardOutput>) -> Result<Self::Output>;
}

struct CompletedShard<T> {
    output: T,
    event: ShardExportedEvent,
}

/// Runs complete scan-to-writer shard tasks with bounded concurrency.
pub(crate) struct DataFilePipeline<W: Writer> {
    scanner: ShardScanner,
    writer: W,
    shard_outputs: Vec<W::ShardOutput>,
    tasks: VecDeque<ShardScanTask>,
    join_set: tokio::task::JoinSet<Result<CompletedShard<W::ShardOutput>>>,
}

impl<W: Writer> DataFilePipeline<W> {
    pub(crate) fn new(scanner: ShardScanner, tasks: VecDeque<ShardScanTask>, writer: W) -> Self {
        Self {
            scanner,
            writer,
            shard_outputs: Vec::new(),
            tasks,
            join_set: tokio::task::JoinSet::new(),
        }
    }

    /// Run all shards and return the writer-defined publication result.
    pub(crate) async fn run(
        mut self,
        concurrency: usize,
        mut on_shard_exported: impl FnMut(ShardExportedEvent),
    ) -> Result<W::Output> {
        self.spawn_ready_tasks(concurrency)?;
        while let Some(joined) = self.join_set.join_next().await {
            let completed = joined.map_err(data_file_join_error)??;
            self.shard_outputs.push(completed.output);
            on_shard_exported(completed.event);
            self.spawn_ready_tasks(concurrency)?;
        }
        debug_assert!(self.tasks.is_empty());
        self.writer.finish(self.shard_outputs).await
    }

    fn spawn_ready_tasks(&mut self, concurrency: usize) -> Result<()> {
        while self.join_set.len() < concurrency {
            let Some(task) = self.tasks.pop_front() else {
                break;
            };
            let scanner = self.scanner.clone();
            let shard = ShardInfo {
                shard_id: task.meta.id,
                data_sequence: task.meta.data_persisted_log_index(),
            };
            let shard_id = shard.shard_id;
            let shard_writer = self.writer.open_shard(shard)?;
            self.join_set.spawn(async move {
                tikv_util::init_task_local(async move {
                    let scanned = scanner.open_shard(task).await?;
                    export_shard(shard_id, scanned, shard_writer).await
                })
                .await
            });
        }
        Ok(())
    }
}

async fn export_shard<W: ShardWriter, E: BatchExecutor>(
    shard_id: u64,
    mut scanner: scan::ShardBatchScanner<E>,
    mut writer: W,
) -> Result<CompletedShard<W::Output>> {
    let mut executor_stats = ExecuteStats::new(1);
    let mut scan_decode_elapsed = Duration::ZERO;
    let mut write_elapsed = Duration::ZERO;

    loop {
        let started = Instant::now();
        let batch = scanner.next_record_batch().await?;
        scan_decode_elapsed += started.elapsed();
        let Some(batch) = batch else {
            break;
        };
        merge_execute_stats(&mut executor_stats, batch.executor_stats);
        let started = Instant::now();
        writer.write_batch(batch.record_batch).await?;
        write_elapsed += started.elapsed();
    }

    let started = Instant::now();
    let output = writer.finish().await?;
    write_elapsed += started.elapsed();
    let statistics = output.statistics();
    let event = ShardExportedEvent {
        stat: FileStat {
            shard_id,
            file_count: statistics.file_count,
            row_count: statistics.row_count,
            bytes: statistics.bytes,
        },
        executor_stats,
        scan_decode_elapsed,
        write_elapsed,
    };
    Ok(CompletedShard { output, event })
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
