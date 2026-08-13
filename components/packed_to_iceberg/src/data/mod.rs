// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::{collections::VecDeque, sync::Arc, time::Duration};

use iceberg::spec::DataFile as IcebergSpecDataFile;
use kvengine::ShardMeta;
use tidb_query_common::execute_stats::ExecuteStats;

mod iceberg_parquet;
mod scan;
mod to_arrow;

pub(crate) use iceberg_parquet::ObjectLocation;
use iceberg_parquet::{ExportedShard, IcebergTableWriter};
pub use iceberg_parquet::{
    PackedExportTableStatistics, PublishedIcebergTableFacts, WrittenIcebergObject,
};
#[cfg(test)]
pub(crate) use scan::scan_table_arrow_batches;
use scan::{ShardScanTask, ShardScanner};

use crate::{
    ErrorKind, ResolvedExportTable, Result, Schemas,
    context::{
        PackedExportContextConfig, PackedExportIo, PackedExportProgressObserver,
        PackedExportTablePublishedEvent,
    },
    iceberg_schema::IcebergSinkSchema,
    utils::{Range, shard_scan_ranges_with_metas},
};

pub(crate) const DATA_FILE_DECODE_BATCH_ROWS: usize = 8192;

/// Aggregate file facts for one completed shard pipeline.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FileStat {
    /// Physical shard id that produced this data file.
    pub shard_id: u64,
    /// Parquet files emitted by the official rolling writer.
    pub file_count: usize,
    /// Rows written across the shard's Parquet files.
    pub row_count: u64,
    /// Encoded payload size across the shard's Parquet files.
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
    /// Time spent lowering, encoding, and streaming Parquet to object storage.
    pub parquet_write_elapsed: Duration,
}

/// Event emitted by the packed-snapshot data-file pipeline.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum DataFilePipelineEvent {
    /// One shard was scanned, encoded, and written as an Iceberg data file.
    ShardExported(ShardExportedEvent),
    /// All data files and metadata artifacts for the table have been written.
    TablePublished(PackedExportTablePublishedEvent),
}

impl DataFilePipelineEvent {
    /// Return data-file facts for write-completion events.
    #[cfg(test)]
    pub fn data_file_stat(&self) -> Option<&FileStat> {
        match self {
            Self::ShardExported(event) => Some(&event.stat),
            Self::TablePublished(_) => None,
        }
    }
}

fn data_file_join_error(error: tokio::task::JoinError) -> crate::Error {
    ErrorKind::RawMessage(format_args!("data file shard worker failed: {error}").to_string()).into()
}

pub(crate) struct DataFilePipeline {
    hook: Box<PackedExportProgressObserver>,
    scanner: ShardScanner,
    writer: IcebergTableWriter,
    data_files: Vec<IcebergSpecDataFile>,
    tasks: VecDeque<ShardScanTask>,
    join_set: tokio::task::JoinSet<Result<ExportedShard>>,
    concurrency: usize,
}

impl DataFilePipeline {
    pub(crate) async fn new(
        io: Arc<PackedExportIo>,
        keyspace_id: u32,
        export_config: &mut PackedExportContextConfig,
        table: &ResolvedExportTable,
        table_location: ObjectLocation,
        shard_metas: &[ShardMeta],
    ) -> Result<Self> {
        let schema = Arc::new(Schemas::new(table)?);
        let iceberg_schema = Arc::new(IcebergSinkSchema::new(schema.arrow_schema())?);
        let hook = std::mem::replace(
            &mut export_config.export_progress_observer,
            Box::new(|_| {}),
        );
        let writer = IcebergTableWriter::new(
            io.clone(),
            table_location,
            iceberg_schema,
            schema.database_name(),
            schema.table_name(),
        )
        .await?;
        let scanner = ShardScanner::new(io, export_config.read_ts, schema);
        let scan_range = Range::of_table(keyspace_id, &table.table_info);
        let tasks = shard_scan_ranges_with_metas(shard_metas, &scan_range)
            .into_iter()
            .map(|(meta, range)| ShardScanTask { meta, range })
            .collect();
        Ok(Self {
            hook,
            scanner,
            writer,
            data_files: Vec::new(),
            tasks,
            join_set: tokio::task::JoinSet::new(),
            concurrency: export_config.concurrency,
        })
    }

    pub(crate) async fn run(&mut self) -> Result<PublishedIcebergTableFacts> {
        self.spawn_ready_tasks();
        while let Some(joined) = self.join_set.join_next().await {
            let exported = joined.map_err(data_file_join_error)??;
            self.data_files.extend(exported.descriptors);
            self.emit(DataFilePipelineEvent::ShardExported(exported.event));
            self.spawn_ready_tasks();
        }
        debug_assert!(self.tasks.is_empty());

        let descriptors = std::mem::take(&mut self.data_files);
        let (published, facts) = self.writer.publish(descriptors).await?;
        self.emit(DataFilePipelineEvent::TablePublished(published));
        Ok(facts)
    }

    pub(crate) fn into_progress_observer(self) -> Box<PackedExportProgressObserver> {
        self.hook
    }

    fn spawn_ready_tasks(&mut self) {
        while self.join_set.len() < self.concurrency {
            let Some(task) = self.tasks.pop_front() else {
                break;
            };
            let scanner = self.scanner.clone();
            let shard_id = task.meta.id;
            let shard_data_sequence = task.meta.data_persisted_log_index();
            let data_file_writer = self.writer.data_file_writer(shard_id, shard_data_sequence);
            self.join_set.spawn(async move {
                tikv_util::init_task_local(async move {
                    let scanned = scanner.open_shard(task).await?;
                    data_file_writer.write_shard(scanned).await
                })
                .await
            });
        }
    }

    fn emit(&mut self, event: DataFilePipelineEvent) {
        (self.hook)(&event);
    }
}
