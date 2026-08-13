// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::{collections::VecDeque, sync::Arc, time::Duration};

use iceberg::spec::{
    DataContentType as IcebergSpecDataContentType, DataFile as IcebergSpecDataFile,
    DataFileBuilder as IcebergSpecDataFileBuilder, DataFileFormat as IcebergSpecDataFileFormat,
    Struct as IcebergSpecStruct,
};
use kvengine::ShardMeta;
use tidb_query_common::execute_stats::ExecuteStats;

mod iceberg_parquet;
mod scan;
mod to_arrow;

pub(crate) use iceberg_parquet::ObjectLocation;
use iceberg_parquet::{ExportedShard, IcebergParquetWriter};
pub use iceberg_parquet::{
    IcebergMetadataFileFacts, IcebergSnapshotManifestFacts, IcebergTableMetadataExt,
    PackedExportTableStatistics, PublishedIcebergTableFacts, WrittenIcebergObject,
};
#[cfg(test)]
pub(crate) use scan::scan_table_arrow_batches;
use scan::{ShardScanTask, ShardScanner};

use crate::{
    ErrorKind, IcebergDataFileFacts, ResolvedExportTable, Result, ResultContext, Schemas,
    context::{
        PackedExportContextConfig, PackedExportIo, PackedExportProgressObserver,
        PackedExportTablePublishedEvent,
    },
    iceberg_schema::IcebergSinkSchema,
    utils::{Range, shard_scan_ranges_with_metas},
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

/// File facts for one shard that became one Iceberg data file.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FileStat {
    /// Physical shard id that produced this data file.
    pub shard_id: u64,
    /// Rows written into this Parquet data file.
    pub row_count: u64,
    /// Encoded data-file payload size in bytes.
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
    /// Time spent lowering the Arrow batch and encoding Parquet.
    pub parquet_encode_elapsed: Duration,
    /// Time spent writing the Parquet data file to object storage.
    pub object_write_elapsed: Duration,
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
    writer: IcebergParquetWriter,
    tasks: VecDeque<ShardScanTask>,
    join_set: tokio::task::JoinSet<Result<Option<ExportedShard>>>,
    concurrency: usize,
}

impl DataFilePipeline {
    pub(crate) fn new(
        io: Arc<PackedExportIo>,
        cluster_id: u64,
        keyspace_id: u32,
        export_config: &mut PackedExportContextConfig,
        table: &ResolvedExportTable,
        table_location: ObjectLocation,
        shard_metas: &[ShardMeta],
    ) -> Result<Self> {
        let schema = Arc::new(Schemas::new(table)?);
        let iceberg_schema = Arc::new(IcebergSinkSchema::new(schema.arrow_schema())?);
        let metadata =
            iceberg_schema.build_table_metadata(schema.table_name(), table_location.location())?;
        let hook = std::mem::replace(
            &mut export_config.export_progress_observer,
            Box::new(|_| {}),
        );
        let writer = IcebergParquetWriter::new(
            io.clone(),
            cluster_id,
            table_location,
            iceberg_schema,
            schema.database_name(),
            schema.table_name(),
            metadata,
        );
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
            tasks,
            join_set: tokio::task::JoinSet::new(),
            concurrency: export_config.concurrency,
        })
    }

    pub(crate) async fn run(&mut self) -> Result<PublishedIcebergTableFacts> {
        self.spawn_ready_tasks();
        while let Some(joined) = self.join_set.join_next().await {
            if let Some(exported) = joined.map_err(data_file_join_error)?? {
                self.writer.record_data_file(exported.descriptor);
                self.emit(DataFilePipelineEvent::ShardExported(exported.event));
            }
            self.spawn_ready_tasks();
        }
        debug_assert!(self.tasks.is_empty());

        let (published, facts) = self.writer.publish().await?;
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
            let data_file_writer = self.writer.data_file_writer();
            self.join_set.spawn(async move {
                let Some(scanned) = scanner.scan_shard(task).await? else {
                    return Ok(None);
                };
                data_file_writer.write_shard(scanned).await.map(Some)
            });
        }
    }

    fn emit(&mut self, event: DataFilePipelineEvent) {
        (self.hook)(&event);
    }
}
