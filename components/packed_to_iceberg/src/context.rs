// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    collections::HashMap,
    sync::{Arc, OnceLock},
};

use api_version::ApiV2;
use async_trait::async_trait;
use bytes::Bytes;
use cloud_encryption::MasterKey;
use engine_traits::GetObjectOptions;
#[cfg(any(test, feature = "testexport"))]
use kvengine::SnapAccess;
use kvengine::{
    ShardMeta,
    dfs::{self, Dfs, FileType, Options},
    txn_chunk_manager::TxnChunkManager,
};
use kvenginepb::PackedBackup;
use schema::{
    KvScanner, load_schema,
    schema::{DbInfo, TableInfo},
};
use tikv_util::sys::SysQuota;
use txn_types::TimeStamp;

use crate::{
    ErrorKind, ExportColumns, IcebergColumnBatch, IcebergDataFileFacts, IcebergParquetBytes,
    PublishedIcebergTableFacts, ResolvedExportTable, Result, ResultContext,
    export::TableRowKeyRange,
    iceberg_files::{
        data::{DataFilePipelineEvent, DataFilePipelineState},
        metadata::{ObjectLocation, PackedExportTableStatistics, WrittenIcebergObject},
    },
    snapshot_reader::{
        PackedSnapshotRange, PackedSnapshotReader, clipped_shard_count, clipped_shard_scan_ranges,
        load_snapshot_range_from_change_set, new_packed_snapshot_read_ctx,
        new_packed_snapshot_txn_chunk_manager, sorted_metas,
    },
};

/// The export-facing offline snapshot context built directly from one packed
/// backup.
///
/// This keeps the current export seam narrow: callers hand over an already
/// loaded [`PackedBackup`], then reuse the resulting `keyspace_id`, `read_ts`,
/// packed-content IO, and shard metadata without assembling snapshot readers by
/// hand.
pub struct PackedExportContext {
    cluster_id: u64,
    keyspace_id: u32,
    read_ts: TimeStamp,
    io: Arc<PackedExportIo>,
    shard_metas: Vec<ShardMeta>,
    object_bucket: String,
    warehouse_root: Option<ObjectLocation>,
    publish_progress_observer: Option<Box<PackedExportProgressObserver>>,
    memory_config: PackedExportMemoryConfig,
}

/// Memory controls for packed export data-file scans.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct PackedExportMemoryConfig {
    /// Bytes counted as the packed export memory budget.
    pub memory_budget_bytes: usize,
    /// Stop spawning new read tasks once budget usage is above this ratio.
    pub read_task_spawn_threshold: f64,
}

impl Default for PackedExportMemoryConfig {
    fn default() -> Self {
        Self {
            memory_budget_bytes: default_memory_budget_bytes(),
            read_task_spawn_threshold: 0.35,
        }
    }
}

impl PackedExportMemoryConfig {
    pub(crate) fn validate(&self) -> Result<()> {
        if self.memory_budget_bytes == 0 {
            return Err(ErrorKind::RawMessage(
                "packed export memory budget must be positive".to_string(),
            )
            .into());
        }
        if !self.read_task_spawn_threshold.is_finite()
            || !(0.0..=1.0).contains(&self.read_task_spawn_threshold)
        {
            return Err(ErrorKind::RawMessage(
                "packed export read task spawn threshold must be between 0 and 1".to_string(),
            )
            .into());
        }
        Ok(())
    }
}

fn default_memory_budget_bytes() -> usize {
    usize::try_from(SysQuota::memory_limit_in_bytes() / 2)
        .unwrap_or(usize::MAX)
        .max(1)
}

/// Runtime state attached to one packed export progress event.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PackedExportProgressState {
    /// Data-file pipeline state when the event comes from data-file scanning
    /// or writing. Metadata lifecycle events leave this empty.
    pub data_file_pipeline: Option<DataFilePipelineState>,
}

impl PackedExportProgressState {
    pub(crate) fn idle() -> Self {
        Self {
            data_file_pipeline: None,
        }
    }

    pub(crate) fn for_data_file_pipeline(state: &DataFilePipelineState) -> Self {
        Self {
            data_file_pipeline: Some(state.clone()),
        }
    }
}

/// Event emitted after all Parquet data files for one table have been written.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PackedExportDataWrittenEvent {
    /// Iceberg data-file descriptors that will be committed into the first
    /// append snapshot.
    pub descriptors: Vec<iceberg::spec::DataFile>,
    /// Aggregate statistics derived from `descriptors`.
    pub statistics: PackedExportTableStatistics,
}

/// Event emitted after the Iceberg table metadata JSON has been written.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PackedExportMetadataWrittenEvent {
    /// Persisted metadata JSON object.
    pub metadata_file: WrittenIcebergObject,
}

/// Publish progress event for one packed table export.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PackedExportProgressEvent {
    /// Low-level data-file scan/write pipeline progress.
    DataFilePipeline(DataFilePipelineEvent),
    /// All data files for the table have been written.
    DataWritten(PackedExportDataWrittenEvent),
    /// Table metadata JSON has been written.
    MetadataWritten(PackedExportMetadataWrittenEvent),
}

impl PackedExportProgressEvent {
    /// Return data-file timing facts for write-completion events.
    pub fn data_file_timing(&self) -> Option<&crate::PackedExportDataFileTiming> {
        match self {
            Self::DataFilePipeline(event) => event.data_file_timing(),
            Self::DataWritten(_) | Self::MetadataWritten(_) => None,
        }
    }
}

/// Callback shape for observing packed export publish progress.
pub type PackedExportProgressObserver =
    dyn FnMut(&PackedExportProgressState, &PackedExportProgressEvent) + Send + 'static;

pub(crate) struct PackedExportIo {
    object_dfs: Arc<dyn Dfs>,
    file_keys: HashMap<(u64, FileType), String>,
    master_key: MasterKey,
    txn_chunk_manager: OnceLock<TxnChunkManager>,
    #[cfg(any(test, feature = "testexport"))]
    preloaded_snaps: Option<Vec<SnapAccess>>,
}

macro_rules! panic_unsupported_packed_content_dfs {
    ($method:literal) => {
        panic!(
            "PackedExportIo only supports Dfs::read_file and Dfs::get_runtime for packed snapshot reads; {} must not be called",
            $method,
        )
    };
}

impl PackedExportIo {
    fn new(
        object_dfs: Arc<dyn Dfs>,
        file_keys: HashMap<(u64, FileType), String>,
        master_key: MasterKey,
    ) -> Self {
        Self {
            object_dfs,
            file_keys,
            master_key,
            txn_chunk_manager: OnceLock::new(),
            #[cfg(any(test, feature = "testexport"))]
            preloaded_snaps: None,
        }
    }

    #[cfg(any(test, feature = "testexport"))]
    fn with_snap_accesses(object_dfs: Arc<dyn Dfs>, snaps: Vec<SnapAccess>) -> Self {
        Self {
            object_dfs,
            file_keys: HashMap::new(),
            master_key: MasterKey::new(&[]),
            txn_chunk_manager: OnceLock::new(),
            preloaded_snaps: Some(snaps),
        }
    }

    pub(crate) async fn put_object(&self, object_key: String, data: Bytes) -> Result<()> {
        self.object_dfs
            .put_object(object_key.clone(), data, object_key.clone())
            .await
            .with_context(format_args!("failed to write object {object_key}"))
    }

    pub(crate) async fn write_parquet_object(
        &self,
        parquet: &IcebergParquetBytes,
        object_key: String,
    ) -> Result<IcebergDataFileFacts> {
        let file_size_bytes = u64::try_from(parquet.bytes.len()).with_context(format_args!(
            "failed to report size for iceberg parquet object {object_key}"
        ))?;
        self.put_object(object_key.clone(), parquet.bytes.clone())
            .await?;
        Ok(IcebergDataFileFacts {
            object_key,
            file_size_bytes,
            row_count: parquet.row_count,
        })
    }

    pub(crate) fn open_shard_reader(
        self: &Arc<Self>,
        read_ts: TimeStamp,
        meta: ShardMeta,
    ) -> Result<PackedSnapshotReader> {
        #[cfg(any(test, feature = "testexport"))]
        if self.preloaded_snaps.is_some() {
            return self.open_cached_snap_access_reader(read_ts, vec![meta]);
        }

        Ok(PackedSnapshotReader::from_change_sets(
            read_ts,
            vec![meta],
            self.snapshot_read_ctx(),
        ))
    }

    pub(crate) async fn open_shard_snapshot_range(
        self: &Arc<Self>,
        meta: ShardMeta,
        range: &TableRowKeyRange,
    ) -> Result<Option<PackedSnapshotRange>> {
        #[cfg(any(test, feature = "testexport"))]
        if self.preloaded_snaps.is_some() {
            let snap = self.preloaded_snap_access(&meta)?;
            return PackedSnapshotRange::from_covered_range(snap, range.start(), range.end())
                .map_err(|e| ErrorKind::RawMessage(e).into());
        }

        load_snapshot_range_from_change_set(
            &self.snapshot_read_ctx(),
            &meta,
            range.start(),
            range.end(),
        )
        .await
        .map_err(|e| ErrorKind::RawMessage(e).into())
    }

    pub(crate) async fn open_cached_schema_reader(
        self: &Arc<Self>,
        keyspace_id: u32,
        read_ts: TimeStamp,
        shard_metas: &[ShardMeta],
    ) -> Result<PackedSnapshotReader> {
        let (schema_start, schema_end) = schema_cache_range(keyspace_id);
        let metas = clipped_shard_scan_ranges(shard_metas, &schema_start, &schema_end)
            .into_iter()
            .map(clipped_shard_meta)
            .collect();

        #[cfg(any(test, feature = "testexport"))]
        if self.preloaded_snaps.is_some() {
            return self.open_cached_snap_access_reader(read_ts, metas);
        }

        PackedSnapshotReader::from_cached_change_sets(read_ts, metas, self.snapshot_read_ctx())
            .await
            .map_err(|e| ErrorKind::RawMessage(e).into())
    }

    fn snapshot_read_ctx(self: &Arc<Self>) -> kvengine::context::SnapCtx {
        let content_dfs: Arc<dyn Dfs> = self.clone();
        new_packed_snapshot_read_ctx(
            content_dfs,
            self.master_key.clone(),
            self.txn_chunk_manager().clone(),
        )
    }

    fn txn_chunk_manager(self: &Arc<Self>) -> &TxnChunkManager {
        self.txn_chunk_manager.get_or_init(|| {
            let content_dfs: Arc<dyn Dfs> = self.clone();
            new_packed_snapshot_txn_chunk_manager(content_dfs)
        })
    }

    #[cfg(any(test, feature = "testexport"))]
    fn open_cached_snap_access_reader(
        &self,
        read_ts: TimeStamp,
        metas: Vec<ShardMeta>,
    ) -> Result<PackedSnapshotReader> {
        let cached = metas
            .iter()
            .map(|meta| self.preloaded_snap_access(meta))
            .collect::<Result<Vec<_>>>()?;
        Ok(PackedSnapshotReader::from_cached_snapshots(read_ts, cached))
    }

    #[cfg(any(test, feature = "testexport"))]
    fn preloaded_snap_access(&self, meta: &ShardMeta) -> Result<SnapAccess> {
        let snaps = self.preloaded_snaps.as_ref().ok_or_else(|| {
            crate::Error::from(ErrorKind::RawMessage(
                "packed export test IO has no preloaded snapshots".to_string(),
            ))
        })?;
        snaps
            .iter()
            .find(|snap| snap.get_id() == meta.id)
            .cloned()
            .ok_or_else(|| {
                crate::Error::from(ErrorKind::RawMessage(format!(
                    "preloaded snapshot missing shard {}",
                    meta.id
                )))
            })
    }

    fn object_key(&self, file_id: u64, file_type: FileType) -> dfs::Result<&str> {
        self.file_keys
            .get(&(file_id, file_type))
            .map(|key| key.as_str())
            .ok_or_else(|| {
                dfs::Error::Other(format!(
                    "packed backup missing object key for file_id {}, file_type {}",
                    file_id, file_type as u32,
                ))
            })
    }
}

#[async_trait]
#[allow(clippy::diverging_sub_expression)]
impl Dfs for PackedExportIo {
    async fn exists(&self, _file_id: u64, _opts: Options) -> dfs::Result<bool> {
        panic_unsupported_packed_content_dfs!("exists")
    }

    async fn size(&self, _file_id: u64, _opts: Options) -> dfs::Result<u64> {
        panic_unsupported_packed_content_dfs!("size")
    }

    async fn read_file(&self, file_id: u64, opts: Options) -> dfs::Result<Bytes> {
        let key = self.object_key(file_id, opts.file_type)?.to_owned();
        self.object_dfs
            .get_object(key.clone(), key, GetObjectOptions::default())
            .await
    }

    async fn create(&self, _file_id: u64, _data: Bytes, _opts: Options) -> dfs::Result<()> {
        panic_unsupported_packed_content_dfs!("create")
    }

    async fn remove(&self, _file_id: u64, _file_len: Option<u64>, _opts: Options) {
        panic_unsupported_packed_content_dfs!("remove")
    }

    async fn permanently_remove(&self, _file_id: u64, _opts: Options) -> dfs::Result<()> {
        panic_unsupported_packed_content_dfs!("permanently_remove")
    }

    fn get_runtime(&self) -> &tokio::runtime::Runtime {
        self.object_dfs.get_runtime()
    }

    fn get_prefix(&self) -> String {
        panic_unsupported_packed_content_dfs!("get_prefix")
    }
}

impl PackedExportContext {
    /// Build the export context from one already-loaded packed backup.
    pub fn from_packed_backup(
        packed: &PackedBackup,
        dfs: Arc<dyn Dfs>,
        master_key: MasterKey,
    ) -> Self {
        Self::from_packed_backup_at(packed, dfs, master_key, TimeStamp::new(packed.backup_ts))
    }

    /// Build the export context from one already-loaded packed backup at a
    /// caller-chosen read ts.
    pub fn from_packed_backup_at(
        packed: &PackedBackup,
        dfs: Arc<dyn Dfs>,
        master_key: MasterKey,
        read_ts: TimeStamp,
    ) -> Self {
        let file_keys = packed
            .content_file_refs
            .iter()
            .filter_map(|file| {
                FileType::from_u8(file.file_type as u8)
                    .map(|file_type| ((file.file_id, file_type), file.file_abs_path.clone()))
            })
            .collect();
        let object_bucket = dfs.get_storage_name();
        let io = Arc::new(PackedExportIo::new(dfs, file_keys, master_key));
        let shard_metas = sorted_metas(
            packed
                .shards
                .iter()
                .map(|shard| ShardMeta::new(0, shard))
                .collect(),
        );
        Self {
            cluster_id: packed.cluster_id,
            keyspace_id: packed.keyspace_id,
            read_ts,
            io,
            shard_metas,
            object_bucket,
            warehouse_root: None,
            publish_progress_observer: None,
            memory_config: PackedExportMemoryConfig::default(),
        }
    }

    pub fn cluster_id(&self) -> u64 {
        self.cluster_id
    }

    pub fn keyspace_id(&self) -> u32 {
        self.keyspace_id
    }

    pub fn read_ts(&self) -> TimeStamp {
        self.read_ts
    }

    /// Set the warehouse root used by [`publish_table`](Self::publish_table).
    pub fn set_warehouse_root(&mut self, warehouse_root_object_key: impl AsRef<str>) -> Result<()> {
        self.warehouse_root = Some(self.object_location(warehouse_root_object_key.as_ref())?);
        Ok(())
    }

    fn warehouse_root(&self) -> Result<&ObjectLocation> {
        self.warehouse_root.as_ref().ok_or_else(|| {
            ErrorKind::RawMessage("packed export warehouse root has not been set".to_string())
                .into()
        })
    }

    /// Call `observer` as the table publish flow makes progress.
    ///
    /// This hook is observational: it runs from the packed publish pipeline's
    /// main async loop in event order and does not change the published Iceberg
    /// metadata. Callbacks should avoid slow work.
    pub fn set_publish_progress_observer(
        &mut self,
        observer: impl FnMut(&PackedExportProgressState, &PackedExportProgressEvent) + Send + 'static,
    ) {
        self.publish_progress_observer = Some(Box::new(observer));
    }

    /// Remove any table publish progress observer from this context.
    pub fn clear_publish_progress_observer(&mut self) {
        self.publish_progress_observer = None;
    }

    pub(crate) fn publish_progress_observer(
        &mut self,
    ) -> Option<&mut PackedExportProgressObserver> {
        self.publish_progress_observer.as_deref_mut()
    }

    /// Override packed export memory controls.
    pub fn set_memory_config(&mut self, memory_config: PackedExportMemoryConfig) -> Result<()> {
        memory_config.validate()?;
        self.memory_config = memory_config;
        Ok(())
    }

    pub(crate) fn memory_config(&self) -> PackedExportMemoryConfig {
        self.memory_config
    }

    pub(crate) fn emit_publish_progress(&mut self, event: PackedExportProgressEvent) {
        if let Some(observer) = self.publish_progress_observer.as_deref_mut() {
            observer(&PackedExportProgressState::idle(), &event);
        }
    }

    pub(crate) fn io(&self) -> Arc<PackedExportIo> {
        self.io.clone()
    }

    #[cfg(any(test, feature = "testexport"))]
    pub(crate) fn from_snap_accesses(
        keyspace_id: u32,
        read_ts: TimeStamp,
        object_dfs: Arc<dyn Dfs>,
        entries: Vec<(ShardMeta, SnapAccess)>,
    ) -> Self {
        let object_bucket = object_dfs.get_storage_name();
        let mut shard_metas = Vec::with_capacity(entries.len());
        let mut snaps = Vec::with_capacity(entries.len());
        for (meta, snap) in entries {
            shard_metas.push(meta);
            snaps.push(snap);
        }
        Self {
            cluster_id: 0,
            keyspace_id,
            read_ts,
            io: Arc::new(PackedExportIo::with_snap_accesses(object_dfs, snaps)),
            shard_metas: sorted_metas(shard_metas),
            object_bucket,
            warehouse_root: None,
            publish_progress_observer: None,
            memory_config: PackedExportMemoryConfig::default(),
        }
    }

    /// Resolve tables in this packed snapshot for which `filter` returns true.
    ///
    /// The filter receives each loaded TiDB database and table in schema order.
    pub async fn load_resolved_export_tables<F>(
        &mut self,
        filter: F,
    ) -> Result<Vec<ResolvedExportTable>>
    where
        F: FnMut(&DbInfo, &TableInfo) -> bool,
    {
        let mut filter = filter;
        let dbs = self.load_schema().await?;
        let mut resolved = Vec::new();
        for database in &dbs {
            for table_info in &database.tables {
                if filter(database, table_info) {
                    resolved.push(ResolvedExportTable {
                        database_id: database.id,
                        database_name: database.name.o.clone(),
                        table_info: table_info.clone(),
                        column_filter: Default::default(),
                    });
                }
            }
        }
        Ok(resolved)
    }

    /// Load all TiDB schema metadata visible in this packed snapshot.
    pub async fn load_schema(&mut self) -> Result<Vec<DbInfo>> {
        let keyspace_prefix = ApiV2::get_keyspace_prefix_by_id(self.keyspace_id());
        let reader = self
            .io
            .open_cached_schema_reader(self.keyspace_id, self.read_ts, &self.shard_metas)
            .await?;
        let scanner: Arc<dyn KvScanner> = Arc::new(reader);
        load_schema(scanner, &keyspace_prefix, self.read_ts)
            .await
            .map_err(|e| ErrorKind::RawMessage(e.to_string()))
            .map_err(Into::into)
    }

    /// Scan and decode one resolved table's visible values as columns.
    pub async fn scan_table_columns(
        &mut self,
        table: &ResolvedExportTable,
    ) -> Result<ExportColumns> {
        self.scan_table_columns_in_range(
            table,
            &TableRowKeyRange::for_table(self.keyspace_id(), &table.table_info),
        )
        .await
    }

    /// Scan, decode, and convert one resolved table to a single in-memory
    /// Iceberg columnar batch.
    pub async fn build_iceberg_table_batch(
        &mut self,
        table: &ResolvedExportTable,
    ) -> Result<IcebergColumnBatch> {
        let columns = self.scan_table_columns(table).await?;
        table.build_iceberg_table_batch(columns)
    }

    /// Scan and decode one table into shard-aligned Iceberg columnar batches.
    pub async fn build_iceberg_table_batches_by_shard(
        &mut self,
        table: &ResolvedExportTable,
    ) -> Result<Vec<IcebergColumnBatch>> {
        let range = TableRowKeyRange::for_table(self.keyspace_id(), &table.table_info);
        let mut batches = Vec::with_capacity(self.shard_count(&range).max(1));
        for shard_range in self.shard_scan_ranges(&range) {
            let columns = self
                .scan_table_columns_in_range(table, &shard_range)
                .await?;
            if columns
                .columns
                .first()
                .is_some_and(|c| !c.values.is_empty())
            {
                batches.push(table.build_iceberg_table_batch(columns)?);
            }
        }
        if batches.is_empty() {
            batches.push(table.build_iceberg_table_batch(table.empty_export_columns()?)?);
        }
        Ok(batches)
    }

    pub(crate) async fn scan_table_columns_in_range(
        &mut self,
        table: &ResolvedExportTable,
        range: &TableRowKeyRange,
    ) -> Result<ExportColumns> {
        scan_table_columns(
            self.io.clone(),
            self.read_ts,
            table.clone(),
            self.shard_scan_ranges_with_metas(range),
        )
        .await
    }

    pub(crate) fn shard_count(&self, range: &TableRowKeyRange) -> usize {
        clipped_shard_count(&self.shard_metas, range.start(), range.end())
    }

    pub(crate) fn shard_scan_ranges(&self, range: &TableRowKeyRange) -> Vec<TableRowKeyRange> {
        self.shard_scan_ranges_with_metas(range)
            .into_iter()
            .map(|(_, range)| range)
            .collect()
    }

    pub(crate) fn shard_metas(&self) -> &[ShardMeta] {
        &self.shard_metas
    }

    pub(crate) fn shard_scan_ranges_with_metas(
        &self,
        range: &TableRowKeyRange,
    ) -> Vec<(ShardMeta, TableRowKeyRange)> {
        clipped_shard_scan_ranges(&self.shard_metas, range.start(), range.end())
            .into_iter()
            .map(|(meta, start, end)| (meta, TableRowKeyRange::from_bounds(start, end)))
            .collect()
    }

    pub(crate) fn object_location(&self, object_key: &str) -> Result<ObjectLocation> {
        ObjectLocation::from_s3_key(&self.object_bucket, object_key)
    }

    pub(crate) fn object_location_from_location(&self, location: &str) -> Result<ObjectLocation> {
        ObjectLocation::from_location_for_s3_bucket(&self.object_bucket, location)
    }

    pub(crate) async fn put_object(&mut self, object_key: String, data: Bytes) -> Result<()> {
        self.io.put_object(object_key, data).await
    }

    #[cfg(test)]
    pub(crate) async fn read_content_file(
        &mut self,
        file_id: u64,
        opts: Options,
    ) -> dfs::Result<Bytes> {
        self.io.read_file(file_id, opts).await
    }

    pub(crate) fn describe_data_file(
        &self,
        facts: &IcebergDataFileFacts,
    ) -> Result<iceberg::spec::DataFile> {
        let location = self.object_location(&facts.object_key)?;
        facts.describe_at_location(location.location())
    }

    /// Scan and publish one resolved table as a brand-new Iceberg table under
    /// the configured warehouse root.
    pub async fn publish_table(
        &mut self,
        table: &ResolvedExportTable,
    ) -> Result<PublishedIcebergTableFacts> {
        let table_location = table.table_location_under(self.warehouse_root()?)?;
        self.publish_table_at_location(table, table_location).await
    }
}

async fn scan_table_columns(
    io: Arc<PackedExportIo>,
    read_ts: TimeStamp,
    table: ResolvedExportTable,
    shard_ranges: Vec<(ShardMeta, TableRowKeyRange)>,
) -> Result<ExportColumns> {
    let row_schema = table.row_schema()?;
    let mut columns = ExportColumns::from_schema_with_capacity(&row_schema, 0);
    for (meta, range) in shard_ranges {
        let Some(snapshot_range) = io.open_shard_snapshot_range(meta, &range).await? else {
            continue;
        };
        struct AppendToColumnsVisitor<'a> {
            columns: &'a mut ExportColumns,
        }

        #[async_trait::async_trait]
        impl crate::row_schema::DecodedColumnBatchVisitor for AppendToColumnsVisitor<'_> {
            fn next_decode_batch_rows(&mut self) -> usize {
                8192
            }

            async fn visit_decoded_column_batch(&mut self, batch: ExportColumns) -> Result<bool> {
                self.columns.append_decoded_batch(batch)?;
                Ok(true)
            }
        }

        let mut visitor = AppendToColumnsVisitor {
            columns: &mut columns,
        };
        row_schema
            .visit_snapshot_range_decoded_batches(
                read_ts,
                snapshot_range.snap,
                &snapshot_range.start,
                &snapshot_range.end,
                &mut visitor,
            )
            .await?;
    }
    Ok(columns)
}

fn schema_cache_range(keyspace_id: u32) -> (Vec<u8>, Vec<u8>) {
    let mut start = ApiV2::get_keyspace_prefix_by_id(keyspace_id);
    start.push(b'm');
    let mut end = ApiV2::get_keyspace_prefix_by_id(keyspace_id);
    end.push(b'n');
    (start, end)
}

fn clipped_shard_meta((mut meta, start, end): (ShardMeta, Vec<u8>, Vec<u8>)) -> ShardMeta {
    meta.range.outer_start = Bytes::from(start);
    meta.range.outer_end = Bytes::from(end);
    meta
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Mutex};

    use api_version::ApiV2;
    use bytes::Bytes;
    use cloud_encryption::MasterKey;
    use iceberg::spec::PrimitiveType as IcebergSpecPrimitiveType;
    use kvengine::{
        ShardMeta, UserMeta, WRITE_CF, WriteBatch,
        dfs::{Dfs, FileType, InMemFs, Options},
        test_engine::{KEYSPACE_ID, new_test_engine_api_v2},
    };
    use kvenginepb::PackedBackup;
    use schema::KvScanner;
    use tidb_query_datatype::{
        codec::{
            Datum, datum,
            table::{append_common_handle_row_key, append_row_key, encode_row_key},
        },
        expr::EvalContext,
    };
    use txn_types::TimeStamp;

    use super::*;
    use crate::{export::TableRowKeyRange, snapshot_reader::PackedSnapshotReader, test_util::*};

    #[test]
    fn packed_export_context_uses_packed_backup_snapshot_reader() {
        let keyspace_start = ApiV2::get_keyspace_prefix_by_id(KEYSPACE_ID);
        let mut mid = keyspace_start.clone();
        mid.extend_from_slice(b"m");
        let keyspace_end = ApiV2::get_keyspace_end_by_id(KEYSPACE_ID);
        let mut packed = PackedBackup::new();
        packed.keyspace_id = KEYSPACE_ID;
        packed.backup_ts = 123;
        packed
            .shards
            .push(test_packed_shard(11, keyspace_start.clone(), mid.clone()));
        packed
            .shards
            .push(test_packed_shard(12, mid.clone(), keyspace_end.clone()));

        let dfs: Arc<dyn Dfs> = Arc::new(InMemFs::new());
        let ctx = PackedExportContext::from_packed_backup_at(
            &packed,
            dfs,
            MasterKey::new(&[7u8; 32]),
            TimeStamp::new(99),
        );

        assert_eq!(ctx.keyspace_id(), KEYSPACE_ID);
        assert_eq!(ctx.read_ts(), TimeStamp::new(99));
        assert_eq!(
            ctx.shard_count(&TableRowKeyRange::from_bounds(keyspace_start, keyspace_end)),
            2
        );
    }

    #[test]
    fn packed_content_dfs_uses_only_recorded_file_ref_paths() {
        let stripped_key = "tpcc300/7628844331459966093/75/06763e214b4c001f.sst";
        let recorded_key = format!("backup/{stripped_key}");
        let inner = Arc::new(MockObjectDfs::new());
        inner.insert_object(&recorded_key, Bytes::from_static(b"recorded-path"));
        inner.insert_object(stripped_key, Bytes::from_static(b"stripped-path"));

        let mut packed = PackedBackup::new();
        let mut file_ref = kvenginepb::FileRef::new();
        file_ref.file_id = 7;
        file_ref.file_type = FileType::Sst as u32;
        file_ref.file_abs_path = recorded_key.clone();
        packed.content_file_refs.push(file_ref);

        let mut ctx = PackedExportContext::from_packed_backup(
            &packed,
            inner.clone(),
            MasterKey::new(&[7u8; 32]),
        );
        let data = inner
            .get_runtime()
            .block_on(ctx.read_content_file(
                7,
                Options {
                    file_type: FileType::Sst,
                    ..Default::default()
                },
            ))
            .unwrap();

        assert_eq!(data, Bytes::from_static(b"recorded-path"));
    }

    #[test]
    fn packed_content_dfs_requires_a_recorded_file_ref_path() {
        let inner = Arc::new(MockObjectDfs::new());
        let derived_key = inner.file_key(7, FileType::Sst);
        inner.insert_object(&derived_key, Bytes::from_static(b"derived-path"));

        let mut ctx = PackedExportContext::from_packed_backup(
            &PackedBackup::new(),
            inner.clone(),
            MasterKey::new(&[7u8; 32]),
        );
        let err = inner
            .get_runtime()
            .block_on(ctx.read_content_file(
                7,
                Options {
                    file_type: FileType::Sst,
                    ..Default::default()
                },
            ))
            .unwrap_err();

        match err {
            dfs::Error::Other(msg) => assert!(msg.contains("packed backup missing object key")),
            other => panic!("unexpected error: {other:?}"),
        }
    }

    #[test]
    fn scan_table_row_key_range_from_snapshot() {
        let table_id = 42;
        let other_table_id = 43;
        let (engine, applier_tx) = new_test_engine_api_v2();
        let mut common_handle_row_key = ApiV2::get_keyspace_prefix_by_id(KEYSPACE_ID);
        let common_handle = datum::encode_key(
            &mut EvalContext::default(),
            &[Datum::Bytes(b"tenant-a".to_vec())],
        )
        .unwrap();
        append_common_handle_row_key(&mut common_handle_row_key, table_id, &common_handle).unwrap();
        let mut other_table_row_key = ApiV2::get_keyspace_prefix_by_id(KEYSPACE_ID);
        append_row_key(&mut other_table_row_key, other_table_id, 7).unwrap();

        let mut wb = WriteBatch::default();
        wb.reset(1);
        let user_meta = UserMeta::new(1, 1).to_array();
        wb.put(
            WRITE_CF,
            &common_handle_row_key,
            b"row-42",
            0,
            &user_meta,
            1,
        );
        wb.put(WRITE_CF, &other_table_row_key, b"row-43", 0, &user_meta, 1);
        write_data(wb, &applier_tx);

        let shard = engine.get_shard(1).unwrap();
        let snap = shard.new_snap_access();
        let meta = ShardMeta::new(1, &snap.display());
        let reader =
            PackedSnapshotReader::from_snap_accesses(TimeStamp::new(1), vec![(meta, snap)]);

        let mut broad_start = ApiV2::get_keyspace_prefix_by_id(KEYSPACE_ID);
        broad_start.extend_from_slice(&encode_row_key(table_id, i64::MIN));
        let broad_pairs = block_on(<PackedSnapshotReader as KvScanner>::scan(
            &reader,
            &broad_start,
            &ApiV2::get_keyspace_end_by_id(KEYSPACE_ID),
            TimeStamp::new(1),
        ))
        .unwrap();

        let (start, end) = TableRowKeyRange::new(KEYSPACE_ID, table_id).into_bounds();
        let pairs = block_on(<PackedSnapshotReader as KvScanner>::scan(
            &reader,
            &start,
            &end,
            TimeStamp::new(1),
        ))
        .unwrap();

        assert_eq!(
            broad_pairs,
            vec![
                (common_handle_row_key.clone(), b"row-42".to_vec()),
                (other_table_row_key, b"row-43".to_vec()),
            ]
        );
        assert_eq!(pairs, vec![(common_handle_row_key, b"row-42".to_vec())]);
    }

    #[test]
    fn scan_export_table_columns_from_snapshot() {
        let mut fixture = SnapshotOrdersFixture::new(true);
        let columns = fixture.scan_order_columns();

        assert_eq!(
            export_column_names(&columns),
            vec!["id".to_owned(), "name".to_owned()]
        );
        assert_eq!(columns.columns[0].values.len(), 1);
        assert_eq!(columns.columns[0].values, vec![Datum::I64(7)]);
        assert_eq!(
            columns.columns[1].values,
            vec![Datum::Bytes(b"alice".to_vec())]
        );

        let filtered_table = fixture.resolve_orders().with_column_ids([2]).unwrap();
        let filtered_columns = block_on(fixture.ctx.scan_table_columns(&filtered_table)).unwrap();
        assert_eq!(
            export_column_names(&filtered_columns),
            vec!["name".to_owned()]
        );
        assert_eq!(
            filtered_columns.columns[0].values,
            vec![Datum::Bytes(b"alice".to_vec())]
        );
    }

    #[test]
    fn build_iceberg_table_batch_from_packed_export_context() {
        let mut fixture = SnapshotOrdersFixture::new(false);
        let observed_timings = Arc::new(Mutex::new(Vec::new()));
        fixture.ctx.set_publish_progress_observer({
            let observed_timings = observed_timings.clone();
            move |_state, event| {
                if let Some(timing) = event.data_file_timing() {
                    observed_timings.lock().unwrap().push(timing.clone());
                }
            }
        });
        let batch = fixture.build_orders_batch();
        let published = fixture.publish_orders_under("warehouse");
        fixture.ctx.clear_publish_progress_observer();
        let observed_timings = observed_timings.lock().unwrap().clone();

        assert_eq!(batch.database_name, "Analytics");
        assert_eq!(batch.table_name, "Orders");
        assert_eq!(
            iceberg_fields(&batch),
            vec![
                test_iceberg_field(1, "id", true, IcebergSpecPrimitiveType::Long),
                test_iceberg_field(2, "name", false, IcebergSpecPrimitiveType::String),
            ]
        );
        assert_eq!(batch.row_count(), 1);
        assert_eq!(batch.columns[0].values, vec![Datum::I64(7)]);
        assert_eq!(
            batch.columns[1].values,
            vec![Datum::Bytes(b"alice".to_vec())]
        );
        assert_eq!(observed_timings.len(), 1);
        assert_eq!(observed_timings[0].row_count, 1);
        assert!(
            published
                .metadata_file
                .object_key
                .starts_with("warehouse/analytics/orders/metadata/00000-")
        );
        assert_eq!(
            published.metadata_file.location,
            format!("s3://mock-bucket/{}", published.metadata_file.object_key)
        );
    }
}
