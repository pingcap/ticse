// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    collections::HashMap,
    sync::{Arc, OnceLock},
};

use api_version::ApiV2;
use async_trait::async_trait;
use bytes::{Buf, Bytes};
use cloud_encryption::{EncryptionKeyManager, MasterKey};
use engine_traits::GetObjectOptions;
use kvengine::{
    ShardMeta, SnapAccess,
    context::{IaCtx, PrepareType, SnapCtx, new_meta_file_cache},
    dfs::{self, Dfs, FileType, Options},
    table::{
        columnar::ColumnarMetaCache,
        fts::{FtsCache, FtsDeltaCache},
        sstable::BlockCache,
    },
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
    ErrorKind, IcebergDataFileFacts, IcebergParquetBytes, PublishedIcebergTableFacts,
    ResolvedExportTable, Result, ResultContext,
    iceberg_files::{
        data::{DataFilePipelineEvent, DataFilePipelineState},
        metadata::{
            ObjectLocation, PackedExportTableStatistics, TableExportContext, WrittenIcebergObject,
        },
    },
    snapshot_reader::{
        PackedSnapshotRange, PackedSnapshotReader, new_packed_snapshot_txn_chunk_manager,
        sorted_metas,
    },
    utils::{Range, RangeRef},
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
    io: Arc<PackedExportIo>,
    shard_metas: Vec<ShardMeta>,
    config: PackedExportContextConfig,
}

/// Construction-time settings for packed-to-Iceberg export contexts.
pub struct PackedExportContextConfig {
    /// Snapshot timestamp used for schema and table scans.
    pub read_ts: TimeStamp,
    /// Master key used to read encrypted packed backup content.
    pub master_key: MasterKey,
    /// Object-store key used by [`PackedExportContext::publish_table`] as the
    /// warehouse root.
    pub warehouse_root_object_key: String,
    /// Bytes counted as the packed export memory budget.
    pub memory_budget_bytes: usize,
    /// Stop spawning new read tasks once budget usage is above this ratio.
    pub read_task_spawn_threshold: f64,
    /// Maximum approximate in-memory Arrow batch bytes before starting another
    /// Parquet data file for the same shard scan.
    pub max_arrow_batch_size_bytes: usize,
    /// Observer called as the table publish flow makes progress.
    ///
    /// This hook is observational: it runs from the packed publish pipeline's
    /// main async loop in event order and does not change the published Iceberg
    /// metadata. Callbacks should avoid slow work.
    pub publish_progress_observer: Box<PackedExportProgressObserver>,
}

impl Default for PackedExportContextConfig {
    fn default() -> Self {
        Self {
            read_ts: TimeStamp::zero(),
            master_key: MasterKey::new(&[]),
            warehouse_root_object_key: String::new(),
            memory_budget_bytes: default_memory_budget_bytes(),
            read_task_spawn_threshold: 0.35,
            max_arrow_batch_size_bytes: default_max_arrow_batch_size_bytes(),
            publish_progress_observer: nop_publish_progress_observer(),
        }
    }
}

impl PackedExportContextConfig {
    /// Validate memory and batching controls before constructing an export
    /// context.
    pub fn validate(&self) -> Result<()> {
        if self.memory_budget_bytes == 0 {
            return Err(invalid_config(
                "memory_budget_bytes",
                "must be greater than zero",
            ));
        }
        if !(0.0..=1.0).contains(&self.read_task_spawn_threshold) {
            return Err(invalid_config(
                "read_task_spawn_threshold",
                format!(
                    "must be in [0.0, 1.0], got {}",
                    self.read_task_spawn_threshold
                ),
            ));
        }
        if self.max_arrow_batch_size_bytes == 0 {
            return Err(invalid_config(
                "max_arrow_batch_size_bytes",
                "must be greater than zero",
            ));
        }
        Ok(())
    }
}

fn invalid_config(name: &'static str, reason: impl Into<String>) -> crate::Error {
    ErrorKind::InvalidPackedExportConfig {
        name,
        reason: reason.into(),
    }
    .into()
}

const fn default_max_arrow_batch_size_bytes() -> usize {
    128 * 1024 * 1024
}

fn default_memory_budget_bytes() -> usize {
    usize::try_from(SysQuota::memory_limit_in_bytes() / 2)
        .unwrap_or(usize::MAX)
        .max(1)
}

/// Runtime state attached to one packed export progress event.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PackedExportProgressState {
    /// Data-file pipeline state when the event comes from data-file scanning
    /// or writing.
    DataFilePipeline(DataFilePipelineState),
    /// Metadata lifecycle event outside the data-file pipeline.
    Idle,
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

fn nop_publish_progress_observer() -> Box<PackedExportProgressObserver> {
    Box::new(|_, _| {})
}

pub(crate) struct PackedExportIo {
    object_dfs: Arc<dyn Dfs>,
    object_bucket: String,
    file_keys: HashMap<(u64, FileType), String>,
    master_key: MasterKey,
    encryption_key_manager: Arc<EncryptionKeyManager>,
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
        let object_bucket = object_dfs.get_storage_name();
        Self {
            object_dfs,
            object_bucket,
            file_keys,
            master_key,
            encryption_key_manager: Arc::new(EncryptionKeyManager::new()),
            txn_chunk_manager: OnceLock::new(),
            #[cfg(any(test, feature = "testexport"))]
            preloaded_snaps: None,
        }
    }

    #[cfg(any(test, feature = "testexport"))]
    fn with_snap_accesses(object_dfs: Arc<dyn Dfs>, snaps: Vec<SnapAccess>) -> Self {
        let object_bucket = object_dfs.get_storage_name();
        Self {
            object_dfs,
            object_bucket,
            file_keys: HashMap::new(),
            master_key: MasterKey::new(&[]),
            encryption_key_manager: Arc::new(EncryptionKeyManager::new()),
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

    pub(crate) fn object_location(&self, object_key: &str) -> Result<ObjectLocation> {
        ObjectLocation::from_s3_key(&self.object_bucket, object_key)
    }

    pub(crate) fn object_location_from_location(&self, location: &str) -> Result<ObjectLocation> {
        ObjectLocation::from_location_for_s3_bucket(&self.object_bucket, location)
    }

    pub(crate) fn describe_data_file(
        &self,
        facts: &IcebergDataFileFacts,
    ) -> Result<iceberg::spec::DataFile> {
        let location = self.object_location(&facts.object_key)?;
        facts.describe_at_location(location.location())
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

    #[allow(dead_code)]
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
        range: &Range,
    ) -> Result<Option<PackedSnapshotRange>> {
        #[cfg(any(test, feature = "testexport"))]
        if self.preloaded_snaps.is_some() {
            let snap = self.preloaded_snap_access(&meta)?;
            return PackedSnapshotRange::from_covered_range(snap, range.as_range_ref())
                .map_err(|e| ErrorKind::RawMessage(e).into());
        }

        let snap_ctx = self.snapshot_read_ctx();
        let write_cf_only = meta.columnar_table_ids.is_empty() && !meta.schema.is_valid();
        let tag = format!("packed_snapshot_reader_{}", meta.tag());
        let snap =
            SnapAccess::from_change_set(&tag, &snap_ctx, meta.to_change_set(), write_cf_only)
                .await
                .map_err(|e| {
                    ErrorKind::RawMessage(format!(
                        "failed to load snapshot for shard {}: {e}",
                        meta.id
                    ))
                })?;
        PackedSnapshotRange::from_covered_range(snap, range.as_range_ref())
            .map_err(|e| ErrorKind::RawMessage(e).into())
    }

    pub(crate) async fn open_cached_schema_reader(
        self: &Arc<Self>,
        keyspace_id: u32,
        read_ts: TimeStamp,
        shard_metas: &[ShardMeta],
    ) -> Result<PackedSnapshotReader> {
        let (schema_start, schema_end) = schema_cache_range(keyspace_id);
        let schema_range = RangeRef::new(&schema_start, &schema_end);
        let metas = overlapping_shard_metas(shard_metas, schema_range)
            .cloned()
            .collect();

        #[cfg(any(test, feature = "testexport"))]
        if self.preloaded_snaps.is_some() {
            return self.open_cached_snap_access_reader(read_ts, metas);
        }

        PackedSnapshotReader::from_cached_change_sets(read_ts, metas, self.snapshot_read_ctx())
            .await
            .map_err(|e| ErrorKind::RawMessage(e).into())
    }

    fn snapshot_read_ctx(self: &Arc<Self>) -> SnapCtx {
        let dfs: Arc<dyn Dfs> = self.clone();
        SnapCtx {
            dfs,
            master_key: self.master_key.clone(),
            block_cache: BlockCache::None,
            vector_index_cache: None,
            columnar_file_cache: None,
            fts_cache: FtsCache::disabled(),
            fts_delta_cache: FtsDeltaCache::disabled(),
            schema_files: None,
            txn_chunk_manager: self.txn_chunk_manager().clone(),
            ia_ctx: IaCtx::Disabled,
            prepare_type: PrepareType::All,
            read_columnar: true,
            meta_file_cache: new_meta_file_cache(1024),
            columnar_meta_cache: ColumnarMetaCache::default(),
            encryption_key_manager: self.encryption_key_manager.clone(),
        }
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
    pub fn new(
        packed: &PackedBackup,
        dfs: Arc<dyn Dfs>,
        config: PackedExportContextConfig,
    ) -> Result<Self> {
        config.validate()?;
        let file_keys = packed
            .content_file_refs
            .iter()
            .filter_map(|file| {
                FileType::from_u8(file.file_type as u8)
                    .map(|file_type| ((file.file_id, file_type), file.file_abs_path.clone()))
            })
            .collect();
        let io = Arc::new(PackedExportIo::new(
            dfs,
            file_keys,
            config.master_key.clone(),
        ));
        let shard_metas = sorted_metas(
            packed
                .shards
                .iter()
                .map(|shard| ShardMeta::new(0, shard))
                .collect(),
        );
        Ok(Self {
            cluster_id: packed.cluster_id,
            keyspace_id: packed.keyspace_id,
            io,
            shard_metas,
            config,
        })
    }

    pub fn cluster_id(&self) -> u64 {
        self.cluster_id
    }

    pub fn keyspace_id(&self) -> u32 {
        self.keyspace_id
    }

    pub fn read_ts(&self) -> TimeStamp {
        self.config.read_ts
    }

    pub(crate) fn io(&self) -> Arc<PackedExportIo> {
        self.io.clone()
    }

    #[cfg(any(test, feature = "testexport"))]
    pub(crate) fn replace_publish_progress_observer_for_test(
        &mut self,
        observer: impl FnMut(&PackedExportProgressState, &PackedExportProgressEvent) + Send + 'static,
    ) {
        self.config.publish_progress_observer = Box::new(observer);
    }

    #[cfg(any(test, feature = "testexport"))]
    pub(crate) fn reset_publish_progress_observer_for_test(&mut self) {
        self.config.publish_progress_observer = nop_publish_progress_observer();
    }

    #[cfg(any(test, feature = "testexport"))]
    pub(crate) fn from_snap_accesses(
        keyspace_id: u32,
        object_dfs: Arc<dyn Dfs>,
        config: PackedExportContextConfig,
        entries: Vec<(ShardMeta, SnapAccess)>,
    ) -> Result<Self> {
        config.validate()?;
        let mut shard_metas = Vec::with_capacity(entries.len());
        let mut snaps = Vec::with_capacity(entries.len());
        for (meta, snap) in entries {
            shard_metas.push(meta);
            snaps.push(snap);
        }
        let io = Arc::new(PackedExportIo::with_snap_accesses(object_dfs, snaps));
        Ok(Self {
            cluster_id: 0,
            keyspace_id,
            io,
            shard_metas: sorted_metas(shard_metas),
            config,
        })
    }

    /// Resolve tables in this packed snapshot for which `filter` returns true.
    ///
    /// The filter receives each loaded TiDB database and table in schema order.
    pub async fn load_resolved_export_tables<F>(
        &mut self,
        mut filter: F,
    ) -> Result<Vec<ResolvedExportTable>>
    where
        F: FnMut(&DbInfo, &TableInfo) -> bool,
    {
        let dbs = self.load_schema().await?;
        Ok(dbs
            .iter()
            .flat_map(|database| {
                database
                    .tables
                    .iter()
                    .map(move |table_info| (database, table_info))
            })
            .filter(|&(database, table_info)| filter(database, table_info))
            .map(|(database, table_info)| ResolvedExportTable {
                database_id: database.id,
                database_name: database.name.o.clone(),
                table_info: table_info.clone(),
                column_filter: Default::default(),
            })
            .collect())
    }

    /// Load all TiDB schema metadata visible in this packed snapshot.
    pub async fn load_schema(&mut self) -> Result<Vec<DbInfo>> {
        let keyspace_prefix = ApiV2::get_keyspace_prefix_by_id(self.keyspace_id());
        let reader = self
            .io
            .open_cached_schema_reader(self.keyspace_id, self.read_ts(), &self.shard_metas)
            .await?;
        let scanner: Arc<dyn KvScanner> = Arc::new(reader);
        load_schema(scanner, &keyspace_prefix, self.read_ts())
            .await
            .map_err(|e| ErrorKind::RawMessage(e.to_string()))
            .map_err(Into::into)
    }

    pub(crate) fn shard_count(&self, range: &Range) -> usize {
        let range = range.as_range_ref();
        if range.is_empty() {
            return 0;
        }
        overlapping_shard_metas(&self.shard_metas, range).count()
    }

    pub(crate) fn shard_scan_ranges_with_metas(&self, range: &Range) -> Vec<(ShardMeta, Range)> {
        let range = range.as_range_ref();
        overlapping_shard_metas(&self.shard_metas, range)
            .filter_map(|meta| {
                let start = meta.range.outer_start.chunk().max(range.start());
                let end = meta.range.outer_end.chunk().min(range.end());
                (start < end).then(|| (meta.clone(), RangeRef::new(start, end).to_owned()))
            })
            .collect()
    }

    /// Scan and publish one resolved table as a brand-new Iceberg table under
    /// the configured warehouse root.
    pub async fn publish_table(
        &mut self,
        table: &ResolvedExportTable,
    ) -> Result<PublishedIcebergTableFacts> {
        let warehouse_root = self
            .io
            .object_location(&self.config.warehouse_root_object_key)?;
        let table_location = table.table_location_under(&warehouse_root)?;
        self.publish_table_at_location(table, table_location).await
    }

    pub(crate) async fn publish_table_at_location(
        &mut self,
        table: &ResolvedExportTable,
        table_location: ObjectLocation,
    ) -> Result<PublishedIcebergTableFacts> {
        let range = Range::of_table(self.keyspace_id(), &table.table_info);
        let shard_scan_ranges = self.shard_scan_ranges_with_metas(&range);
        self.table_export_context(table.clone(), table_location, shard_scan_ranges)?
            .export_table()
            .await
    }

    pub(crate) fn table_export_context(
        &mut self,
        table: ResolvedExportTable,
        table_location: ObjectLocation,
        shard_scan_ranges: Vec<(ShardMeta, Range)>,
    ) -> Result<TableExportContext<'_>> {
        TableExportContext::new(
            self.io(),
            self.cluster_id(),
            &mut self.config,
            table,
            table_location,
            shard_scan_ranges,
        )
    }
}

fn schema_cache_range(keyspace_id: u32) -> (Vec<u8>, Vec<u8>) {
    let mut start = ApiV2::get_keyspace_prefix_by_id(keyspace_id);
    start.push(b'm');
    let mut end = ApiV2::get_keyspace_prefix_by_id(keyspace_id);
    end.push(b'n');
    (start, end)
}

fn overlapping_shard_metas<'a>(
    metas: &'a [ShardMeta],
    range: RangeRef<'a>,
) -> impl Iterator<Item = &'a ShardMeta> + 'a {
    let idx = if range.is_empty() {
        metas.len()
    } else {
        metas.partition_point(|meta| meta.range.outer_end.chunk() <= range.start())
    };
    metas[idx..]
        .iter()
        .take_while(move |meta| meta.range.outer_start.chunk() < range.end())
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Mutex};

    use api_version::ApiV2;
    use arrow_array::{Array, Int64Array, StringArray};
    use bytes::Bytes;
    use cloud_encryption::MasterKey;
    use kvengine::{
        UserMeta, WRITE_CF, WriteBatch,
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
    use crate::{snapshot_reader::PackedSnapshotReader, test_util::*, utils::Range};

    #[test]
    fn packed_export_context_config_rejects_invalid_memory_limits() {
        PackedExportContextConfig::default().validate().unwrap();

        let mut zero_memory_budget = PackedExportContextConfig::default();
        zero_memory_budget.memory_budget_bytes = 0;
        assert!(matches!(
            zero_memory_budget.validate().unwrap_err().kind(),
            ErrorKind::InvalidPackedExportConfig {
                name: "memory_budget_bytes",
                ..
            }
        ));

        let mut invalid_spawn_threshold = PackedExportContextConfig::default();
        invalid_spawn_threshold.read_task_spawn_threshold = 1.1;
        assert!(matches!(
            invalid_spawn_threshold.validate().unwrap_err().kind(),
            ErrorKind::InvalidPackedExportConfig {
                name: "read_task_spawn_threshold",
                ..
            }
        ));

        let mut zero_arrow_batch = PackedExportContextConfig::default();
        zero_arrow_batch.max_arrow_batch_size_bytes = 0;
        assert!(matches!(
            zero_arrow_batch.validate().unwrap_err().kind(),
            ErrorKind::InvalidPackedExportConfig {
                name: "max_arrow_batch_size_bytes",
                ..
            }
        ));
    }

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
        let ctx = PackedExportContext::new(
            &packed,
            dfs,
            PackedExportContextConfig {
                read_ts: TimeStamp::new(99),
                master_key: MasterKey::new(&[7u8; 32]),
                warehouse_root_object_key: "warehouse".to_owned(),
                ..Default::default()
            },
        )
        .unwrap();

        assert_eq!(ctx.keyspace_id(), KEYSPACE_ID);
        assert_eq!(ctx.read_ts(), TimeStamp::new(99));
        assert_eq!(
            ctx.shard_count(&Range::from_bounds(keyspace_start, keyspace_end)),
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

        let ctx = PackedExportContext::new(
            &packed,
            inner.clone(),
            PackedExportContextConfig {
                read_ts: TimeStamp::new(packed.backup_ts),
                master_key: MasterKey::new(&[7u8; 32]),
                warehouse_root_object_key: "warehouse".to_owned(),
                ..Default::default()
            },
        )
        .unwrap();
        let data = inner
            .get_runtime()
            .block_on(ctx.io().read_file(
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

        let ctx = PackedExportContext::new(
            &PackedBackup::new(),
            inner.clone(),
            PackedExportContextConfig {
                read_ts: TimeStamp::new(0),
                master_key: MasterKey::new(&[7u8; 32]),
                warehouse_root_object_key: "warehouse".to_owned(),
                ..Default::default()
            },
        )
        .unwrap();
        let err = inner
            .get_runtime()
            .block_on(ctx.io().read_file(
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
        let reader = PackedSnapshotReader::from_cached_snapshots(TimeStamp::new(1), vec![snap]);

        let mut broad_start = ApiV2::get_keyspace_prefix_by_id(KEYSPACE_ID);
        broad_start.extend_from_slice(&encode_row_key(table_id, i64::MIN));
        let broad_pairs = block_on(<PackedSnapshotReader as KvScanner>::scan(
            &reader,
            &broad_start,
            &ApiV2::get_keyspace_end_by_id(KEYSPACE_ID),
            TimeStamp::new(1),
        ))
        .unwrap();

        let (start, end) = Range::of(KEYSPACE_ID, table_id).into_bounds();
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
    fn scan_export_table_arrow_batch_from_snapshot() {
        let mut fixture = SnapshotOrdersFixture::new(true);
        let table = fixture.resolve_orders();
        let range = Range::of_table(fixture.ctx.keyspace_id(), &table.table_info);
        let batch = block_on(scan_table_arrow_batch_in_range(
            &fixture.ctx,
            &table,
            &range,
        ))
        .unwrap();
        let record_batch = batch.record_batch();

        assert_eq!(record_batch.num_columns(), 2);
        assert_eq!(record_batch.num_rows(), 1);
        let ids = record_batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let names = record_batch
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(ids.value(0), 7);
        assert_eq!(names.value(0), "alice");

        let filtered_table = fixture
            .resolve_orders()
            .with_column_names(["name"])
            .unwrap();
        let filtered_range = Range::of_table(fixture.ctx.keyspace_id(), &filtered_table.table_info);
        let filtered_batch = block_on(scan_table_arrow_batch_in_range(
            &fixture.ctx,
            &filtered_table,
            &filtered_range,
        ))
        .unwrap();
        let filtered_record_batch = filtered_batch.record_batch();
        assert_eq!(filtered_record_batch.num_columns(), 1);
        assert_eq!(filtered_record_batch.num_rows(), 1);
        let filtered_names = filtered_record_batch
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(filtered_names.value(0), "alice");
    }

    #[test]
    fn publish_iceberg_table_from_packed_export_context() {
        let mut fixture = SnapshotOrdersFixture::new(false);
        let observed_timings = Arc::new(Mutex::new(Vec::new()));
        let observed_executor_rows = Arc::new(Mutex::new(Vec::new()));
        fixture.ctx.replace_publish_progress_observer_for_test({
            let observed_timings = observed_timings.clone();
            let observed_executor_rows = observed_executor_rows.clone();
            move |_state, event| {
                if let Some(timing) = event.data_file_timing() {
                    observed_timings.lock().unwrap().push(timing.clone());
                }
                if let PackedExportProgressEvent::DataFilePipeline(
                    DataFilePipelineEvent::ScannedBatch(event),
                ) = event
                {
                    observed_executor_rows
                        .lock()
                        .unwrap()
                        .push(event.executor_stats.summary_per_executor[0].num_produced_rows);
                }
            }
        });
        let table = fixture.resolve_orders();
        let published = fixture.publish_orders_under("warehouse");
        fixture.ctx.reset_publish_progress_observer_for_test();
        let observed_timings = observed_timings.lock().unwrap().clone();
        let observed_executor_rows = observed_executor_rows.lock().unwrap().clone();

        assert_exported_parquet_matches_rows(
            fixture.object_dfs.as_ref(),
            &published.metadata_file.object_key,
            &table.table_info,
            &[vec![Datum::I64(7), Datum::Bytes(b"alice".to_vec())]],
        );
        assert_eq!(observed_timings.len(), 1);
        assert_eq!(observed_timings[0].row_count, 1);
        assert_eq!(observed_executor_rows, vec![1]);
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

    #[test]
    fn publish_splits_data_files_when_arrow_batch_exceeds_buffer_size() {
        let rows = (0..=crate::iceberg_files::data::DATA_FILE_DECODE_BATCH_ROWS)
            .map(|idx| ((idx + 1) as i64, b"x".as_ref()))
            .collect::<Vec<_>>();
        let mut fixture = SnapshotOrdersFixture::with_order_rows(&rows, false);
        fixture.ctx.config.max_arrow_batch_size_bytes = 1;

        let facts = fixture.publish_orders_under("warehouse");
        let published = StoredPublishedIcebergTable::load(fixture.object_dfs.as_ref(), facts);

        published.assert_manifest_counts(1, 2);
        published.assert_manifest_record_counts(&[
            crate::iceberg_files::data::DATA_FILE_DECODE_BATCH_ROWS as u64,
            1,
        ]);
    }
}
