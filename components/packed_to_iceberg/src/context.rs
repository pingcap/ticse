// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    collections::HashMap,
    sync::{Arc, OnceLock},
};

use api_version::ApiV2;
use async_trait::async_trait;
use bytes::Bytes;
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
use txn_types::TimeStamp;

#[cfg(test)]
use crate::utils::shard_scan_ranges_with_metas as build_shard_scan_ranges;
use crate::{
    ErrorKind, PackedExportTableStatistics, ResolvedExportTable, Result, Schemas,
    data::{
        DataFilePipeline, ShardExportedEvent, ShardInfo, ShardOutput, ShardOutputStatistics,
        ShardScanTask, ShardScanner, ShardWriter, Writer,
    },
    iceberg_sink::{
        ExportedShard as IcebergExportedShard, IcebergShardWriter, IcebergTableWriter,
        ObjectLocation, PublishedIcebergTableFacts, WrittenIcebergObject,
    },
    snapshot_reader::{
        PackedSnapshotRange, PackedSnapshotReader, new_packed_snapshot_txn_chunk_manager,
        sorted_metas,
    },
    utils::{Range, RangeRef, overlapping_shard_metas, shard_scan_ranges_with_metas},
};

/// The export-facing offline snapshot context built directly from one packed
/// backup.
///
/// This keeps the current export seam narrow: callers hand over an already
/// loaded [`PackedBackup`], then reuse the resulting `keyspace_id`, `read_ts`,
/// packed-content IO, and shard metadata without assembling snapshot readers by
/// hand.
pub struct PackedExportContext {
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
    /// Object-store key, relative to the configured DFS prefix, used by
    /// [`PackedExportContext::export_table`] as the warehouse root.
    pub warehouse_root_object_key: String,
    /// Maximum number of shards concurrently executing their complete scan,
    /// encode, and object-write pipeline.
    pub concurrency: usize,
    /// Observer called as the table export flow makes progress.
    ///
    /// This hook is observational: it runs from the packed export pipeline's
    /// main async loop in event order and does not change the exported Iceberg
    /// metadata. Callbacks should avoid slow work.
    pub export_progress_observer: Box<PackedExportProgressObserver>,
}

impl Default for PackedExportContextConfig {
    fn default() -> Self {
        Self {
            read_ts: TimeStamp::zero(),
            master_key: MasterKey::new(&[]),
            warehouse_root_object_key: String::new(),
            concurrency: DEFAULT_PACKED_EXPORT_CONCURRENCY,
            export_progress_observer: nop_export_progress_observer(),
        }
    }
}

impl PackedExportContextConfig {
    /// Validate pipeline controls before constructing an export context.
    pub fn validate(&self) -> Result<()> {
        if self.concurrency == 0 {
            return Err(invalid_config("concurrency", "must be greater than zero"));
        }
        Ok(())
    }
}

const DEFAULT_PACKED_EXPORT_CONCURRENCY: usize = 3;

fn invalid_config(name: &'static str, reason: impl Into<String>) -> crate::Error {
    ErrorKind::InvalidPackedExportConfig {
        name,
        reason: reason.into(),
    }
    .into()
}

/// Event emitted after one Iceberg table has been fully published.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PackedExportTablePublishedEvent {
    /// Aggregate statistics derived from the published data files.
    pub statistics: PackedExportTableStatistics,
    /// Persisted metadata JSON object.
    pub metadata_file: WrittenIcebergObject,
}

/// Progress event emitted by one packed-snapshot table export.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum DataFilePipelineEvent {
    /// One shard completed its scan-to-writer pipeline.
    ShardExported(ShardExportedEvent),
    /// The writer's table result was successfully published.
    TablePublished(PackedExportTablePublishedEvent),
}

impl DataFilePipelineEvent {
    /// Return file facts for shard-completion events.
    #[cfg(test)]
    pub fn data_file_stat(&self) -> Option<&crate::data::FileStat> {
        match self {
            Self::ShardExported(event) => Some(&event.stat),
            Self::TablePublished(_) => None,
        }
    }
}

/// Callback shape for observing packed table export progress.
pub type PackedExportProgressObserver = dyn FnMut(&DataFilePipelineEvent) + Send + 'static;

fn nop_export_progress_observer() -> Box<PackedExportProgressObserver> {
    Box::new(|_| {})
}

#[async_trait]
impl ShardWriter for IcebergShardWriter {
    type Output = IcebergExportedShard;

    async fn write_batch(&mut self, batch: arrow_array::RecordBatch) -> Result<()> {
        IcebergShardWriter::write_batch(self, batch).await
    }

    async fn finish(self) -> Result<Self::Output> {
        IcebergShardWriter::finish(self).await
    }
}

impl ShardOutput for IcebergExportedShard {
    fn statistics(&self) -> ShardOutputStatistics {
        let statistics = IcebergExportedShard::statistics(self);
        ShardOutputStatistics {
            file_count: statistics.parquet_files,
            row_count: statistics.row_count,
            bytes: statistics.parquet_bytes,
        }
    }
}

#[async_trait]
impl Writer for IcebergTableWriter {
    type ShardOutput = IcebergExportedShard;
    type Output = PublishedIcebergTableFacts;
    type ShardWriter = IcebergShardWriter;

    fn open_shard(&self, shard: ShardInfo) -> Result<Self::ShardWriter> {
        Ok(self.shard_writer(shard.shard_id, shard.data_sequence))
    }

    async fn finish(self, shards: Vec<Self::ShardOutput>) -> Result<Self::Output> {
        self.publish(shards).await
    }
}

pub(crate) struct PackedExportIo {
    object_dfs: Arc<dyn Dfs>,
    object_bucket: String,
    file_keys: HashMap<(u64, FileType), String>,
    master_key: MasterKey,
    encryption_key_manager: Arc<EncryptionKeyManager>,
    txn_chunk_manager: OnceLock<TxnChunkManager>,
    #[cfg(test)]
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
            #[cfg(test)]
            preloaded_snaps: None,
        }
    }

    #[cfg(test)]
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

    pub(crate) fn object_dfs(&self) -> Arc<dyn Dfs> {
        self.object_dfs.clone()
    }

    pub(crate) fn object_location(&self, object_key: &str) -> Result<ObjectLocation> {
        let prefix = self.object_dfs.get_prefix();
        let prefix = prefix.trim_matches('/');
        if prefix.is_empty() {
            ObjectLocation::from_s3_key(&self.object_bucket, object_key)
        } else {
            ObjectLocation::from_s3_key(&self.object_bucket, format!("{prefix}/{object_key}"))
        }
    }

    pub(crate) async fn open_shard_snapshot_range(
        self: &Arc<Self>,
        meta: ShardMeta,
        range: &Range,
    ) -> Result<PackedSnapshotRange> {
        #[cfg(test)]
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

        #[cfg(test)]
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
            ia_ctx: IaCtx::disabled(&Default::default()),
            prepare_type: PrepareType::All,
            read_columnar: true,
            meta_file_cache: new_meta_file_cache(1024),
            columnar_meta_cache: ColumnarMetaCache::default(),
            encryption_key_manager: self.encryption_key_manager.clone(),
            strict_file_memory_quota: Arc::new(tikv_util::memory::MemoryQuota::new(usize::MAX)),
            strict_file_memory_quota_wait_timeout: std::time::Duration::from_secs(2),
        }
    }

    fn txn_chunk_manager(self: &Arc<Self>) -> &TxnChunkManager {
        self.txn_chunk_manager.get_or_init(|| {
            let content_dfs: Arc<dyn Dfs> = self.clone();
            new_packed_snapshot_txn_chunk_manager(content_dfs)
        })
    }

    #[cfg(test)]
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

    #[cfg(test)]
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
            keyspace_id: packed.keyspace_id,
            io,
            shard_metas,
            config,
        })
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

    #[cfg(test)]
    pub(crate) fn replace_export_progress_observer_for_test(
        &mut self,
        observer: impl FnMut(&DataFilePipelineEvent) + Send + 'static,
    ) {
        self.config.export_progress_observer = Box::new(observer);
    }

    #[cfg(test)]
    pub(crate) fn reset_export_progress_observer_for_test(&mut self) {
        self.config.export_progress_observer = nop_export_progress_observer();
    }

    #[cfg(test)]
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

    #[cfg(test)]
    pub(crate) fn shard_count(&self, range: &Range) -> usize {
        let range = range.as_range_ref();
        if range.is_empty() {
            return 0;
        }
        overlapping_shard_metas(&self.shard_metas, range).count()
    }

    #[cfg(test)]
    pub(crate) fn shard_scan_ranges_with_metas(&self, range: &Range) -> Vec<(ShardMeta, Range)> {
        build_shard_scan_ranges(&self.shard_metas, range)
    }

    /// Scan and export one resolved table as a brand-new Iceberg table under
    /// the configured warehouse root.
    pub async fn export_table(
        &mut self,
        table: &ResolvedExportTable,
    ) -> Result<PublishedIcebergTableFacts> {
        let warehouse_root = self
            .io
            .object_location(&self.config.warehouse_root_object_key)?;
        let table_location = table.table_location_under(&warehouse_root)?;
        self.export_table_at_location(table, table_location).await
    }

    pub(crate) async fn export_table_at_location(
        &mut self,
        table: &ResolvedExportTable,
        table_location: ObjectLocation,
    ) -> Result<PublishedIcebergTableFacts> {
        let schema = Arc::new(Schemas::new(table)?);
        let writer = IcebergTableWriter::new(
            self.io.object_dfs(),
            table_location,
            schema.arrow_schema(),
            schema.database_name(),
            schema.table_name(),
        )
        .await?;
        let scanner = ShardScanner::new(self.io(), self.config.read_ts, schema);
        let scan_range = Range::of_table(self.keyspace_id, &table.table_info);
        let tasks = shard_scan_ranges_with_metas(&self.shard_metas, &scan_range)
            .into_iter()
            .map(|(meta, range)| ShardScanTask { meta, range })
            .collect();
        let pipeline = DataFilePipeline::new(scanner, tasks, writer);
        let concurrency = self.config.concurrency;
        let observer = &mut self.config.export_progress_observer;
        let result = pipeline
            .run(concurrency, |event| {
                observer(&DataFilePipelineEvent::ShardExported(event));
            })
            .await;
        if let Ok(facts) = &result {
            observer(&DataFilePipelineEvent::TablePublished(
                PackedExportTablePublishedEvent {
                    statistics: facts.statistics.clone(),
                    metadata_file: facts.metadata_file.clone(),
                },
            ));
        }
        result
    }
}

fn schema_cache_range(keyspace_id: u32) -> (Vec<u8>, Vec<u8>) {
    let mut start = ApiV2::get_keyspace_prefix_by_id(keyspace_id);
    start.push(b'm');
    let mut end = ApiV2::get_keyspace_prefix_by_id(keyspace_id);
    end.push(b'n');
    (start, end)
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
        dfs::{Dfs, FileType, Options},
        test_engine::{KEYSPACE_ID, new_test_engine_api_v2},
    };
    use kvenginepb::PackedBackup;
    use schema::{KvScanner, schema::TableInfo};
    use tidb_query_datatype::{
        FieldTypeFlag, FieldTypeTp,
        codec::{
            Datum, datum,
            table::{append_common_handle_row_key, append_row_key, encode_row_key},
        },
        expr::EvalContext,
    };
    use txn_types::TimeStamp;

    use super::*;
    use crate::{snapshot_reader::PackedSnapshotReader, test_util::*, utils::Range};

    fn orders_fixture(
        rows: &[(i64, &[u8])],
        include_other_table: bool,
        split_handle: Option<i64>,
        concurrency: Option<usize>,
    ) -> SnapshotFixture {
        let table = orders_table(42, "Orders");
        let row_values = rows
            .iter()
            .map(|&(handle, name)| {
                vec![Datum::I64(handle), Datum::Bytes(name.to_vec())]
            })
            .collect::<Vec<_>>();
        let mut data = PackedExportTestData::new(7, "Analytics", table, row_values);
        if include_other_table {
            let other = PackedExportTestData::new(
                KEYSPACE_ID,
                7,
                "Analytics",
                orders_table(43, "Payments"),
                vec![vec![Datum::I64(9), Datum::Bytes(b"bob".to_vec())]],
            );
            data.db.tables.push(other.table);
            data.rows.extend(other.rows);
        }
        let split_key = split_handle.map(|handle| {
            let mut key = ApiV2::get_keyspace_prefix_by_id(KEYSPACE_ID);
            append_row_key(&mut key, 42, handle).unwrap();
            key
        });
        SnapshotFixture::new(&data, split_key, concurrency)
    }

    fn orders_table(id: i64, name: &str) -> TableInfo {
        TableInfo {
            id,
            pk_is_handle: true,
            ..test_named_table(
                id,
                name,
                vec![
                    test_column(
                        1,
                        0,
                        "id",
                        FieldTypeTp::LongLong,
                        (FieldTypeFlag::PRIMARY_KEY | FieldTypeFlag::NOT_NULL).bits(),
                    ),
                    test_column(2, 1, "name", FieldTypeTp::VarChar, 0),
                ],
            )
        }
    }

    #[test]
    fn packed_export_context_config_rejects_zero_concurrency() {
        PackedExportContextConfig::default().validate().unwrap();

        let mut config = PackedExportContextConfig::default();
        config.concurrency = 0;
        assert!(matches!(
            config.validate().unwrap_err().kind(),
            ErrorKind::InvalidPackedExportConfig {
                name: "concurrency",
                ..
            }
        ));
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
        let shard_start = ApiV2::get_keyspace_prefix_by_id(KEYSPACE_ID);
        let mut shard_end = shard_start.clone();
        shard_end.extend_from_slice(b"m");
        packed.shards.push(test_packed_shard(
            11,
            shard_start.clone(),
            shard_end.clone(),
        ));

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
        // The packed backup's shard set is resolved into the export context.
        assert_eq!(
            ctx.shard_count(&Range::from_bounds(shard_start, shard_end)),
            1
        );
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
        let mut fixture = orders_fixture(&[(7, b"alice")], true, None, None);
        let table = fixture.resolve_table("analytics", "orders");
        let range = Range::of_table(fixture.ctx.keyspace_id(), &table.table_info);
        let batches = block_on(scan_table_arrow_batches_in_range(
            &fixture.ctx,
            &table,
            &range,
        ))
        .unwrap();
        assert_eq!(batches.len(), 1);
        let record_batch = &batches[0];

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
            .resolve_table("analytics", "orders")
            .with_column_names(["name"])
            .unwrap();
        let filtered_range = Range::of_table(fixture.ctx.keyspace_id(), &filtered_table.table_info);
        let filtered_batches = block_on(scan_table_arrow_batches_in_range(
            &fixture.ctx,
            &filtered_table,
            &filtered_range,
        ))
        .unwrap();
        assert_eq!(filtered_batches.len(), 1);
        let filtered_record_batch = &filtered_batches[0];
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
    fn export_iceberg_table_from_multiple_shards_at_each_concurrency() {
        for concurrency in [1, 2] {
            let rows = [(1, b"alice".as_ref()), (10, b"bob".as_ref())];
            let mut fixture = orders_fixture(&rows, false, Some(5), Some(concurrency));
            let observed_file_stats = Arc::new(Mutex::new(Vec::new()));
            let observed_executor_rows = Arc::new(Mutex::new(Vec::new()));
            let observed_metadata_files = Arc::new(Mutex::new(Vec::new()));
            fixture.ctx.replace_export_progress_observer_for_test({
                let observed_file_stats = observed_file_stats.clone();
                let observed_executor_rows = observed_executor_rows.clone();
                let observed_metadata_files = observed_metadata_files.clone();
                move |event| match event {
                    DataFilePipelineEvent::ShardExported(event) => {
                        observed_file_stats.lock().unwrap().push(event.stat.clone());
                        observed_executor_rows
                            .lock()
                            .unwrap()
                            .push(event.executor_stats.summary_per_executor[0].num_produced_rows);
                    }
                    DataFilePipelineEvent::TablePublished(event) => {
                        observed_metadata_files
                            .lock()
                            .unwrap()
                            .push(event.metadata_file.clone());
                    }
                }
            });
            let table = fixture.resolve_table("analytics", "orders");
            let exported = block_on(fixture.ctx.export_table(&table)).unwrap();
            fixture.ctx.reset_export_progress_observer_for_test();
            let observed_file_stats = observed_file_stats.lock().unwrap().clone();
            let observed_executor_rows = observed_executor_rows.lock().unwrap().clone();
            let observed_metadata_files = observed_metadata_files.lock().unwrap().clone();

            // Descriptor order follows shard completion order, which can differ
            // when both shard tasks run concurrently.
            let expected_rows = observed_file_stats
                .iter()
                .map(|stat| match stat.shard_id {
                    2 => vec![Datum::I64(1), Datum::Bytes(b"alice".to_vec())],
                    1 => vec![Datum::I64(10), Datum::Bytes(b"bob".to_vec())],
                    shard_id => panic!("unexpected exported shard {shard_id}"),
                })
                .collect::<Vec<_>>();
            assert_exported_parquet_matches_rows(
                fixture.object_dfs.as_ref(),
                &exported.metadata_file.object_key,
                &table.table_info,
                &expected_rows,
            );
            let mut observed_shard_ids = observed_file_stats
                .iter()
                .map(|stat| stat.shard_id)
                .collect::<Vec<_>>();
            observed_shard_ids.sort_unstable();
            assert_eq!(observed_shard_ids, vec![1, 2]);
            assert!(observed_file_stats.iter().all(|stat| stat.row_count == 1));
            assert_eq!(observed_executor_rows, vec![1, 1]);
            assert_eq!(exported.statistics.parquet_files, 2);
            assert_eq!(exported.statistics.row_count, 2);
            assert_eq!(
                observed_metadata_files,
                vec![exported.metadata_file.clone()]
            );
            assert!(
                exported
                    .metadata_file
                    .object_key
                    .starts_with("warehouse/analytics/orders/metadata/")
            );
            assert!(
                exported
                    .metadata_file
                    .object_key
                    .ends_with(".metadata.json")
            );
            assert_eq!(
                exported.metadata_file.location,
                format!("s3://mock-bucket/{}", exported.metadata_file.object_key)
            );
        }
    }

    #[test]
    fn export_selected_columns_projects_metadata_and_parquet_rows() {
        let mut fixture = orders_fixture(&[(7, b"alice")], false, None, None);
        let table = fixture
            .resolve_table("analytics", "orders")
            .with_column_names(["name"])
            .unwrap();
        let exported = block_on(fixture.ctx.export_table(&table)).unwrap();
        let mut expected_table = table.table_info.clone();
        let expected_columns = expected_table
            .cols
            .take()
            .unwrap()
            .into_iter()
            .filter(|column| column.name.o.as_str() == "name")
            .collect();
        expected_table.cols = Some(expected_columns);

        assert_exported_parquet_matches_rows(
            fixture.object_dfs.as_ref(),
            &exported.metadata_file.object_key,
            &expected_table,
            &[vec![Datum::Bytes(b"alice".to_vec())]],
        );
    }

    #[test]
    fn export_empty_table_without_data_snapshot() {
        let mut fixture = orders_fixture(&[], false, None, None);
        let observed_file_stats = Arc::new(Mutex::new(Vec::new()));
        fixture.ctx.replace_export_progress_observer_for_test({
            let observed_file_stats = observed_file_stats.clone();
            move |event| {
                if let DataFilePipelineEvent::ShardExported(event) = event {
                    observed_file_stats.lock().unwrap().push(event.stat.clone());
                }
            }
        });

        let table = fixture.resolve_table("analytics", "orders");
        let exported = block_on(fixture.ctx.export_table(&table)).unwrap();
        let metadata_key = exported.metadata_file.object_key.clone();
        let metadata_bytes = block_on(fixture.object_dfs.get_object(
            metadata_key.clone(),
            metadata_key,
            GetObjectOptions::default(),
        ))
        .unwrap();
        let metadata =
            serde_json::from_slice::<iceberg::spec::TableMetadata>(&metadata_bytes).unwrap();

        assert_eq!(exported.statistics, PackedExportTableStatistics::default());
        assert!(metadata.current_snapshot().is_none());
        let observed_file_stats = observed_file_stats.lock().unwrap();
        assert_eq!(observed_file_stats.len(), 1);
        assert_eq!(observed_file_stats[0].file_count, 0);
        assert_eq!(observed_file_stats[0].row_count, 0);
        assert_eq!(observed_file_stats[0].bytes, 0);
        assert_eq!(
            fixture.object_dfs.object_keys(),
            vec![exported.metadata_file.object_key]
        );
    }
}
