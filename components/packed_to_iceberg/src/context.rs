// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::{collections::HashMap, sync::Arc};

use api_version::ApiV2;
use async_trait::async_trait;
use bytes::Bytes;
use cloud_encryption::MasterKey;
use engine_traits::GetObjectOptions;
use kvengine::{
    ShardMeta,
    dfs::{self, Dfs, FileType, Options},
};
use kvenginepb::PackedBackup;
use native_br::snapshot_reader::{
    SnapshotKvScanner, new_default_snapshot_read_ctx, new_default_snapshot_txn_chunk_manager,
};
use schema::{KvScanner, load_schema, schema::DbInfo};
use tikv_util::sys::thread::StdThreadBuildWrapper;
use txn_types::TimeStamp;

use crate::{
    ErrorKind, ExportColumns, ExportTableTarget, IcebergColumnBatch, IcebergDataFileFacts,
    IcebergMetadataFileFacts, IcebergParquetBytes, PackedExportDataFileTiming,
    PackedExportProgressObserver, PackedExportPublishReport, ResolvedExportTable, Result,
    ResultContext,
    export::{ExportTableResolver, TableRowKeyRange},
    metadata::{INITIAL_DATA_FILE_ROW_LIMIT, InitialDataFileConcurrencyLimits, ObjectLocation},
};
/// The export-facing offline snapshot context built directly from one packed
/// backup.
///
/// This keeps the current export seam narrow: callers hand over an already
/// loaded [`PackedBackup`], then reuse the resulting `keyspace_id`, `read_ts`,
/// and `KvScanner` without assembling a `SnapshotKvScanner` by hand.
pub struct PackedExportContext {
    keyspace_id: u32,
    read_ts: TimeStamp,
    io: Arc<PackedExportIo>,
    scanner: Arc<SnapshotKvScanner>,
    object_bucket: String,
    last_publish_report: Option<PackedExportPublishReport>,
    publish_progress_observer: Option<Arc<PackedExportProgressObserver>>,
    initial_data_file_row_limit: usize,
    initial_data_file_concurrency_limits: InitialDataFileConcurrencyLimits,
}

pub(crate) struct ScannedExportColumnChunk {
    pub(crate) columns: ExportColumns,
    pub(crate) next_start: Option<Vec<u8>>,
}

/// Internal cloneable I/O handle used by bounded publish workers without
/// cloning or sharing the public export context itself.
#[derive(Clone)]
pub(crate) struct PackedExportObjectWriter {
    io: Arc<PackedExportIo>,
}

struct PackedExportIo {
    object_dfs: Arc<dyn Dfs>,
    file_keys: HashMap<(u64, FileType), String>,
}

macro_rules! panic_unsupported_packed_content_dfs {
    ($method:literal) => {
        panic!(
            "PackedExportIo only supports Dfs::read_file and Dfs::get_runtime for SnapshotKvScanner; {} must not be called",
            $method,
        )
    };
}

impl PackedExportObjectWriter {
    fn new(io: Arc<PackedExportIo>) -> Self {
        Self { io }
    }

    pub(crate) async fn put_object(&self, object_key: String, data: Bytes) -> Result<()> {
        self.io
            .object_dfs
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
}

impl PackedExportIo {
    fn new(object_dfs: Arc<dyn Dfs>, file_keys: HashMap<(u64, FileType), String>) -> Self {
        Self {
            object_dfs,
            file_keys,
        }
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
        let read_ts = TimeStamp::new(packed.backup_ts);
        let file_keys = packed
            .content_file_refs
            .iter()
            .filter_map(|file| {
                FileType::from_u8(file.file_type as u8)
                    .map(|file_type| ((file.file_id, file_type), file.file_abs_path.clone()))
            })
            .collect();
        let object_bucket = dfs.get_storage_name();
        let io = Arc::new(PackedExportIo::new(dfs, file_keys));
        let content_dfs: Arc<dyn Dfs> = io.clone();
        let txn_chunk_manager = new_default_snapshot_txn_chunk_manager(content_dfs.clone());
        let snap_ctx = new_default_snapshot_read_ctx(content_dfs, master_key, txn_chunk_manager);
        let metas = packed
            .shards
            .iter()
            .map(|shard| ShardMeta::new(0, shard))
            .collect();
        let scanner = Arc::new(SnapshotKvScanner::without_engine(read_ts, metas, snap_ctx));
        Self {
            keyspace_id: packed.keyspace_id,
            read_ts,
            io,
            scanner,
            object_bucket,
            last_publish_report: None,
            publish_progress_observer: None,
            initial_data_file_row_limit: INITIAL_DATA_FILE_ROW_LIMIT,
            initial_data_file_concurrency_limits: InitialDataFileConcurrencyLimits::defaults(),
        }
    }

    pub fn keyspace_id(&self) -> u32 {
        self.keyspace_id
    }

    pub fn read_ts(&self) -> TimeStamp {
        self.read_ts
    }

    /// Return timing facts from the most recent packed-snapshot table publish.
    ///
    /// The report is observational only: it records row-chunk scan/decode,
    /// Parquet encode, and DFS write durations without changing the
    /// published Iceberg metadata. It is
    /// replaced by each packed-snapshot publish on this context and cleared by
    /// the pure in-memory batch publish path.
    pub fn last_publish_report(&self) -> Option<&PackedExportPublishReport> {
        self.last_publish_report.as_ref()
    }

    /// Call `observer` after each streamed row chunk has been encoded and
    /// written as a Parquet data file.
    ///
    /// This hook is observational: published Iceberg metadata and
    /// [`last_publish_report`](Self::last_publish_report) keep the same facts.
    /// Concurrent publish paths may call it from worker tasks in completion
    /// order, so callbacks should be thread-safe and avoid slow work.
    pub fn set_publish_progress_observer(
        &mut self,
        observer: impl Fn(&PackedExportDataFileTiming) + Send + Sync + 'static,
    ) {
        self.publish_progress_observer = Some(Arc::new(observer));
    }

    /// Remove any row-chunk publish progress observer from this context.
    pub fn clear_publish_progress_observer(&mut self) {
        self.publish_progress_observer = None;
    }

    pub(crate) fn publish_progress_observer(&self) -> Option<Arc<PackedExportProgressObserver>> {
        self.publish_progress_observer.clone()
    }

    pub(crate) fn initial_data_file_row_limit(&self) -> usize {
        self.initial_data_file_row_limit
    }

    pub(crate) fn initial_data_file_concurrency_limits(&self) -> InitialDataFileConcurrencyLimits {
        self.initial_data_file_concurrency_limits
    }

    #[cfg(test)]
    pub(crate) fn set_playground_initial_data_file_row_limit(
        &mut self,
        row_limit: usize,
    ) -> Result<()> {
        if row_limit == 0 {
            return Err(ErrorKind::RawMessage(
                "playground publish max file rows must be positive".to_string(),
            )
            .into());
        }
        if row_limit > INITIAL_DATA_FILE_ROW_LIMIT {
            return Err(ErrorKind::RawMessage(
                format_args!(
                    "playground publish max file rows {row_limit} exceeds default {INITIAL_DATA_FILE_ROW_LIMIT}"
                )
                .to_string(),
            )
            .into());
        }
        self.initial_data_file_row_limit = row_limit;
        Ok(())
    }

    #[cfg(test)]
    pub(crate) fn set_playground_publish_concurrency_limits(
        &mut self,
        max_parallel_scans: usize,
        max_parallel_writes: usize,
    ) -> Result<()> {
        self.initial_data_file_concurrency_limits =
            InitialDataFileConcurrencyLimits::for_playground(
                max_parallel_scans,
                max_parallel_writes,
            )?;
        Ok(())
    }

    pub(crate) fn observe_publish_data_file(&self, timing: &PackedExportDataFileTiming) {
        if let Some(observer) = &self.publish_progress_observer {
            observer(timing);
        }
    }

    pub(crate) fn clear_last_publish_report(&mut self) {
        self.last_publish_report = None;
    }

    pub(crate) fn set_last_publish_report(&mut self, report: PackedExportPublishReport) {
        self.last_publish_report = Some(report);
    }

    pub(crate) fn scanner(&self) -> Arc<SnapshotKvScanner> {
        self.scanner.clone()
    }

    #[cfg(test)]
    pub(crate) fn from_snapshot_scanner(
        keyspace_id: u32,
        read_ts: TimeStamp,
        object_dfs: Arc<dyn Dfs>,
        scanner: SnapshotKvScanner,
    ) -> Self {
        let object_bucket = object_dfs.get_storage_name();
        Self {
            keyspace_id,
            read_ts,
            io: Arc::new(PackedExportIo::new(object_dfs, HashMap::new())),
            scanner: Arc::new(scanner),
            object_bucket,
            last_publish_report: None,
            publish_progress_observer: None,
            initial_data_file_row_limit: INITIAL_DATA_FILE_ROW_LIMIT,
            initial_data_file_concurrency_limits: InitialDataFileConcurrencyLimits::defaults(),
        }
    }

    /// Resolve caller-selected `database.table` names inside this packed
    /// snapshot.
    pub async fn load_resolved_export_tables(
        &mut self,
        targets: &[ExportTableTarget],
    ) -> Result<Vec<ResolvedExportTable>> {
        let keyspace_prefix = ApiV2::get_keyspace_prefix_by_id(self.keyspace_id());
        let scanner: Arc<dyn KvScanner> = self.scanner();
        let dbs = load_schema(scanner, &keyspace_prefix, self.read_ts())
            .await
            .map_err(|e| ErrorKind::RawMessage(e.to_string()))?;
        dbs.resolve_export_tables(targets)
    }

    /// Load all TiDB schema metadata visible in this packed snapshot.
    pub async fn load_schema(&mut self) -> Result<Vec<DbInfo>> {
        let keyspace_prefix = ApiV2::get_keyspace_prefix_by_id(self.keyspace_id());
        let scanner: Arc<dyn KvScanner> = self.scanner();
        let dbs = load_schema(scanner, &keyspace_prefix, self.read_ts())
            .await
            .map_err(|e| ErrorKind::RawMessage(e.to_string()))?;
        Ok(dbs)
    }

    /// Scan and decode one resolved table's visible values as columns.
    pub async fn scan_table_columns(
        &mut self,
        table: &ResolvedExportTable,
    ) -> Result<ExportColumns> {
        self.scan_table_columns_in_range(
            table,
            &TableRowKeyRange::new(self.keyspace_id(), table.table_info.id),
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
        let range = TableRowKeyRange::new(self.keyspace_id(), table.table_info.id);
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
        let result = scan_table_columns_across_runtime_boundary(
            self.scanner(),
            table.clone(),
            range.clone(),
        );
        std::future::ready(result).await
    }

    pub(crate) async fn scan_table_column_chunk_in_range(
        &mut self,
        table: &ResolvedExportTable,
        range: &TableRowKeyRange,
        row_limit: usize,
    ) -> Result<ScannedExportColumnChunk> {
        let result = scan_table_column_chunk_across_runtime_boundary(
            self.scanner(),
            table.clone(),
            range.clone(),
            row_limit,
        );
        std::future::ready(result).await
    }

    pub(crate) fn shard_count(&self, range: &TableRowKeyRange) -> usize {
        self.scanner().shard_count(range.start(), range.end())
    }

    pub(crate) fn shard_scan_ranges(&self, range: &TableRowKeyRange) -> Vec<TableRowKeyRange> {
        self.scanner()
            .shard_scan_ranges(range.start(), range.end())
            .into_iter()
            .map(|(start, end)| TableRowKeyRange::from_bounds(start, end))
            .collect()
    }

    pub(crate) fn object_location(&self, object_key: &str) -> Result<ObjectLocation> {
        ObjectLocation::from_s3_key(&self.object_bucket, object_key)
    }

    pub(crate) fn object_location_from_location(&self, location: &str) -> Result<ObjectLocation> {
        ObjectLocation::from_location_for_s3_bucket(&self.object_bucket, location)
    }

    pub(crate) fn object_writer(&self) -> PackedExportObjectWriter {
        PackedExportObjectWriter::new(self.io.clone())
    }

    pub(crate) async fn put_object(&mut self, object_key: String, data: Bytes) -> Result<()> {
        self.object_writer().put_object(object_key, data).await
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

    /// Scan and publish one resolved table as a brand-new Iceberg table.
    pub async fn publish_initial_table(
        &mut self,
        table: &ResolvedExportTable,
        table_object_key: impl Into<String>,
    ) -> Result<IcebergMetadataFileFacts> {
        self.publish_initial_table_by_shard(table, table_object_key.into())
            .await
    }

    /// Publish one resolved table under a warehouse/object-key prefix.
    pub async fn publish_initial_table_under(
        &mut self,
        table: &ResolvedExportTable,
        warehouse_root_object_key: impl AsRef<str>,
    ) -> Result<IcebergMetadataFileFacts> {
        self.publish_initial_table(
            table,
            table.table_object_key_under(warehouse_root_object_key)?,
        )
        .await
    }
}

fn scan_table_columns_across_runtime_boundary(
    scanner: Arc<SnapshotKvScanner>,
    table: ResolvedExportTable,
    range: TableRowKeyRange,
) -> Result<ExportColumns> {
    if tokio::runtime::Handle::try_current().is_ok() {
        let worker = std::thread::Builder::new()
            .name("packed-export-scan".to_owned())
            .spawn_wrapper(move || scan_table_columns_sync(&scanner, &table, &range))
            .map_err(|e| {
                ErrorKind::RawMessage(
                    format_args!("failed to spawn packed export scan worker: {e}").to_string(),
                )
            })?;
        worker
            .join()
            .map_err(|_| ErrorKind::RawMessage("packed export scan worker panicked".to_string()))?
    } else {
        scan_table_columns_sync(&scanner, &table, &range)
    }
}

fn scan_table_column_chunk_across_runtime_boundary(
    scanner: Arc<SnapshotKvScanner>,
    table: ResolvedExportTable,
    range: TableRowKeyRange,
    row_limit: usize,
) -> Result<ScannedExportColumnChunk> {
    if tokio::runtime::Handle::try_current().is_ok() {
        let worker = std::thread::Builder::new()
            .name("packed-export-scan".to_owned())
            .spawn_wrapper(move || {
                scan_table_column_chunk_sync(&scanner, &table, &range, row_limit)
            })
            .map_err(|e| {
                ErrorKind::RawMessage(
                    format_args!("failed to spawn packed export scan worker: {e}").to_string(),
                )
            })?;
        worker
            .join()
            .map_err(|_| ErrorKind::RawMessage("packed export scan worker panicked".to_string()))?
    } else {
        scan_table_column_chunk_sync(&scanner, &table, &range, row_limit)
    }
}

fn scan_table_columns_sync(
    scanner: &SnapshotKvScanner,
    table: &ResolvedExportTable,
    range: &TableRowKeyRange,
) -> Result<ExportColumns> {
    let row_schema = crate::ExportRowSchema::new(&table.table_info)?;
    let mut pairs = Vec::new();
    scanner
        .for_each_visible_kv_in_range(range.start(), range.end(), |key, _, value| {
            pairs.push((key.to_vec(), value.to_vec()));
            true
        })
        .map_err(|e| ErrorKind::RawMessage(e.to_string()))?;
    table.decode_columns(row_schema, pairs)
}

fn scan_table_column_chunk_sync(
    scanner: &SnapshotKvScanner,
    table: &ResolvedExportTable,
    range: &TableRowKeyRange,
    row_limit: usize,
) -> Result<ScannedExportColumnChunk> {
    assert!(row_limit > 0, "row_limit must be positive");
    let row_schema = crate::ExportRowSchema::new(&table.table_info)?;
    let mut columns = ExportColumns::from_schema_with_capacity(&row_schema, row_limit.min(16_384));
    let mut row_decoder = row_schema.into_decoder();
    let mut row_count = 0usize;
    let mut last_key = None;
    let mut decode_error = None;
    scanner
        .for_each_visible_kv_in_range(range.start(), range.end(), |key, _, value| {
            match columns.push_visible_key_value_with_decoder(&mut row_decoder, key, value) {
                Ok(()) => {
                    row_count += 1;
                    last_key = Some(key.to_vec());
                    row_count < row_limit
                }
                Err(err) => {
                    decode_error = Some(err);
                    false
                }
            }
        })
        .map_err(|e| ErrorKind::RawMessage(e.to_string()))?;
    if let Some(err) = decode_error {
        return Err(err);
    }
    let next_start = if row_count == row_limit {
        let next = exclusive_next_key(last_key.expect("limited chunk must have a last key"));
        (next.as_slice() < range.end()).then_some(next)
    } else {
        None
    };
    Ok(ScannedExportColumnChunk {
        columns,
        next_start,
    })
}

fn exclusive_next_key(mut key: Vec<u8>) -> Vec<u8> {
    key.push(0);
    key
}
