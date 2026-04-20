// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

#![cfg_attr(not(test), allow(dead_code))]

use std::{
    collections::HashMap,
    io::Cursor,
    sync::Arc,
    time::{SystemTime, UNIX_EPOCH},
};

use api_version::{ApiV2, KvFormat};
use async_trait::async_trait;
use bytes::Bytes;
use chrono::NaiveDateTime;
use cloud_encryption::MasterKey;
use collections::HashSet;
use engine_traits::GetObjectOptions;
use iceberg::{
    TableCreation,
    io::FileIOBuilder as IcebergFileIOBuilder,
    spec::{
        DataContentType as IcebergSpecDataContentType, DataFile as IcebergSpecDataFile,
        DataFileBuilder as IcebergSpecDataFileBuilder, DataFileFormat as IcebergSpecDataFileFormat,
        FormatVersion as IcebergSpecFormatVersion, MAIN_BRANCH as ICEBERG_MAIN_BRANCH,
        Manifest as IcebergSpecManifest, ManifestContentType as IcebergSpecManifestContentType,
        ManifestEntry as IcebergSpecManifestEntry,
        ManifestListWriter as IcebergSpecManifestListWriter,
        ManifestMetadata as IcebergSpecManifestMetadata,
        ManifestStatus as IcebergSpecManifestStatus, ManifestWriter as IcebergSpecManifestWriter,
        NestedField as IcebergSpecNestedField, Operation as IcebergSpecOperation,
        PrimitiveType as IcebergSpecPrimitiveType, Schema as IcebergSpecSchema,
        Snapshot as IcebergSpecSnapshot, Struct as IcebergSpecStruct,
        Summary as IcebergSpecSummary, TableMetadata as IcebergSpecTableMetadata,
        TableMetadataBuilder as IcebergSpecTableMetadataBuilder, Type as IcebergSpecType,
    },
};
use kvengine::{
    ShardMeta,
    dfs::{self, Dfs, FileType, Options},
};
use kvenginepb::PackedBackup;
use parquet::{
    basic::{
        ConvertedType as ParquetConvertedType, LogicalType as ParquetLogicalType,
        Repetition as ParquetRepetition, TimeUnit as ParquetTimeUnit, Type as ParquetPhysicalType,
    },
    data_type::{ByteArray, ByteArrayType, Int64Type},
    file::writer::{SerializedColumnWriter, SerializedFileWriter},
    schema::types::Type as ParquetSchemaType,
};
use schema::{
    KvScanner, load_schema,
    schema::{ColumnInfo, DbInfo, TableInfo, convert_column_infos_to_tipb},
};
use tidb_query_datatype::{
    FieldTypeFlag, FieldTypeTp,
    codec::{
        Datum, datum,
        table::{
            check_record_key, cut_row, decode_col_value, decode_common_handle, decode_int_handle,
            encode_row_key_prefix,
        },
    },
    expr::EvalContext,
};
use tikv_util::codec::BytesSlice;
use txn_types::TimeStamp;
use url::Url;
use uuid::Uuid;

use crate::snapshot_reader::{
    SnapshotKvScanner, new_default_snapshot_read_ctx, new_default_snapshot_txn_chunk_manager,
};

/// A user-facing `database.table` selector for export.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ExportTableTarget {
    pub database: String,
    pub table: String,
}

impl ExportTableTarget {
    pub fn new(database: impl Into<String>, table: impl Into<String>) -> Self {
        Self {
            database: database.into(),
            table: table.into(),
        }
    }

    fn normalized(&self) -> (String, String) {
        (self.database.to_lowercase(), self.table.to_lowercase())
    }
}

/// A resolved export target with the concrete TiDB table metadata.
#[derive(Clone, Debug)]
pub struct ResolvedExportTable {
    pub database_id: i64,
    pub database_name: String,
    pub table_info: TableInfo,
}

impl ResolvedExportTable {
    /// Scan and decode this table's visible rows from one packed export
    /// context.
    pub async fn scan_rows_from(
        &self,
        ctx: &PackedExportContext,
    ) -> Result<ExportTableRows, String> {
        scan_export_table_rows(ctx.kv_scanner(), ctx.keyspace_id, ctx.read_ts, self).await
    }

    /// Derive this table's relative object-store root under one caller-chosen
    /// warehouse/object-key prefix.
    pub fn table_object_key_under(
        &self,
        warehouse_root_object_key: impl AsRef<str>,
    ) -> Result<String, String> {
        relative_object_key_child(
            warehouse_root_object_key.as_ref(),
            &[
                &self.database_name.to_lowercase(),
                &self.table_info.name.o.to_lowercase(),
            ],
        )
    }

    /// Scan and decode this table from one packed export context, then turn
    /// the result into the typed in-memory Iceberg batch seam.
    pub async fn build_iceberg_table_batch_from(
        &self,
        ctx: &PackedExportContext,
    ) -> Result<IcebergTableBatch, String> {
        let rows = self.scan_rows_from(ctx).await?;
        self.build_iceberg_table_batch(rows)
    }

    /// Scan, decode, batch, and publish this resolved table as one brand-new
    /// Iceberg table to the current S3/MinIO-backed DFS.
    ///
    /// The caller provides only the packed export context plus the table root
    /// object key. This keeps the publish-side seam centered on the resolved
    /// table instead of forcing callers to juggle an intermediate batch.
    pub async fn publish_initial_table_to_s3_dfs_from(
        &self,
        ctx: &PackedExportContext,
        dfs: &dyn Dfs,
        table_object_key: impl Into<String>,
    ) -> Result<IcebergMetadataFileFacts, String> {
        self.build_iceberg_table_batch_from(ctx)
            .await?
            .publish_initial_table_to_s3_dfs(dfs, table_object_key)
            .await
    }

    /// Scan, decode, batch, derive this table's child object-key root beneath
    /// one warehouse/object-key prefix, then publish the brand-new Iceberg
    /// table there.
    pub async fn publish_initial_table_under_s3_dfs_from(
        &self,
        ctx: &PackedExportContext,
        dfs: &dyn Dfs,
        warehouse_root_object_key: impl AsRef<str>,
    ) -> Result<IcebergMetadataFileFacts, String> {
        self.publish_initial_table_to_s3_dfs_from(
            ctx,
            dfs,
            self.table_object_key_under(warehouse_root_object_key)?,
        )
        .await
    }

    /// Turn decoded rows for this resolved table into the typed in-memory
    /// Iceberg batch seam.
    pub fn build_iceberg_table_batch(
        &self,
        rows: ExportTableRows,
    ) -> Result<IcebergTableBatch, String> {
        let row_schema = ExportRowSchema::new(&self.table_info)?;
        let fields = row_schema
            .columns
            .iter()
            .map(iceberg_field_from_column)
            .collect::<Result<Vec<_>, _>>()?;
        let expected_column_names = fields
            .iter()
            .map(|field| field.name.clone())
            .collect::<Vec<_>>();
        if rows.column_names != expected_column_names {
            return Err(format!(
                "row columns {:?} do not match resolved table columns {:?}",
                rows.column_names, expected_column_names
            ));
        }

        let typed_rows = rows
            .rows
            .into_iter()
            .enumerate()
            .map(|(row_idx, row)| convert_iceberg_row(&fields, row_idx, row))
            .collect::<Result<Vec<_>, _>>()?;
        Ok(IcebergTableBatch {
            database_name: self.database_name.clone(),
            table_name: self.table_info.name.o.clone(),
            fields,
            rows: typed_rows,
        })
    }
}

/// One table's decoded rows, kept in export column order in memory.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ExportTableRows {
    pub column_names: Vec<String>,
    pub rows: Vec<Vec<Option<String>>>,
}

/// A minimal Iceberg-facing primitive type for the first in-memory batch seam.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum IcebergPrimitiveType {
    Long,
    String,
    DateTime,
}

/// One Iceberg-facing column field derived from a TiDB table column.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct IcebergField {
    pub field_id: i32,
    pub name: String,
    pub nullable: bool,
    pub data_type: IcebergPrimitiveType,
}

/// One typed cell in the in-memory Iceberg-facing batch.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum IcebergValue {
    Long(i64),
    String(String),
    DateTimeMicros(i64),
}

/// One resolved table, re-expressed as an Iceberg-facing in-memory batch.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct IcebergTableBatch {
    pub database_name: String,
    pub table_name: String,
    pub fields: Vec<IcebergField>,
    pub rows: Vec<Vec<Option<IcebergValue>>>,
}

/// One in-memory parquet data file payload built from one `IcebergTableBatch`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct IcebergParquetBytes {
    pub row_count: usize,
    pub bytes: Bytes,
}

/// Minimal persisted-file facts returned after writing one parquet payload to a
/// DFS/object-store key.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct IcebergDataFileFacts {
    pub object_key: String,
    pub file_size_bytes: u64,
    pub row_count: usize,
}

/// Minimal Iceberg-facing file format marker for the first metadata seam above
/// `IcebergDataFileFacts`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum IcebergDataFileFormat {
    Parquet,
}

/// Minimal Iceberg-facing description of one persisted data file.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct IcebergDataFileDescriptor {
    pub location: String,
    pub file_format: IcebergDataFileFormat,
    pub file_size_bytes: u64,
    pub record_count: u64,
}

/// The first serialized Iceberg table metadata artifact for one brand-new
/// table: the official metadata struct plus its JSON payload.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct IcebergTableMetadataArtifact {
    pub metadata: IcebergSpecTableMetadata,
    pub json_bytes: Bytes,
}

/// Minimal persisted-file facts returned after writing the first Iceberg table
/// metadata JSON to one DFS/object-store key.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct IcebergMetadataFileFacts {
    pub object_key: String,
    pub metadata_location: String,
    pub file_size_bytes: u64,
}

/// Minimal persisted-file facts returned after writing the first manifest file
/// plus its manifest-list companion for one snapshot.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct IcebergSnapshotManifestFacts {
    pub manifest_object_key: String,
    pub manifest_location: String,
    pub manifest_file_size_bytes: u64,
    pub manifest_list_object_key: String,
    pub manifest_list_location: String,
    pub manifest_list_file_size_bytes: u64,
}

impl IcebergTableBatch {
    /// Reassign this batch's field ids to the canonical numbering used when an
    /// Iceberg library creates a brand-new table from scratch.
    ///
    /// Today this export seam only emits top-level primitive columns, so the
    /// canonical numbering is simply the table column order starting at 1.
    /// Callers that need Parquet bytes and new-table metadata to agree should
    /// run this once, then reuse the returned batch for both paths.
    pub fn with_fresh_field_ids(&self) -> Result<Self, String> {
        Ok(Self {
            database_name: self.database_name.clone(),
            table_name: self.table_name.clone(),
            fields: self
                .fields
                .iter()
                .enumerate()
                .map(|(field_idx, field)| {
                    Ok(IcebergField {
                        field_id: i32::try_from(field_idx + 1).map_err(|e| {
                            format!(
                                "too many iceberg fields in {}.{} to assign fresh ids: {e}",
                                self.database_name, self.table_name
                            )
                        })?,
                        ..field.clone()
                    })
                })
                .collect::<Result<Vec<_>, String>>()?,
            rows: self.rows.clone(),
        })
    }

    /// Convert the current batch columns into an official Iceberg schema.
    pub fn to_iceberg_schema(&self) -> Result<IcebergSpecSchema, String> {
        iceberg_spec_schema_from_fields(&self.fields)
    }

    /// Assemble the official Iceberg table-creation input for this table once
    /// the caller has chosen the table root location.
    pub fn to_iceberg_table_creation(
        &self,
        table_location: impl Into<String>,
    ) -> Result<TableCreation, String> {
        iceberg_table_creation_from_batch(self, table_location.into())
    }

    /// Encode this batch into one parquet data file payload, ready for a later
    /// DFS/object-store write seam.
    pub fn encode_parquet_bytes(&self) -> Result<IcebergParquetBytes, String> {
        encode_iceberg_parquet_bytes(self)
    }

    /// Build the first Iceberg table metadata artifact for a brand-new table.
    ///
    /// This path normalizes field ids through `with_fresh_field_ids()` before
    /// invoking Iceberg's new-table metadata builder, so the JSON artifact uses
    /// the same fresh-id authority as the matching parquet path.
    pub fn build_initial_table_metadata_artifact(
        &self,
        table_location: impl Into<String>,
    ) -> Result<IcebergTableMetadataArtifact, String> {
        build_initial_iceberg_table_metadata_artifact(self, table_location.into())
    }

    /// Publish this batch as one brand-new Iceberg table to the current
    /// S3/MinIO-backed DFS, returning the final metadata file facts a reader
    /// can start from.
    ///
    /// The caller chooses only the table root object key under the DFS bucket;
    /// this seam owns fresh field-id normalization, parquet naming, manifest
    /// materialization, and final metadata JSON publication.
    pub async fn publish_initial_table_to_s3_dfs(
        &self,
        dfs: &dyn Dfs,
        table_object_key: impl Into<String>,
    ) -> Result<IcebergMetadataFileFacts, String> {
        Self::publish_initial_table_batches_to_s3_dfs(
            std::slice::from_ref(self),
            dfs,
            table_object_key,
        )
        .await
    }

    /// Publish several compatible in-memory batches as one brand-new Iceberg
    /// table, using one initial snapshot plus metadata chain that references
    /// one parquet object per batch.
    pub async fn publish_initial_table_batches_to_s3_dfs(
        batches: &[Self],
        dfs: &dyn Dfs,
        table_object_key: impl Into<String>,
    ) -> Result<IcebergMetadataFileFacts, String> {
        publish_initial_iceberg_table_batches_to_s3_dfs(batches, dfs, table_object_key.into()).await
    }
}

impl IcebergParquetBytes {
    /// Write this parquet payload to one DFS/object-store key and return the
    /// minimal facts the later Iceberg metadata layer will need.
    ///
    /// Callers already inside async code can `.await` this directly.
    /// Synchronous callers can reuse `dfs.get_runtime().block_on(...)`.
    pub async fn write_to_object_key(
        &self,
        dfs: &dyn Dfs,
        object_key: impl Into<String>,
    ) -> Result<IcebergDataFileFacts, String> {
        write_iceberg_parquet_bytes_to_object_key(self, dfs, object_key.into()).await
    }
}

impl IcebergTableMetadataArtifact {
    /// Allocate the first Iceberg metadata-file location under this table's
    /// root location.
    pub fn allocate_initial_metadata_location(&self) -> Result<String, String> {
        iceberg_initial_metadata_location(self.metadata.location())
    }

    /// Add the first append snapshot edge to this brand-new table metadata,
    /// pointing at one already-written data file.
    pub fn with_initial_append_snapshot(
        &self,
        added_data_file: &IcebergDataFileDescriptor,
    ) -> Result<Self, String> {
        self.with_initial_append_snapshot_files(std::slice::from_ref(added_data_file))
    }

    /// Add the first append snapshot edge to this brand-new table metadata,
    /// pointing at several already-written data files.
    pub fn with_initial_append_snapshot_files(
        &self,
        added_data_files: &[IcebergDataFileDescriptor],
    ) -> Result<Self, String> {
        append_initial_snapshot_to_iceberg_table_metadata_artifact(self, added_data_files)
    }

    /// Write the first table metadata JSON to the current S3/MinIO-backed DFS,
    /// returning both the stored object key and the Iceberg metadata location.
    /// Each call allocates a fresh `metadata/00000-<uuid>.metadata.json` path.
    pub async fn write_initial_metadata_for_s3_dfs(
        &self,
        dfs: &dyn Dfs,
    ) -> Result<IcebergMetadataFileFacts, String> {
        write_initial_iceberg_table_metadata_artifact_for_s3_dfs(self, dfs).await
    }

    /// Write the first manifest file and manifest-list avro for this table's
    /// current snapshot to the current S3/MinIO-backed DFS.
    pub async fn write_initial_snapshot_manifests_for_s3_dfs(
        &self,
        dfs: &dyn Dfs,
        added_data_file: &IcebergDataFileDescriptor,
    ) -> Result<IcebergSnapshotManifestFacts, String> {
        self.write_initial_snapshot_manifest_files_for_s3_dfs(
            dfs,
            std::slice::from_ref(added_data_file),
        )
        .await
    }

    /// Write the first manifest file and manifest-list avro for this table's
    /// current snapshot to the current S3/MinIO-backed DFS when that snapshot
    /// references several data files.
    pub async fn write_initial_snapshot_manifest_files_for_s3_dfs(
        &self,
        dfs: &dyn Dfs,
        added_data_files: &[IcebergDataFileDescriptor],
    ) -> Result<IcebergSnapshotManifestFacts, String> {
        write_initial_iceberg_snapshot_manifests_for_s3_dfs(self, dfs, added_data_files).await
    }
}

impl IcebergDataFileFacts {
    /// Promote these persisted object facts into the first metadata-facing
    /// Iceberg data-file description once a fully qualified file location is
    /// known.
    pub fn describe_at_location(
        &self,
        location: impl Into<String>,
    ) -> Result<IcebergDataFileDescriptor, String> {
        let location = location.into();
        if location.is_empty() {
            return Err("iceberg data file location cannot be empty".to_owned());
        }
        let record_count = u64::try_from(self.row_count).map_err(|e| {
            format!(
                "failed to report iceberg record count for {}: {e}",
                self.object_key
            )
        })?;
        Ok(IcebergDataFileDescriptor {
            location,
            file_format: IcebergDataFileFormat::Parquet,
            file_size_bytes: self.file_size_bytes,
            record_count,
        })
    }

    /// Convenience for the current S3/MinIO-backed DFS path: build the first
    /// Iceberg-style file descriptor from the DFS bucket plus the persisted
    /// object key.
    pub fn describe_for_s3_dfs(&self, dfs: &dyn Dfs) -> Result<IcebergDataFileDescriptor, String> {
        let location = iceberg_s3_location(&dfs.get_storage_name(), &self.object_key)?;
        self.describe_at_location(location)
    }
}

impl IcebergDataFileDescriptor {
    /// Convert this unpartitioned file descriptor into the official Iceberg
    /// `DataFile` shape expected by manifest writers and table transactions.
    pub fn to_iceberg_data_file(&self) -> Result<IcebergSpecDataFile, String> {
        iceberg_spec_data_file_from_descriptor(self)
    }
}

/// The export-facing offline snapshot context built directly from one packed
/// backup.
///
/// This keeps the current export seam narrow: callers hand over an already
/// loaded [`PackedBackup`], then reuse the resulting `keyspace_id`, `read_ts`,
/// and `KvScanner` without assembling a `SnapshotKvScanner` by hand.
#[derive(Clone)]
pub struct PackedExportContext {
    keyspace_id: u32,
    read_ts: TimeStamp,
    scanner: Arc<SnapshotKvScanner>,
}

#[derive(Clone)]
struct PackedContentDfs {
    // `SnapshotKvScanner` still needs a DFS implementation, but packed backups
    // already record the exact object key for each content file. Reuse the
    // inner DFS only as the underlying object-store client/runtime; the packed
    // backup remains the sole authority for which object keys may be touched.
    inner: Arc<dyn Dfs>,
    file_keys: Arc<HashMap<(u64, FileType), String>>,
}

macro_rules! panic_unsupported_packed_content_dfs {
    ($method:literal) => {
        panic!(
            "PackedContentDfs only supports Dfs::read_file and Dfs::get_runtime for SnapshotKvScanner; {} must not be called",
            $method,
        )
    };
}

impl PackedContentDfs {
    fn from_packed_backup(inner: Arc<dyn Dfs>, packed: &PackedBackup) -> Self {
        let file_keys = packed
            .content_file_refs
            .iter()
            .filter_map(|file| {
                FileType::from_u8(file.file_type as u8)
                    .map(|file_type| ((file.file_id, file_type), file.file_abs_path.clone()))
            })
            .collect();
        Self {
            inner,
            file_keys: Arc::new(file_keys),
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
impl Dfs for PackedContentDfs {
    async fn exists(&self, _file_id: u64, _opts: Options) -> dfs::Result<bool> {
        panic_unsupported_packed_content_dfs!("exists")
    }

    async fn size(&self, _file_id: u64, _opts: Options) -> dfs::Result<u64> {
        panic_unsupported_packed_content_dfs!("size")
    }

    async fn read_file(&self, file_id: u64, opts: Options) -> dfs::Result<Bytes> {
        let key = self.object_key(file_id, opts.file_type)?.to_owned();
        self.inner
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
        self.inner.get_runtime()
    }

    fn get_prefix(&self) -> String {
        panic_unsupported_packed_content_dfs!("get_prefix")
    }

    fn get_storage_name(&self) -> String {
        panic_unsupported_packed_content_dfs!("get_storage_name")
    }

    async fn raw_copy_object(
        &self,
        _source_key: &str,
        _target_key: &str,
        _target_tagging: Option<&dfs::Tagging>,
        _target_storage_class: Option<&str>,
    ) -> dfs::Result<()> {
        panic_unsupported_packed_content_dfs!("raw_copy_object")
    }

    async fn list(
        &self,
        _start_after: &str,
        _prefix: Option<&str>,
        _max_keys: Option<u32>,
    ) -> dfs::Result<(Vec<engine_traits::ListObjectContent>, bool, Option<String>)> {
        panic_unsupported_packed_content_dfs!("list")
    }

    async fn get_object(
        &self,
        _key: String,
        _file_name: String,
        _opts: GetObjectOptions,
    ) -> dfs::Result<Bytes> {
        panic_unsupported_packed_content_dfs!("get_object")
    }

    async fn get_object_to_path(
        &self,
        _key: String,
        _file_name: String,
        _opts: GetObjectOptions,
        _path: &std::path::Path,
    ) -> dfs::Result<u64> {
        panic_unsupported_packed_content_dfs!("get_object_to_path")
    }

    async fn put_object(&self, _key: String, _data: Bytes, _file_name: String) -> dfs::Result<()> {
        panic_unsupported_packed_content_dfs!("put_object")
    }

    async fn exist(&self, _key: String, _file_name: String) -> dfs::Result<bool> {
        panic_unsupported_packed_content_dfs!("exist")
    }

    async fn retain_file(&self, _file_key: &str) -> dfs::Result<()> {
        panic_unsupported_packed_content_dfs!("retain_file")
    }

    async fn delete_object(&self, _key: String, _file_name: String) -> dfs::Result<()> {
        panic_unsupported_packed_content_dfs!("delete_object")
    }

    async fn object_size(&self, _key: String, _file_name: String) -> dfs::Result<u64> {
        panic_unsupported_packed_content_dfs!("object_size")
    }

    async fn list_folders(
        &self,
        _prefix: &str,
        _delimiter: Option<&str>,
    ) -> dfs::Result<Vec<String>> {
        panic_unsupported_packed_content_dfs!("list_folders")
    }

    async fn is_removed(&self, _file_key: &str) -> dfs::Result<bool> {
        panic_unsupported_packed_content_dfs!("is_removed")
    }

    fn list_objects(
        &self,
        _start_after: &str,
        _prefix: Option<&str>,
        _max_keys: Option<u32>,
    ) -> std::result::Result<(Vec<engine_traits::ListObjectContent>, Option<String>), String> {
        panic_unsupported_packed_content_dfs!("list_objects")
    }

    fn put_objects(&self, _objects: Vec<(String, Bytes)>) -> std::result::Result<(), String> {
        panic_unsupported_packed_content_dfs!("put_objects")
    }

    fn file_key(&self, _file_id: u64, _file_type: FileType) -> String {
        panic_unsupported_packed_content_dfs!("file_key")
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
        let dfs: Arc<dyn Dfs> = Arc::new(PackedContentDfs::from_packed_backup(dfs, packed));
        let txn_chunk_manager = new_default_snapshot_txn_chunk_manager(dfs.clone());
        let snap_ctx = new_default_snapshot_read_ctx(dfs, master_key, txn_chunk_manager);
        let metas = packed
            .shards
            .iter()
            .map(|shard| ShardMeta::new(0, shard))
            .collect();
        let scanner = Arc::new(SnapshotKvScanner::without_engine(read_ts, metas, snap_ctx));
        Self {
            keyspace_id: packed.keyspace_id,
            read_ts,
            scanner,
        }
    }

    pub fn keyspace_id(&self) -> u32 {
        self.keyspace_id
    }

    pub fn read_ts(&self) -> TimeStamp {
        self.read_ts
    }

    /// Borrow the packed backup as the `KvScanner` expected by schema/table
    /// export helpers.
    pub fn kv_scanner(&self) -> Arc<dyn KvScanner> {
        self.scanner.clone()
    }

    /// Resolve caller-selected `database.table` names inside this packed
    /// snapshot.
    pub async fn load_resolved_export_tables(
        &self,
        targets: &[ExportTableTarget],
    ) -> Result<Vec<ResolvedExportTable>, String> {
        load_resolved_export_tables(self.kv_scanner(), self.keyspace_id, self.read_ts, targets)
            .await
    }
}

/// Resolve user-selected tables by scanning TiDB meta inside one snapshot.
pub async fn load_resolved_export_tables(
    kv_scanner: Arc<dyn KvScanner>,
    keyspace_id: u32,
    read_ts: TimeStamp,
    targets: &[ExportTableTarget],
) -> Result<Vec<ResolvedExportTable>, String> {
    let keyspace_prefix = ApiV2::get_keyspace_prefix_by_id(keyspace_id);
    let dbs = load_schema(kv_scanner, &keyspace_prefix, read_ts).await?;
    resolve_export_tables(&dbs, targets)
}

/// Scan one resolved table's record KVs and decode them into in-memory rows.
///
/// `SnapshotKvScanner` yields ApiV2 keys with the keyspace prefix still
/// attached, so this helper strips that outer prefix before delegating each KV
/// to `ExportRowSchema`.
pub async fn scan_export_table_rows(
    kv_scanner: Arc<dyn KvScanner>,
    keyspace_id: u32,
    read_ts: TimeStamp,
    table: &ResolvedExportTable,
) -> Result<ExportTableRows, String> {
    let row_schema = ExportRowSchema::new(&table.table_info)?;
    let (start, end) = table_row_key_range(keyspace_id, table.table_info.id);
    let pairs = kv_scanner.scan(&start, &end, read_ts).await?;
    let mut rows = Vec::with_capacity(pairs.len());
    for (key, value) in pairs {
        let (_, inner_key) = ApiV2::strip_keyspace(&key)
            .map_err(|e| format!("failed to strip keyspace prefix from row key: {e}"))?;
        rows.push(row_schema.decode_record_key_value_as_strings(inner_key, &value)?);
    }
    Ok(ExportTableRows {
        column_names: row_schema
            .columns
            .iter()
            .map(|column| column.name.o.clone())
            .collect(),
        rows,
    })
}

/// Build the half-open key range that covers one table's TiDB record keys.
///
/// The returned `start` is the table's record prefix inside the chosen
/// keyspace. The returned `end` is the next lexicographic key after that
/// prefix, so the range covers both int-handle and common-handle row keys.
pub fn table_row_key_range(keyspace_id: u32, table_id: i64) -> (Vec<u8>, Vec<u8>) {
    let mut start = ApiV2::get_keyspace_prefix_by_id(keyspace_id);
    start.extend_from_slice(&encode_row_key_prefix(table_id));
    let end = next_prefix_key(&start);
    (start, end)
}

fn next_prefix_key(key: &[u8]) -> Vec<u8> {
    let Some(last_non_ff) = key.iter().rposition(|byte| *byte != u8::MAX) else {
        return Vec::new();
    };
    let mut next = key[..last_non_ff].to_vec();
    next.push(key[last_non_ff] + 1);
    next
}

fn resolve_export_tables(
    dbs: &[DbInfo],
    targets: &[ExportTableTarget],
) -> Result<Vec<ResolvedExportTable>, String> {
    let mut seen_targets = HashSet::default();
    let mut resolved = Vec::with_capacity(targets.len());
    for target in targets {
        let normalized = target.normalized();
        if !seen_targets.insert(normalized.clone()) {
            return Err(format!(
                "duplicate export target {}.{}",
                target.database, target.table
            ));
        }

        let database = dbs
            .iter()
            .find(|db| db.name.l == normalized.0)
            .ok_or_else(|| format!("database {} not found", target.database))?;
        let table_info = database
            .tables
            .iter()
            .find(|table| table.name.l == normalized.1)
            .ok_or_else(|| format!("table {}.{} not found", target.database, target.table))?;
        resolved.push(ResolvedExportTable {
            database_id: database.id,
            database_name: database.name.o.clone(),
            table_info: table_info.clone(),
        });
    }
    Ok(resolved)
}

fn iceberg_field_from_column(column: &ColumnInfo) -> Result<IcebergField, String> {
    Ok(IcebergField {
        field_id: i32::try_from(column.id).map_err(|_| {
            format!(
                "column {} id {} does not fit in i32-backed Iceberg/Parquet field ids",
                column.name.o, column.id
            )
        })?,
        name: column.name.o.clone(),
        nullable: (column.field_type.flag as u32 & FieldTypeFlag::NOT_NULL.bits()) == 0,
        data_type: iceberg_primitive_type(column)?,
    })
}

fn iceberg_primitive_type(column: &ColumnInfo) -> Result<IcebergPrimitiveType, String> {
    match FieldTypeTp::from_i32(column.field_type.tp) {
        Some(
            FieldTypeTp::Tiny
            | FieldTypeTp::Short
            | FieldTypeTp::Int24
            | FieldTypeTp::Long
            | FieldTypeTp::LongLong
            | FieldTypeTp::Year,
        ) => Ok(IcebergPrimitiveType::Long),
        Some(FieldTypeTp::NewDecimal) => {
            // Preserve TiDB DECIMAL text exactly until this seam grows a real
            // Iceberg decimal primitive.
            Ok(IcebergPrimitiveType::String)
        }
        Some(FieldTypeTp::DateTime) => Ok(IcebergPrimitiveType::DateTime),
        Some(FieldTypeTp::VarChar | FieldTypeTp::VarString | FieldTypeTp::String)
            if column.field_type.collate != "binary" =>
        {
            Ok(IcebergPrimitiveType::String)
        }
        other => Err(format!(
            "column {} type {:?} is not yet supported by the Iceberg batch seam",
            column.name.o, other
        )),
    }
}

fn convert_iceberg_row(
    fields: &[IcebergField],
    row_idx: usize,
    row: Vec<Option<String>>,
) -> Result<Vec<Option<IcebergValue>>, String> {
    if row.len() != fields.len() {
        return Err(format!(
            "row {} has {} values but schema expects {}",
            row_idx,
            row.len(),
            fields.len()
        ));
    }

    fields
        .iter()
        .zip(row)
        .map(|(field, value)| convert_iceberg_value(field, value))
        .collect()
}

fn convert_iceberg_value(
    field: &IcebergField,
    value: Option<String>,
) -> Result<Option<IcebergValue>, String> {
    let Some(value) = value else {
        return Ok(None);
    };

    match field.data_type {
        IcebergPrimitiveType::Long => value
            .parse::<i64>()
            .map(IcebergValue::Long)
            .map(Some)
            .map_err(|e| format!("column {} expected i64-compatible text: {e}", field.name)),
        IcebergPrimitiveType::String => Ok(Some(IcebergValue::String(value))),
        IcebergPrimitiveType::DateTime => parse_tidy_datetime_micros(&field.name, &value)
            .map(IcebergValue::DateTimeMicros)
            .map(Some),
    }
}

fn parse_tidy_datetime_micros(field_name: &str, value: &str) -> Result<i64, String> {
    const DATETIME_FORMATS: [&str; 2] = ["%Y-%m-%d %H:%M:%S%.f", "%Y-%m-%d %H:%M:%S"];
    DATETIME_FORMATS
        .iter()
        .find_map(|format| NaiveDateTime::parse_from_str(value, format).ok())
        .map(|datetime| datetime.and_utc().timestamp_micros())
        .ok_or_else(|| {
            format!(
                "column {field_name} expected DATETIME text like 2006-01-02 15:04:05[.123456], got {value}"
            )
        })
}

fn encode_iceberg_parquet_bytes(batch: &IcebergTableBatch) -> Result<IcebergParquetBytes, String> {
    let schema = parquet_schema_from_iceberg_fields(&batch.fields)?;
    let mut writer = SerializedFileWriter::new(Cursor::new(Vec::new()), schema, Default::default())
        .map_err(|e| {
            format!(
                "failed to create parquet writer for {}.{}: {e}",
                batch.database_name, batch.table_name
            )
        })?;
    let mut row_group_writer = writer.next_row_group().map_err(|e| {
        format!(
            "failed to open parquet row group for {}.{}: {e}",
            batch.database_name, batch.table_name
        )
    })?;

    for (field_idx, field) in batch.fields.iter().enumerate() {
        let Some(mut column_writer) = row_group_writer
            .next_column()
            .map_err(|e| format!("failed to open parquet column {}: {e}", field.name))?
        else {
            return Err(format!(
                "parquet schema ended before field {} at index {}",
                field.name, field_idx
            ));
        };

        match field.data_type {
            IcebergPrimitiveType::Long => write_iceberg_long_parquet_column(
                field,
                field_idx,
                &batch.rows,
                &mut column_writer,
            )?,
            IcebergPrimitiveType::String => write_iceberg_string_parquet_column(
                field,
                field_idx,
                &batch.rows,
                &mut column_writer,
            )?,
            IcebergPrimitiveType::DateTime => write_iceberg_datetime_parquet_column(
                field,
                field_idx,
                &batch.rows,
                &mut column_writer,
            )?,
        }
        column_writer
            .close()
            .map_err(|e| format!("failed to close parquet column {}: {e}", field.name))?;
    }

    if row_group_writer
        .next_column()
        .map_err(|e| format!("failed to finish parquet row group columns: {e}"))?
        .is_some()
    {
        return Err("parquet schema has more columns than the Iceberg batch".to_owned());
    }
    row_group_writer.close().map_err(|e| {
        format!(
            "failed to close parquet row group for {}.{}: {e}",
            batch.database_name, batch.table_name
        )
    })?;

    let buffer = writer.into_inner().map_err(|e| {
        format!(
            "failed to finish parquet bytes for {}.{}: {e}",
            batch.database_name, batch.table_name
        )
    })?;
    Ok(IcebergParquetBytes {
        row_count: batch.rows.len(),
        bytes: Bytes::from(buffer.into_inner()),
    })
}

async fn write_iceberg_parquet_bytes_to_object_key(
    parquet: &IcebergParquetBytes,
    dfs: &dyn Dfs,
    object_key: String,
) -> Result<IcebergDataFileFacts, String> {
    let file_size_bytes = u64::try_from(parquet.bytes.len()).map_err(|e| {
        format!("failed to report size for iceberg parquet object {object_key}: {e}")
    })?;
    dfs.put_object(
        object_key.clone(),
        parquet.bytes.clone(),
        object_key.clone(),
    )
    .await
    .map_err(|e| format!("failed to write iceberg parquet object {object_key}: {e}"))?;
    Ok(IcebergDataFileFacts {
        object_key,
        file_size_bytes,
        row_count: parquet.row_count,
    })
}

async fn publish_initial_iceberg_table_batches_to_s3_dfs(
    batches: &[IcebergTableBatch],
    dfs: &dyn Dfs,
    table_object_key: String,
) -> Result<IcebergMetadataFileFacts, String> {
    let fresh_batches = fresh_iceberg_batches_for_initial_publish(batches)?;
    let table_location = iceberg_s3_location(&dfs.get_storage_name(), &table_object_key)?;
    let mut descriptors = Vec::with_capacity(fresh_batches.len());
    for (batch_idx, batch) in fresh_batches.iter().enumerate() {
        let data_location = iceberg_initial_data_location_for_batch(
            &table_location,
            batch_idx,
            fresh_batches.len(),
        )?;
        let data_object_key = iceberg_s3_object_key(&dfs.get_storage_name(), &data_location)?;
        let parquet = batch.encode_parquet_bytes()?;
        let parquet_facts = parquet.write_to_object_key(dfs, data_object_key).await?;
        descriptors.push(parquet_facts.describe_at_location(data_location)?);
    }
    let artifact = fresh_batches[0].build_initial_table_metadata_artifact(table_location)?;
    let appended = artifact.with_initial_append_snapshot_files(&descriptors)?;

    appended
        .write_initial_snapshot_manifest_files_for_s3_dfs(dfs, &descriptors)
        .await?;
    appended.write_initial_metadata_for_s3_dfs(dfs).await
}

fn fresh_iceberg_batches_for_initial_publish(
    batches: &[IcebergTableBatch],
) -> Result<Vec<IcebergTableBatch>, String> {
    let Some((first, rest)) = batches.split_first() else {
        return Err("cannot publish iceberg table from zero batches".to_owned());
    };
    let fresh_first = first.with_fresh_field_ids()?;
    let mut fresh_batches = Vec::with_capacity(batches.len());
    fresh_batches.push(fresh_first.clone());
    for batch in rest {
        let fresh_batch = batch.with_fresh_field_ids()?;
        ensure_compatible_iceberg_publish_batch(&fresh_first, &fresh_batch)?;
        fresh_batches.push(fresh_batch);
    }
    Ok(fresh_batches)
}

fn ensure_compatible_iceberg_publish_batch(
    expected: &IcebergTableBatch,
    actual: &IcebergTableBatch,
) -> Result<(), String> {
    if actual.database_name != expected.database_name || actual.table_name != expected.table_name {
        return Err(format!(
            "cannot publish incompatible iceberg batches together: expected {}.{}, got {}.{}",
            expected.database_name, expected.table_name, actual.database_name, actual.table_name,
        ));
    }
    if actual.fields != expected.fields {
        return Err(format!(
            "cannot publish incompatible iceberg schemas together for {}.{}",
            expected.database_name, expected.table_name,
        ));
    }
    Ok(())
}

fn relative_object_key_child(
    root_object_key: &str,
    child_segments: &[&str],
) -> Result<String, String> {
    if root_object_key.is_empty() {
        return Err("cannot derive child object key under empty root".to_owned());
    }
    if root_object_key.starts_with('/') || root_object_key.ends_with('/') {
        return Err(format!(
            "cannot derive child object key from non-relative root {root_object_key}"
        ));
    }
    if root_object_key
        .split('/')
        .chain(child_segments.iter().copied())
        .any(|segment| segment.is_empty())
    {
        return Err(format!(
            "cannot derive child object key from non-normalized root {root_object_key}"
        ));
    }

    let mut object_key = String::with_capacity(
        root_object_key.len()
            + child_segments
                .iter()
                .map(|segment| segment.len() + 1)
                .sum::<usize>(),
    );
    object_key.push_str(root_object_key);
    for segment in child_segments {
        object_key.push('/');
        object_key.push_str(segment);
    }
    Ok(object_key)
}

fn iceberg_s3_location(storage_name: &str, object_key: &str) -> Result<String, String> {
    if storage_name.is_empty() {
        return Err("cannot build s3 iceberg location without DFS storage name".to_owned());
    }
    if object_key.is_empty() {
        return Err("cannot build s3 iceberg location with empty object key".to_owned());
    }
    if object_key.starts_with('/') || object_key.ends_with('/') {
        return Err(format!(
            "cannot build s3 iceberg location from non-relative object key {object_key}"
        ));
    }
    if object_key.split('/').any(|segment| segment.is_empty()) {
        return Err(format!(
            "cannot build s3 iceberg location from non-normalized object key {object_key}"
        ));
    }

    let mut url = Url::parse(&format!("s3://{storage_name}/")).map_err(|e| {
        format!("failed to start s3 iceberg location for bucket {storage_name}: {e}")
    })?;
    {
        let mut segments = url.path_segments_mut().map_err(|_| {
            format!("failed to start s3 iceberg location for bucket {storage_name}")
        })?;
        segments.clear();
        for segment in object_key.split('/') {
            segments.push(segment);
        }
    }
    Ok(url.to_string())
}

fn iceberg_s3_object_key(storage_name: &str, location: &str) -> Result<String, String> {
    if storage_name.is_empty() {
        return Err("cannot derive s3 iceberg object key without DFS storage name".to_owned());
    }
    let url = Url::parse(location)
        .map_err(|e| format!("failed to parse s3 iceberg location {location}: {e}"))?;
    if url.scheme() != "s3" {
        return Err(format!(
            "cannot derive s3 iceberg object key from non-s3 location {location}"
        ));
    }
    let bucket = url.host_str().ok_or_else(|| {
        format!("cannot derive s3 iceberg object key from bucket-less location {location}")
    })?;
    if bucket != storage_name {
        return Err(format!(
            "cannot derive s3 iceberg object key for DFS bucket {storage_name} from location {location}"
        ));
    }
    let segments = url
        .path_segments()
        .ok_or_else(|| {
            format!("cannot derive s3 iceberg object key from non-hierarchical location {location}")
        })?
        .collect::<Vec<_>>();
    if segments.is_empty() || segments.iter().any(|segment| segment.is_empty()) {
        return Err(format!(
            "cannot derive s3 iceberg object key from non-normalized location {location}"
        ));
    }
    Ok(segments.join("/"))
}

fn iceberg_spec_schema_from_fields(fields: &[IcebergField]) -> Result<IcebergSpecSchema, String> {
    let iceberg_fields = fields
        .iter()
        .map(iceberg_spec_field_from_field)
        .map(Arc::new)
        .collect::<Vec<_>>();
    IcebergSpecSchema::builder()
        .with_fields(iceberg_fields)
        .build()
        .map_err(|e| format!("failed to build iceberg schema: {e}"))
}

fn iceberg_table_creation_from_batch(
    batch: &IcebergTableBatch,
    table_location: String,
) -> Result<TableCreation, String> {
    if table_location.is_empty() {
        return Err("iceberg table location cannot be empty".to_owned());
    }
    Ok(TableCreation::builder()
        .name(batch.table_name.clone())
        .location(table_location)
        .schema(batch.to_iceberg_schema()?)
        .build())
}

fn iceberg_spec_table_metadata_from_batch(
    batch: &IcebergTableBatch,
    table_location: String,
) -> Result<IcebergSpecTableMetadata, String> {
    IcebergSpecTableMetadataBuilder::from_table_creation(iceberg_table_creation_from_batch(
        batch,
        table_location,
    )?)
    .map_err(|e| {
        format!(
            "failed to start iceberg table metadata builder for {}.{}: {e}",
            batch.database_name, batch.table_name
        )
    })?
    .build()
    .map(|result| result.metadata)
    .map_err(|e| {
        format!(
            "failed to build iceberg table metadata for {}.{}: {e}",
            batch.database_name, batch.table_name
        )
    })
}

fn build_initial_iceberg_table_metadata_artifact(
    batch: &IcebergTableBatch,
    table_location: String,
) -> Result<IcebergTableMetadataArtifact, String> {
    let fresh = batch.with_fresh_field_ids()?;
    let metadata = iceberg_spec_table_metadata_from_batch(&fresh, table_location)?;
    let json_bytes = serde_json::to_vec(&metadata).map_err(|e| {
        format!(
            "failed to serialize iceberg table metadata for {}.{}: {e}",
            batch.database_name, batch.table_name
        )
    })?;
    Ok(IcebergTableMetadataArtifact {
        metadata,
        json_bytes: Bytes::from(json_bytes),
    })
}

fn append_initial_snapshot_to_iceberg_table_metadata_artifact(
    artifact: &IcebergTableMetadataArtifact,
    added_data_files: &[IcebergDataFileDescriptor],
) -> Result<IcebergTableMetadataArtifact, String> {
    if artifact.metadata.current_snapshot_id().is_some() || !artifact.metadata.history().is_empty()
    {
        return Err(format!(
            "iceberg table metadata at {} already has snapshot history",
            artifact.metadata.location()
        ));
    }

    let metadata = artifact
        .metadata
        .clone()
        .into_builder(None)
        .set_branch_snapshot(
            iceberg_initial_append_snapshot(&artifact.metadata, added_data_files)?,
            ICEBERG_MAIN_BRANCH,
        )
        .map_err(|e| {
            format!(
                "failed to add initial iceberg append snapshot for {}: {e}",
                artifact.metadata.location()
            )
        })?
        .build()
        .map(|result| result.metadata)
        .map_err(|e| {
            format!(
                "failed to finalize initial iceberg append snapshot for {}: {e}",
                artifact.metadata.location()
            )
        })?;
    let json_bytes = serde_json::to_vec(&metadata).map_err(|e| {
        format!(
            "failed to serialize iceberg table metadata with initial snapshot for {}: {e}",
            artifact.metadata.location()
        )
    })?;
    Ok(IcebergTableMetadataArtifact {
        metadata,
        json_bytes: Bytes::from(json_bytes),
    })
}

fn iceberg_initial_append_snapshot(
    metadata: &IcebergSpecTableMetadata,
    added_data_files: &[IcebergDataFileDescriptor],
) -> Result<IcebergSpecSnapshot, String> {
    if added_data_files.is_empty() {
        return Err(format!(
            "cannot create initial iceberg append snapshot at {} without data files",
            metadata.location()
        ));
    }
    let added_data_files_count = added_data_files.len();
    let added_records = added_data_files.iter().try_fold(0u64, |total, file| {
        total.checked_add(file.record_count).ok_or_else(|| {
            format!(
                "iceberg added-records overflowed while summarizing snapshot at {}",
                metadata.location()
            )
        })
    })?;
    let added_files_size = added_data_files.iter().try_fold(0u64, |total, file| {
        total.checked_add(file.file_size_bytes).ok_or_else(|| {
            format!(
                "iceberg added-files-size overflowed while summarizing snapshot at {}",
                metadata.location()
            )
        })
    })?;
    let snapshot_id = fresh_iceberg_snapshot_id();
    let timestamp_ms = current_unix_timestamp_ms()?;
    let manifest_list = iceberg_initial_manifest_list_location(metadata.location(), snapshot_id)?;
    Ok(IcebergSpecSnapshot::builder()
        .with_snapshot_id(snapshot_id)
        .with_sequence_number(metadata.next_sequence_number())
        .with_timestamp_ms(timestamp_ms)
        .with_manifest_list(manifest_list)
        .with_summary(IcebergSpecSummary {
            operation: IcebergSpecOperation::Append,
            additional_properties: HashMap::from([
                (
                    "added-data-files".to_owned(),
                    added_data_files_count.to_string(),
                ),
                ("added-records".to_owned(), added_records.to_string()),
                ("added-files-size".to_owned(), added_files_size.to_string()),
            ]),
        })
        .with_schema_id(metadata.current_schema_id())
        .build())
}

async fn write_initial_iceberg_table_metadata_artifact_for_s3_dfs(
    artifact: &IcebergTableMetadataArtifact,
    dfs: &dyn Dfs,
) -> Result<IcebergMetadataFileFacts, String> {
    let metadata_location = artifact.allocate_initial_metadata_location()?;
    let object_key = iceberg_s3_object_key(&dfs.get_storage_name(), &metadata_location)?;
    let file_size_bytes = u64::try_from(artifact.json_bytes.len()).map_err(|e| {
        format!("failed to report size for iceberg table metadata object {object_key}: {e}")
    })?;
    dfs.put_object(
        object_key.clone(),
        artifact.json_bytes.clone(),
        object_key.clone(),
    )
    .await
    .map_err(|e| format!("failed to write iceberg table metadata object {object_key}: {e}"))?;
    Ok(IcebergMetadataFileFacts {
        object_key,
        metadata_location,
        file_size_bytes,
    })
}

async fn write_initial_iceberg_snapshot_manifests_for_s3_dfs(
    artifact: &IcebergTableMetadataArtifact,
    dfs: &dyn Dfs,
    added_data_files: &[IcebergDataFileDescriptor],
) -> Result<IcebergSnapshotManifestFacts, String> {
    let snapshot = artifact.metadata.current_snapshot().ok_or_else(|| {
        format!(
            "iceberg table metadata at {} has no current snapshot to materialize",
            artifact.metadata.location()
        )
    })?;
    let manifest_location = iceberg_initial_manifest_location(artifact.metadata.location())?;
    let (manifest_bytes, manifest_file) = encode_initial_iceberg_manifest_avro_bytes(
        &artifact.metadata,
        snapshot,
        &manifest_location,
        added_data_files,
    )
    .await?;
    let manifest_object_key = iceberg_s3_object_key(&dfs.get_storage_name(), &manifest_location)?;
    dfs.put_object(
        manifest_object_key.clone(),
        manifest_bytes.clone(),
        manifest_object_key.clone(),
    )
    .await
    .map_err(|e| format!("failed to write iceberg manifest object {manifest_object_key}: {e}"))?;

    let manifest_list_location = snapshot.manifest_list().to_owned();
    let manifest_list_bytes = encode_initial_iceberg_manifest_list_avro_bytes(
        &artifact.metadata,
        snapshot,
        manifest_file,
    )
    .await?;
    let manifest_list_object_key =
        iceberg_s3_object_key(&dfs.get_storage_name(), &manifest_list_location)?;
    dfs.put_object(
        manifest_list_object_key.clone(),
        manifest_list_bytes.clone(),
        manifest_list_object_key.clone(),
    )
    .await
    .map_err(|e| {
        format!("failed to write iceberg manifest list object {manifest_list_object_key}: {e}")
    })?;

    Ok(IcebergSnapshotManifestFacts {
        manifest_object_key,
        manifest_location,
        manifest_file_size_bytes: u64::try_from(manifest_bytes.len()).map_err(|e| {
            format!(
                "failed to report size for iceberg manifest object {}: {e}",
                artifact.metadata.location()
            )
        })?,
        manifest_list_object_key,
        manifest_list_location,
        manifest_list_file_size_bytes: u64::try_from(manifest_list_bytes.len()).map_err(|e| {
            format!(
                "failed to report size for iceberg manifest list object {}: {e}",
                artifact.metadata.location()
            )
        })?,
    })
}

async fn encode_initial_iceberg_manifest_avro_bytes(
    metadata: &IcebergSpecTableMetadata,
    snapshot: &IcebergSpecSnapshot,
    manifest_location: &str,
    added_data_files: &[IcebergDataFileDescriptor],
) -> Result<(Bytes, iceberg::spec::ManifestFile), String> {
    if added_data_files.is_empty() {
        return Err(format!(
            "cannot stage iceberg manifest for snapshot {} at {} without data files",
            snapshot.snapshot_id(),
            manifest_location,
        ));
    }
    let staged = with_staged_iceberg_output("manifest.avro", |output| async move {
        let entries = added_data_files
            .iter()
            .map(|added_data_file| {
                let entry_builder = IcebergSpecManifestEntry::builder()
                    .status(IcebergSpecManifestStatus::Added)
                    .data_file(added_data_file.to_iceberg_data_file()?);
                Ok(match metadata.format_version() {
                    IcebergSpecFormatVersion::V1 => {
                        entry_builder.snapshot_id(snapshot.snapshot_id()).build()
                    }
                    IcebergSpecFormatVersion::V2 => entry_builder.build(),
                })
            })
            .collect::<Result<Vec<_>, String>>()?;
        let manifest = IcebergSpecManifest::new(
            IcebergSpecManifestMetadata::builder()
                .schema(metadata.current_schema().clone())
                .schema_id(metadata.current_schema_id())
                .format_version(metadata.format_version())
                .partition_spec(metadata.default_partition_spec().as_ref().clone())
                .content(IcebergSpecManifestContentType::Data)
                .build(),
            entries,
        );
        let mut manifest_file =
            IcebergSpecManifestWriter::new(output, snapshot.snapshot_id(), vec![])
                .write(manifest)
                .await
                .map_err(|e| {
                    format!(
                        "failed to stage iceberg manifest for snapshot {} at {}: {e}",
                        snapshot.snapshot_id(),
                        manifest_location
                    )
                })?;
        manifest_file.manifest_path = manifest_location.to_owned();
        Ok(manifest_file)
    })
    .await?;
    Ok(staged)
}

async fn encode_initial_iceberg_manifest_list_avro_bytes(
    metadata: &IcebergSpecTableMetadata,
    snapshot: &IcebergSpecSnapshot,
    manifest_file: iceberg::spec::ManifestFile,
) -> Result<Bytes, String> {
    with_staged_iceberg_output("manifest-list.avro", |output| async move {
        let mut writer = match metadata.format_version() {
            IcebergSpecFormatVersion::V1 => IcebergSpecManifestListWriter::v1(
                output,
                snapshot.snapshot_id(),
                snapshot.parent_snapshot_id(),
            ),
            IcebergSpecFormatVersion::V2 => IcebergSpecManifestListWriter::v2(
                output,
                snapshot.snapshot_id(),
                snapshot.parent_snapshot_id(),
                snapshot.sequence_number(),
            ),
        };
        writer
            .add_manifests(std::iter::once(manifest_file))
            .map_err(|e| {
                format!(
                    "failed to stage iceberg manifest list for snapshot {} at {}: {e}",
                    snapshot.snapshot_id(),
                    snapshot.manifest_list(),
                )
            })?;
        writer.close().await.map_err(|e| {
            format!(
                "failed to finalize iceberg manifest list for snapshot {} at {}: {e}",
                snapshot.snapshot_id(),
                snapshot.manifest_list(),
            )
        })?;
        Ok(())
    })
    .await
    .map(|(bytes, ())| bytes)
}

async fn with_staged_iceberg_output<T, F, Fut>(
    file_name: &str,
    build: F,
) -> Result<(Bytes, T), String>
where
    F: FnOnce(iceberg::io::OutputFile) -> Fut,
    Fut: std::future::Future<Output = Result<T, String>>,
{
    let staged_location = format!(
        "memory:///packed-to-iceberg/{}/{}",
        Uuid::new_v4(),
        file_name
    );
    let file_io = IcebergFileIOBuilder::new("memory")
        .build()
        .map_err(|e| format!("failed to build in-memory iceberg file io for avro staging: {e}"))?;
    let value =
        build(file_io.new_output(&staged_location).map_err(|e| {
            format!("failed to open iceberg staging output {staged_location}: {e}")
        })?)
        .await?;
    let bytes = file_io
        .new_input(&staged_location)
        .map_err(|e| format!("failed to reopen iceberg staging output {staged_location}: {e}"))?
        .read()
        .await
        .map_err(|e| {
            format!("failed to read staged iceberg avro bytes from {staged_location}: {e}")
        })?;
    Ok((bytes, value))
}

fn iceberg_initial_data_location_for_batch(
    table_location: &str,
    batch_idx: usize,
    batch_count: usize,
) -> Result<String, String> {
    let file_name = if batch_count <= 1 {
        format!("00000-{}.parquet", Uuid::new_v4())
    } else {
        format!("00000-{batch_idx:05}-{}.parquet", Uuid::new_v4())
    };
    iceberg_table_child_location(table_location, "data", &file_name)
}

fn iceberg_initial_metadata_location(table_location: &str) -> Result<String, String> {
    iceberg_table_child_location(
        table_location,
        "metadata",
        &format!("00000-{}.metadata.json", Uuid::new_v4()),
    )
}

fn iceberg_initial_manifest_location(table_location: &str) -> Result<String, String> {
    iceberg_table_child_location(
        table_location,
        "metadata",
        &format!("{}-m0.avro", Uuid::new_v4()),
    )
}

fn iceberg_initial_manifest_list_location(
    table_location: &str,
    snapshot_id: i64,
) -> Result<String, String> {
    iceberg_table_child_location(
        table_location,
        "metadata",
        &format!("snap-{snapshot_id}-1-{}.avro", Uuid::new_v4()),
    )
}

fn iceberg_table_child_location(
    table_location: &str,
    child_dir: &str,
    file_name: &str,
) -> Result<String, String> {
    let mut url = Url::parse(table_location)
        .map_err(|e| format!("failed to parse iceberg table location {table_location}: {e}"))?;
    let path_segments = url.path_segments().ok_or_else(|| {
        format!(
            "cannot derive iceberg child location from non-hierarchical table location {table_location}"
        )
    })?;
    let segments = path_segments.collect::<Vec<_>>();
    if segments.is_empty() || segments.iter().any(|segment| segment.is_empty()) {
        return Err(format!(
            "cannot derive iceberg child location from non-normalized table location {table_location}"
        ));
    }
    {
        let mut path = url.path_segments_mut().map_err(|_| {
            format!("cannot derive iceberg child location from table location {table_location}")
        })?;
        path.pop_if_empty().push(child_dir).push(file_name);
    }
    Ok(url.to_string())
}

fn current_unix_timestamp_ms() -> Result<i64, String> {
    i64::try_from(
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_err(|e| format!("system clock drifted before unix epoch: {e}"))?
            .as_millis(),
    )
    .map_err(|e| format!("current unix timestamp exceeded i64 milliseconds: {e}"))
}

fn fresh_iceberg_snapshot_id() -> i64 {
    let mut snapshot_bytes = [0u8; 8];
    snapshot_bytes.copy_from_slice(&Uuid::new_v4().as_bytes()[..8]);
    i64::from_be_bytes(snapshot_bytes) & i64::MAX
}

fn iceberg_spec_field_from_field(field: &IcebergField) -> IcebergSpecNestedField {
    let field_type = IcebergSpecType::Primitive(match field.data_type {
        IcebergPrimitiveType::Long => IcebergSpecPrimitiveType::Long,
        IcebergPrimitiveType::String => IcebergSpecPrimitiveType::String,
        IcebergPrimitiveType::DateTime => IcebergSpecPrimitiveType::Timestamp,
    });
    if field.nullable {
        IcebergSpecNestedField::optional(field.field_id, &field.name, field_type)
    } else {
        IcebergSpecNestedField::required(field.field_id, &field.name, field_type)
    }
}

fn iceberg_spec_data_file_from_descriptor(
    descriptor: &IcebergDataFileDescriptor,
) -> Result<IcebergSpecDataFile, String> {
    IcebergSpecDataFileBuilder::default()
        .content(IcebergSpecDataContentType::Data)
        .file_path(descriptor.location.clone())
        .file_format(iceberg_spec_data_file_format(descriptor.file_format))
        .partition(IcebergSpecStruct::empty())
        .record_count(descriptor.record_count)
        .file_size_in_bytes(descriptor.file_size_bytes)
        .build()
        .map_err(|e| {
            format!(
                "failed to build iceberg data file for {}: {e}",
                descriptor.location
            )
        })
}

fn iceberg_spec_data_file_format(file_format: IcebergDataFileFormat) -> IcebergSpecDataFileFormat {
    match file_format {
        IcebergDataFileFormat::Parquet => IcebergSpecDataFileFormat::Parquet,
    }
}

fn parquet_schema_from_iceberg_fields(
    fields: &[IcebergField],
) -> Result<Arc<ParquetSchemaType>, String> {
    let parquet_fields = fields
        .iter()
        .map(parquet_type_from_iceberg_field)
        .collect::<Result<Vec<_>, _>>()?;
    ParquetSchemaType::group_type_builder("schema")
        .with_fields(parquet_fields)
        .build()
        .map(Arc::new)
        .map_err(|e| format!("failed to build parquet schema: {e}"))
}

fn parquet_type_from_iceberg_field(field: &IcebergField) -> Result<Arc<ParquetSchemaType>, String> {
    let parquet_type = match field.data_type {
        IcebergPrimitiveType::Long => {
            ParquetSchemaType::primitive_type_builder(&field.name, ParquetPhysicalType::INT64)
                .with_repetition(parquet_repetition(field))
                .with_id(Some(field.field_id))
                .build()
        }
        IcebergPrimitiveType::String => {
            ParquetSchemaType::primitive_type_builder(&field.name, ParquetPhysicalType::BYTE_ARRAY)
                .with_repetition(parquet_repetition(field))
                .with_logical_type(Some(ParquetLogicalType::String))
                .with_converted_type(ParquetConvertedType::UTF8)
                .with_id(Some(field.field_id))
                .build()
        }
        IcebergPrimitiveType::DateTime => {
            ParquetSchemaType::primitive_type_builder(&field.name, ParquetPhysicalType::INT64)
                .with_repetition(parquet_repetition(field))
                .with_logical_type(Some(ParquetLogicalType::Timestamp {
                    is_adjusted_to_u_t_c: false,
                    unit: ParquetTimeUnit::MICROS(Default::default()),
                }))
                .with_converted_type(ParquetConvertedType::TIMESTAMP_MICROS)
                .with_id(Some(field.field_id))
                .build()
        }
    };
    parquet_type.map(Arc::new).map_err(|e| {
        format!(
            "failed to build parquet column {} (field id {}): {e}",
            field.name, field.field_id
        )
    })
}

fn parquet_repetition(field: &IcebergField) -> ParquetRepetition {
    if field.nullable {
        ParquetRepetition::OPTIONAL
    } else {
        ParquetRepetition::REQUIRED
    }
}

fn write_iceberg_long_parquet_column(
    field: &IcebergField,
    field_idx: usize,
    rows: &[Vec<Option<IcebergValue>>],
    column_writer: &mut SerializedColumnWriter<'_>,
) -> Result<(), String> {
    let (values, def_levels) = collect_iceberg_long_column_values(field, field_idx, rows)?;
    let written = column_writer
        .typed::<Int64Type>()
        .write_batch(&values, def_levels.as_deref(), None)
        .map_err(|e| format!("failed to write parquet long column {}: {e}", field.name))?;
    if written != values.len() {
        return Err(format!(
            "parquet writer only wrote {written} of {} long values for column {}",
            values.len(),
            field.name
        ));
    }
    Ok(())
}

fn collect_iceberg_long_column_values(
    field: &IcebergField,
    field_idx: usize,
    rows: &[Vec<Option<IcebergValue>>],
) -> Result<(Vec<i64>, Option<Vec<i16>>), String> {
    let mut values = Vec::with_capacity(rows.len());
    let mut def_levels = field.nullable.then(|| Vec::with_capacity(rows.len()));
    for (row_idx, row) in rows.iter().enumerate() {
        match iceberg_row_value(field, field_idx, row_idx, row)? {
            Some(IcebergValue::Long(value)) => {
                values.push(*value);
                if let Some(def_levels) = def_levels.as_mut() {
                    def_levels.push(1);
                }
            }
            Some(IcebergValue::String(_) | IcebergValue::DateTimeMicros(_)) => {
                return Err(format!(
                    "row {row_idx} column {} expected long value for parquet encoding",
                    field.name
                ));
            }
            None if field.nullable => {
                def_levels
                    .as_mut()
                    .expect("nullable column has def levels")
                    .push(0);
            }
            None => {
                return Err(format!(
                    "row {row_idx} column {} is null but the Iceberg field is required",
                    field.name
                ));
            }
        }
    }
    Ok((values, def_levels))
}

fn write_iceberg_string_parquet_column(
    field: &IcebergField,
    field_idx: usize,
    rows: &[Vec<Option<IcebergValue>>],
    column_writer: &mut SerializedColumnWriter<'_>,
) -> Result<(), String> {
    let (values, def_levels) = collect_iceberg_string_column_values(field, field_idx, rows)?;
    let written = column_writer
        .typed::<ByteArrayType>()
        .write_batch(&values, def_levels.as_deref(), None)
        .map_err(|e| format!("failed to write parquet string column {}: {e}", field.name))?;
    if written != values.len() {
        return Err(format!(
            "parquet writer only wrote {written} of {} string values for column {}",
            values.len(),
            field.name
        ));
    }
    Ok(())
}

fn write_iceberg_datetime_parquet_column(
    field: &IcebergField,
    field_idx: usize,
    rows: &[Vec<Option<IcebergValue>>],
    column_writer: &mut SerializedColumnWriter<'_>,
) -> Result<(), String> {
    let (values, def_levels) = collect_iceberg_datetime_column_values(field, field_idx, rows)?;
    let written = column_writer
        .typed::<Int64Type>()
        .write_batch(&values, def_levels.as_deref(), None)
        .map_err(|e| {
            format!(
                "failed to write parquet datetime column {}: {e}",
                field.name
            )
        })?;
    if written != values.len() {
        return Err(format!(
            "parquet writer only wrote {written} of {} datetime values for column {}",
            values.len(),
            field.name
        ));
    }
    Ok(())
}

fn collect_iceberg_string_column_values(
    field: &IcebergField,
    field_idx: usize,
    rows: &[Vec<Option<IcebergValue>>],
) -> Result<(Vec<ByteArray>, Option<Vec<i16>>), String> {
    let mut values = Vec::with_capacity(rows.len());
    let mut def_levels = field.nullable.then(|| Vec::with_capacity(rows.len()));
    for (row_idx, row) in rows.iter().enumerate() {
        match iceberg_row_value(field, field_idx, row_idx, row)? {
            Some(IcebergValue::String(value)) => {
                values.push(ByteArray::from(value.as_str()));
                if let Some(def_levels) = def_levels.as_mut() {
                    def_levels.push(1);
                }
            }
            Some(IcebergValue::Long(_) | IcebergValue::DateTimeMicros(_)) => {
                return Err(format!(
                    "row {row_idx} column {} expected string value for parquet encoding",
                    field.name
                ));
            }
            None if field.nullable => {
                def_levels
                    .as_mut()
                    .expect("nullable column has def levels")
                    .push(0);
            }
            None => {
                return Err(format!(
                    "row {row_idx} column {} is null but the Iceberg field is required",
                    field.name
                ));
            }
        }
    }
    Ok((values, def_levels))
}

fn collect_iceberg_datetime_column_values(
    field: &IcebergField,
    field_idx: usize,
    rows: &[Vec<Option<IcebergValue>>],
) -> Result<(Vec<i64>, Option<Vec<i16>>), String> {
    let mut values = Vec::with_capacity(rows.len());
    let mut def_levels = field.nullable.then(|| Vec::with_capacity(rows.len()));
    for (row_idx, row) in rows.iter().enumerate() {
        match iceberg_row_value(field, field_idx, row_idx, row)? {
            Some(IcebergValue::DateTimeMicros(value)) => {
                values.push(*value);
                if let Some(def_levels) = def_levels.as_mut() {
                    def_levels.push(1);
                }
            }
            Some(IcebergValue::Long(_) | IcebergValue::String(_)) => {
                return Err(format!(
                    "row {row_idx} column {} expected datetime value for parquet encoding",
                    field.name
                ));
            }
            None if field.nullable => {
                def_levels
                    .as_mut()
                    .expect("nullable column has def levels")
                    .push(0);
            }
            None => {
                return Err(format!(
                    "row {row_idx} column {} is null but the Iceberg field is required",
                    field.name
                ));
            }
        }
    }
    Ok((values, def_levels))
}

fn iceberg_row_value<'a>(
    field: &IcebergField,
    field_idx: usize,
    row_idx: usize,
    row: &'a [Option<IcebergValue>],
) -> Result<Option<&'a IcebergValue>, String> {
    row.get(field_idx)
        .ok_or_else(|| {
            format!(
                "row {row_idx} has {} columns but parquet writer needs field {} at index {}",
                row.len(),
                field.name,
                field_idx
            )
        })
        .map(|value| value.as_ref())
}

/// Decode TiDB record KV pairs into ordered column values for export.
#[derive(Clone)]
pub struct ExportRowSchema {
    columns: Vec<ColumnInfo>,
    tipb_columns: Vec<tipb::ColumnInfo>,
    column_id_set: HashSet<i64>,
    pk_handle_column_id: Option<i64>,
    common_handle_column_ids: Vec<i64>,
}

impl ExportRowSchema {
    pub fn new(table_info: &TableInfo) -> Result<Self, String> {
        let all_columns = table_info
            .cols
            .clone()
            .ok_or_else(|| format!("table {} has no column metadata", table_info.name.o))?;
        let mut columns = all_columns.clone();
        columns.retain(|col| !col.hidden);
        columns.sort_by_key(|col| col.offset);

        let tipb_columns = convert_column_infos_to_tipb(&columns, table_info.pk_is_handle)
            .map_err(|e| {
                format!(
                    "failed to convert table {} columns to tipb: {e}",
                    table_info.name.o
                )
            })?;
        let pk_handle_column_id = if table_info.pk_is_handle {
            columns
                .iter()
                .find(|col| {
                    (col.field_type.flag as u32 & FieldTypeFlag::PRIMARY_KEY.bits())
                        == FieldTypeFlag::PRIMARY_KEY.bits()
                })
                .map(|col| col.id)
        } else {
            None
        };
        let common_handle_column_ids = if table_info.is_common_handle {
            primary_index_column_ids(table_info, &all_columns)?
        } else {
            Vec::new()
        };

        Ok(Self {
            column_id_set: columns.iter().map(|col| col.id).collect(),
            columns,
            tipb_columns,
            pk_handle_column_id,
            common_handle_column_ids,
        })
    }

    pub fn decode_record_key_value_as_strings(
        &self,
        key: &[u8],
        value: &[u8],
    ) -> Result<Vec<Option<String>>, String> {
        check_record_key(key).map_err(|e| format!("record key expected: {e}"))?;
        let row = cut_row(
            value.to_vec(),
            &self.column_id_set,
            self.tipb_columns.clone().into(),
        )
        .map_err(|e| format!("failed to cut row: {e}"))?;
        let common_handle = self.decode_common_handle_columns(key)?;
        let int_handle = if self.pk_handle_column_id.is_some() {
            Some(decode_int_handle(key).map_err(|e| format!("failed to decode int handle: {e}"))?)
        } else {
            None
        };

        let mut eval_ctx = EvalContext::default();
        let mut decoded = Vec::with_capacity(self.columns.len());
        for (column, tipb_column) in self.columns.iter().zip(self.tipb_columns.iter()) {
            let datum = if Some(column.id) == self.pk_handle_column_id {
                Some(int_handle_datum(
                    column,
                    int_handle.expect("pk handle must exist"),
                ))
            } else if let Some(datum) = common_handle.get(&column.id) {
                Some(datum.clone())
            } else if let Some(raw) = row.get(column.id) {
                let mut raw: BytesSlice<'_> = raw;
                Some(
                    decode_col_value(&mut raw, &mut eval_ctx, tipb_column)
                        .map_err(|e| format!("failed to decode column {}: {e}", column.name.o))?,
                )
            } else {
                None
            };
            decoded.push(datum.and_then(|datum| format_export_datum(column, datum)));
        }
        Ok(decoded)
    }

    fn decode_common_handle_columns(
        &self,
        key: &[u8],
    ) -> Result<std::collections::HashMap<i64, Datum>, String> {
        if self.common_handle_column_ids.is_empty() {
            return Ok(Default::default());
        }

        let mut handle = decode_common_handle(key)
            .map_err(|e| format!("failed to decode common handle: {e}"))?;
        let mut decoded = std::collections::HashMap::new();
        for column_id in &self.common_handle_column_ids {
            let tipb_column = self
                .tipb_columns
                .iter()
                .find(|col| col.get_column_id() == *column_id)
                .ok_or_else(|| {
                    format!("missing tipb column for common handle column {}", column_id)
                })?;
            let (raw, remaining) = datum::split_datum(handle, false)
                .map_err(|e| format!("failed to split common handle datum: {e}"))?;
            let mut raw: BytesSlice<'_> = raw;
            let datum = decode_col_value(&mut raw, &mut EvalContext::default(), tipb_column)
                .map_err(|e| format!("failed to decode common handle column {}: {e}", column_id))?;
            decoded.insert(*column_id, datum);
            handle = remaining;
        }
        Ok(decoded)
    }
}

fn primary_index_column_ids(
    table_info: &TableInfo,
    columns: &[ColumnInfo],
) -> Result<Vec<i64>, String> {
    let primary = table_info
        .index_info
        .as_ref()
        .and_then(|indexes| indexes.iter().find(|idx| idx.is_primary))
        .ok_or_else(|| {
            format!(
                "table {} is common handle but has no primary index",
                table_info.name.o
            )
        })?;

    primary
        .idx_cols
        .iter()
        .map(|idx_col| {
            let offset = usize::try_from(idx_col.offset)
                .map_err(|_| format!("invalid primary index offset {}", idx_col.offset))?;
            columns
                .get(offset)
                .map(|column| column.id)
                .ok_or_else(|| format!("primary index offset {} out of range", offset))
        })
        .collect()
}

fn int_handle_datum(column: &ColumnInfo, handle: i64) -> Datum {
    if (column.field_type.flag as u32 & FieldTypeFlag::UNSIGNED.bits())
        == FieldTypeFlag::UNSIGNED.bits()
    {
        Datum::U64(handle as u64)
    } else {
        Datum::I64(handle)
    }
}

fn format_export_datum(column: &ColumnInfo, datum: Datum) -> Option<String> {
    match datum {
        Datum::Null => None,
        Datum::I64(v) => Some(v.to_string()),
        Datum::U64(v) => Some(v.to_string()),
        Datum::F64(v) => Some(v.to_string()),
        Datum::Dur(v) => Some(v.to_string()),
        Datum::Dec(v) => Some(v.to_string()),
        Datum::Time(v) => Some(v.to_string()),
        Datum::Json(v) => Some(v.to_string()),
        Datum::Enum(v) => Some(v.to_string()),
        Datum::Set(v) => Some(v.to_string()),
        Datum::VectorFloat32(v) => Some(v.to_string()),
        Datum::Bytes(v) => Some(if is_textual_column(column) {
            String::from_utf8_lossy(&v).into_owned()
        } else {
            hex::encode(v)
        }),
        Datum::Min => Some("MIN".to_owned()),
        Datum::Max => Some("MAX".to_owned()),
    }
}

fn is_textual_column(column: &ColumnInfo) -> bool {
    match FieldTypeTp::from_i32(column.field_type.tp) {
        Some(
            FieldTypeTp::VarChar
            | FieldTypeTp::VarString
            | FieldTypeTp::String
            | FieldTypeTp::TinyBlob
            | FieldTypeTp::MediumBlob
            | FieldTypeTp::Blob
            | FieldTypeTp::LongBlob,
        ) => column.field_type.collate != "binary",
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use std::{
        collections::HashMap,
        env,
        sync::{Arc, Mutex},
    };

    use async_trait::async_trait;
    use cloud_encryption::MasterKey;
    use futures::executor::block_on;
    use iceberg::spec::{
        DataContentType as IcebergSpecDataContentType, DataFileFormat as IcebergSpecDataFileFormat,
        MAIN_BRANCH as ICEBERG_MAIN_BRANCH, ManifestList as IcebergSpecManifestList,
        Operation as IcebergSpecOperation, PrimitiveType as IcebergSpecPrimitiveType,
        TableMetadata as IcebergSpecTableMetadata,
        TableMetadataBuilder as IcebergSpecTableMetadataBuilder, Type as IcebergSpecType,
    };
    use kvengine::{
        ShardMeta, UserMeta, WRITE_CF, WriteBatch,
        dfs::{DFSConfig, Dfs, InMemFs, new_dfs_from_config},
        table::sstable::BlockCache,
        test_engine::{ApplyTask, KEYSPACE_ID, new_test_engine_api_v2},
        txn_chunk_manager::{TxnChunkManager, TxnChunkManagerConfig, with_pool_size},
    };
    use kvenginepb::ChangeSet;
    use parquet::{
        file::reader::{FileReader, SerializedFileReader},
        record::{Field, RowAccessor},
    };
    use schema::schema::{CiStr, FieldType, IndexColumn, IndexInfo, TableInfo};
    use tidb_query_datatype::codec::{
        Datum, datum,
        table::{append_common_handle_row_key, append_row_key, encode_row, encode_row_key},
    };
    use tikv_util::{
        codec::{bytes::encode_bytes, number::NumberEncoder},
        mpsc,
    };

    use super::*;
    use crate::{
        archive::get_packed_backup_meta_by_object_key,
        snapshot_reader::{SnapshotKvScanner, new_default_snapshot_read_ctx},
    };

    fn test_column(id: i64, offset: i64, name: &str, tp: FieldTypeTp, flag: u32) -> ColumnInfo {
        ColumnInfo {
            id,
            offset,
            name: CiStr {
                o: name.to_owned(),
                l: name.to_lowercase(),
            },
            field_type: FieldType {
                tp: tp as i32,
                flag: flag as i32,
                collate: "utf8mb4_bin".to_owned(),
                ..Default::default()
            },
            ..Default::default()
        }
    }

    fn test_table(columns: Vec<ColumnInfo>) -> TableInfo {
        TableInfo {
            id: 42,
            name: CiStr {
                o: "t".to_owned(),
                l: "t".to_owned(),
            },
            cols: Some(columns),
            ..Default::default()
        }
    }

    fn test_db(id: i64, name: &str, tables: Vec<TableInfo>) -> DbInfo {
        DbInfo {
            id,
            name: CiStr {
                o: name.to_owned(),
                l: name.to_lowercase(),
            },
            tables,
            state: schema::schema::STATE_PUBLIC,
            ..Default::default()
        }
    }

    fn test_packed_shard(shard_id: u64, start: Vec<u8>, end: Vec<u8>) -> ChangeSet {
        let mut shard = ChangeSet::new();
        shard.shard_id = shard_id;
        shard.shard_ver = 1;
        shard.sequence = 1;
        let snap = shard.mut_snapshot();
        snap.set_outer_start(start);
        snap.set_outer_end(end);
        snap.inner_key_off = ApiV2::get_keyspace_prefix_by_id(KEYSPACE_ID).len() as u32;
        snap.mut_properties().shard_id = shard_id;
        shard
    }

    fn test_named_table(id: i64, name: &str, columns: Vec<ColumnInfo>) -> TableInfo {
        TableInfo {
            id,
            name: CiStr {
                o: name.to_owned(),
                l: name.to_lowercase(),
            },
            cols: Some(columns),
            state: schema::schema::STATE_PUBLIC,
            ..Default::default()
        }
    }

    struct MockKvScanner {
        pairs: Vec<(Vec<u8>, Vec<u8>)>,
    }

    struct MockObjectDfs {
        runtime: tokio::runtime::Runtime,
        storage_name: String,
        objects: Mutex<HashMap<String, Bytes>>,
    }

    impl MockObjectDfs {
        fn new() -> Self {
            Self::with_storage_name("mock-bucket")
        }

        fn with_storage_name(storage_name: &str) -> Self {
            Self {
                runtime: tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .unwrap(),
                storage_name: storage_name.to_owned(),
                objects: Mutex::new(HashMap::new()),
            }
        }

        fn insert_object(&self, key: &str, data: Bytes) {
            self.objects.lock().unwrap().insert(key.to_owned(), data);
        }
    }

    #[async_trait]
    impl Dfs for MockObjectDfs {
        async fn exists(&self, _file_id: u64, _opts: Options) -> dfs::Result<bool> {
            Err(dfs::Error::Other("unsupported".to_owned()))
        }

        async fn size(&self, _file_id: u64, _opts: Options) -> dfs::Result<u64> {
            Err(dfs::Error::Other("unsupported".to_owned()))
        }

        async fn read_file(&self, _file_id: u64, _opts: Options) -> dfs::Result<Bytes> {
            Err(dfs::Error::Other("unsupported".to_owned()))
        }

        async fn create(&self, _file_id: u64, _data: Bytes, _opts: Options) -> dfs::Result<()> {
            Err(dfs::Error::Other("unsupported".to_owned()))
        }

        async fn remove(&self, _file_id: u64, _file_len: Option<u64>, _opts: Options) {}

        async fn permanently_remove(&self, _file_id: u64, _opts: Options) -> dfs::Result<()> {
            Ok(())
        }

        fn get_runtime(&self) -> &tokio::runtime::Runtime {
            &self.runtime
        }

        fn get_prefix(&self) -> String {
            String::new()
        }

        fn get_storage_name(&self) -> String {
            self.storage_name.clone()
        }

        async fn get_object(
            &self,
            key: String,
            _file_name: String,
            _opts: GetObjectOptions,
        ) -> dfs::Result<Bytes> {
            self.objects
                .lock()
                .unwrap()
                .get(&key)
                .cloned()
                .ok_or_else(|| dfs::Error::NoSuchKey(format!("file {key} not exist,")))
        }

        async fn put_object(
            &self,
            key: String,
            data: Bytes,
            _file_name: String,
        ) -> dfs::Result<()> {
            self.objects.lock().unwrap().insert(key, data);
            Ok(())
        }

        async fn exist(&self, key: String, _file_name: String) -> dfs::Result<bool> {
            Ok(self.objects.lock().unwrap().contains_key(&key))
        }

        async fn object_size(&self, key: String, _file_name: String) -> dfs::Result<u64> {
            self.objects
                .lock()
                .unwrap()
                .get(&key)
                .map(|data| data.len() as u64)
                .ok_or_else(|| dfs::Error::NoSuchKey(format!("file {key} not exist,")))
        }
    }

    #[async_trait]
    impl KvScanner for MockKvScanner {
        async fn scan(
            &self,
            start: &[u8],
            end: &[u8],
            _start_ts: TimeStamp,
        ) -> Result<Vec<(Vec<u8>, Vec<u8>)>, String> {
            Ok(self
                .pairs
                .iter()
                .filter(|(key, _)| key.as_slice() >= start && key.as_slice() < end)
                .cloned()
                .collect())
        }
    }

    fn write_data(wb: WriteBatch, applier_tx: &mpsc::Sender<ApplyTask>) {
        let (result_tx, result_rx) = mpsc::bounded(1);
        applier_tx.send(ApplyTask::new_wb(wb, result_tx)).unwrap();
        result_rx.recv().unwrap().unwrap();
    }

    fn db_info_key(keyspace_id: u32, db_id: i64) -> Vec<u8> {
        let mut key = ApiV2::get_keyspace_prefix_by_id(keyspace_id);
        key.extend_from_slice(b"mDBs");
        key.extend_from_slice(&encode_bytes(format!("DB:{db_id}").as_bytes()));
        key
    }

    fn table_info_key(keyspace_id: u32, db_id: i64, table_id: i64) -> Vec<u8> {
        let mut key = ApiV2::get_keyspace_prefix_by_id(keyspace_id);
        key.push(b'm');
        key.extend_from_slice(&encode_bytes(format!("DB:{db_id}").as_bytes()));
        key.encode_u64(b'h' as u64).unwrap();
        key.extend_from_slice(&encode_bytes(format!("Table:{table_id}").as_bytes()));
        key
    }

    fn schema_pairs(keyspace_id: u32, dbs: &[DbInfo]) -> Vec<(Vec<u8>, Vec<u8>)> {
        let mut pairs = Vec::new();
        for db in dbs {
            pairs.push((
                db_info_key(keyspace_id, db.id),
                serde_json::to_vec(db).unwrap(),
            ));
            for table in &db.tables {
                pairs.push((
                    table_info_key(keyspace_id, db.id, table.id),
                    serde_json::to_vec(table).unwrap(),
                ));
            }
        }
        pairs
    }

    fn table_supports_iceberg_batch(table: &TableInfo) -> bool {
        ExportRowSchema::new(table)
            .and_then(|schema| {
                schema
                    .columns
                    .iter()
                    .map(iceberg_field_from_column)
                    .collect::<Result<Vec<_>, _>>()
                    .map(|_| ())
            })
            .is_ok()
    }

    fn is_tpcc_business_table_name(table_name: &str) -> bool {
        matches!(
            table_name.to_ascii_lowercase().as_str(),
            "warehouse"
                | "district"
                | "customer"
                | "history"
                | "new_order"
                | "orders"
                | "order_line"
                | "stock"
                | "item"
        )
    }

    fn real_packed_meta_object_key() -> String {
        env::var("NATIVE_BR_REAL_PACKED_META_OBJECT_KEY").unwrap_or_else(|_| {
            "backup/tpcc300/7628844331459966093/_meta/20261504/070237.meta".to_owned()
        })
    }

    fn real_packed_meta_dfs() -> Arc<dyn Dfs> {
        new_dfs_from_config(DFSConfig {
            prefix: env::var("NATIVE_BR_REAL_PACKED_META_PREFIX").unwrap_or_default(),
            s3_endpoint: env::var("NATIVE_BR_REAL_PACKED_META_ENDPOINT")
                .unwrap_or_else(|_| "http://localhost:9000".to_owned()),
            s3_key_id: env::var("NATIVE_BR_REAL_PACKED_META_ACCESS_KEY")
                .unwrap_or_else(|_| "minioadmin".to_owned()),
            s3_secret_key: env::var("NATIVE_BR_REAL_PACKED_META_SECRET_KEY")
                .unwrap_or_else(|_| "minioadmin".to_owned()),
            s3_bucket: env::var("NATIVE_BR_REAL_PACKED_META_BUCKET")
                .unwrap_or_else(|_| "juncen-native-br".to_owned()),
            s3_region: env::var("NATIVE_BR_REAL_PACKED_META_REGION")
                .unwrap_or_else(|_| "local".to_owned()),
            ..Default::default()
        })
    }

    fn real_packed_export_context() -> PackedExportContext {
        let dfs = real_packed_meta_dfs();
        let packed =
            get_packed_backup_meta_by_object_key(dfs.as_ref(), &real_packed_meta_object_key())
                .unwrap();
        PackedExportContext::from_packed_backup(&packed, dfs, MasterKey::new(&[7u8; 32]))
    }

    fn duckdb_bin_path() -> String {
        env::var("NATIVE_BR_DUCKDB_BIN").unwrap_or_else(|_| "/workspace/ext-bin/duckdb".to_owned())
    }

    fn duckdb_s3_endpoint() -> (String, bool) {
        let endpoint = env::var("NATIVE_BR_REAL_PACKED_META_ENDPOINT")
            .unwrap_or_else(|_| "http://localhost:9000".to_owned());
        let use_ssl = endpoint.starts_with("https://");
        let stripped = endpoint
            .trim_start_matches("http://")
            .trim_start_matches("https://")
            .to_owned();
        (stripped, use_ssl)
    }

    fn duckdb_count_rows_from_iceberg_metadata_location(metadata_location: &str) -> u64 {
        let (endpoint, use_ssl) = duckdb_s3_endpoint();
        let sql = format!(
            "INSTALL httpfs; \
             LOAD httpfs; \
             INSTALL iceberg; \
             LOAD iceberg; \
             SET s3_endpoint='{endpoint}'; \
             SET s3_access_key_id='{access_key}'; \
             SET s3_secret_access_key='{secret_key}'; \
             SET s3_region='{region}'; \
             SET s3_url_style='path'; \
             SET s3_use_ssl={use_ssl}; \
             SELECT count(*) FROM iceberg_scan('{metadata_location}');",
            access_key = env::var("NATIVE_BR_REAL_PACKED_META_ACCESS_KEY")
                .unwrap_or_else(|_| "minioadmin".to_owned()),
            secret_key = env::var("NATIVE_BR_REAL_PACKED_META_SECRET_KEY")
                .unwrap_or_else(|_| "minioadmin".to_owned()),
            region = env::var("NATIVE_BR_REAL_PACKED_META_REGION")
                .unwrap_or_else(|_| "local".to_owned()),
        );
        let output = std::process::Command::new(duckdb_bin_path())
            .args(["-csv", "-noheader", "-c", &sql])
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "duckdb failed: stdout={} stderr={}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr),
        );
        String::from_utf8(output.stdout)
            .unwrap()
            .trim()
            .parse()
            .unwrap()
    }

    fn real_non_empty_iceberg_export(
        ctx: &PackedExportContext,
    ) -> (ResolvedExportTable, IcebergTableBatch) {
        let dbs = block_on(load_schema(
            ctx.kv_scanner(),
            &ApiV2::get_keyspace_prefix_by_id(ctx.keyspace_id()),
            ctx.read_ts(),
        ))
        .unwrap();
        let mut targets: Vec<(String, String)> = dbs
            .iter()
            .flat_map(|db| {
                db.tables
                    .iter()
                    .filter(|table| table_supports_iceberg_batch(table))
                    .map(move |table| (db.name.o.clone(), table.name.o.clone()))
            })
            .collect();
        targets.sort_by_key(|(database_name, table_name)| {
            (
                !is_tpcc_business_table_name(table_name),
                !table_name.eq_ignore_ascii_case("warehouse"),
                database_name.clone(),
                table_name.clone(),
            )
        });
        let mut empty_targets = Vec::new();
        for (database_name, table_name) in targets {
            let resolved = block_on(ctx.load_resolved_export_tables(&[ExportTableTarget::new(
                database_name.clone(),
                table_name.clone(),
            )]))
            .unwrap();
            let table = resolved.into_iter().next().unwrap();
            let batch = block_on(table.build_iceberg_table_batch_from(ctx)).unwrap();
            if !batch.rows.is_empty() {
                return (table, batch);
            }
            empty_targets.push(format!("{database_name}.{table_name}"));
        }
        panic!(
            "no non-empty Iceberg-supported table in real packed backup; checked {}",
            empty_targets.join(", ")
        );
    }

    fn split_iceberg_batch_rows(
        batch: &IcebergTableBatch,
        chunk_size: usize,
    ) -> Vec<IcebergTableBatch> {
        assert!(chunk_size > 0, "chunk_size must be positive");
        batch
            .rows
            .chunks(chunk_size)
            .map(|rows| IcebergTableBatch {
                database_name: batch.database_name.clone(),
                table_name: batch.table_name.clone(),
                fields: batch.fields.clone(),
                rows: rows.to_vec(),
            })
            .collect()
    }

    fn test_index_column(offset: isize, name: &str) -> IndexColumn {
        IndexColumn {
            name: CiStr {
                o: name.to_owned(),
                l: name.to_lowercase(),
            },
            offset,
            length: -1,
        }
    }

    fn test_primary_index(idx_cols: Vec<IndexColumn>) -> IndexInfo {
        IndexInfo {
            id: 1,
            idx_name: CiStr {
                o: "PRIMARY".to_owned(),
                l: "primary".to_owned(),
            },
            tbl_name: CiStr {
                o: "t".to_owned(),
                l: "t".to_owned(),
            },
            idx_cols,
            state: Default::default(),
            is_unique: true,
            is_primary: true,
            is_invisible: false,
            is_global: false,
            mv_index: None,
            vector_index: None,
            full_text_index: None,
        }
    }

    #[test]
    fn decode_row_reconstructs_pk_handle_column() {
        let table = TableInfo {
            pk_is_handle: true,
            ..test_table(vec![
                test_column(
                    1,
                    0,
                    "id",
                    FieldTypeTp::LongLong,
                    (FieldTypeFlag::PRIMARY_KEY | FieldTypeFlag::NOT_NULL).bits(),
                ),
                test_column(2, 1, "name", FieldTypeTp::VarChar, 0),
            ])
        };
        let schema = ExportRowSchema::new(&table).unwrap();
        let value = encode_row(
            &mut EvalContext::default(),
            vec![Datum::Bytes(b"alice".to_vec())],
            &[2],
        )
        .unwrap();
        let mut key = Vec::new();
        append_row_key(&mut key, 42, 7).unwrap();

        assert_eq!(
            schema
                .decode_record_key_value_as_strings(&key, &value)
                .unwrap(),
            vec![Some("7".to_owned()), Some("alice".to_owned())]
        );
    }

    #[test]
    fn decode_row_reconstructs_common_handle_columns() {
        let table = TableInfo {
            is_common_handle: true,
            index_info: Some(vec![test_primary_index(vec![
                test_index_column(0, "tenant"),
                test_index_column(1, "id"),
            ])]),
            ..test_table(vec![
                test_column(1, 0, "tenant", FieldTypeTp::VarChar, 0),
                test_column(2, 1, "id", FieldTypeTp::LongLong, 0),
                test_column(3, 2, "name", FieldTypeTp::VarChar, 0),
            ])
        };
        let schema = ExportRowSchema::new(&table).unwrap();
        let handle = datum::encode_key(
            &mut EvalContext::default(),
            &[Datum::Bytes(b"acme".to_vec()), Datum::I64(9)],
        )
        .unwrap();
        let value = encode_row(
            &mut EvalContext::default(),
            vec![Datum::Bytes(b"bob".to_vec())],
            &[3],
        )
        .unwrap();
        let mut key = Vec::new();
        append_common_handle_row_key(&mut key, 42, &handle).unwrap();

        assert_eq!(
            schema
                .decode_record_key_value_as_strings(&key, &value)
                .unwrap(),
            vec![
                Some("acme".to_owned()),
                Some("9".to_owned()),
                Some("bob".to_owned())
            ]
        );
    }

    #[test]
    fn playground_load_resolved_export_tables_from_tidb_meta() {
        let keyspace_id = 42;
        let dbs = vec![test_db(
            7,
            "Analytics",
            vec![test_named_table(
                19,
                "Orders",
                vec![test_column(1, 0, "id", FieldTypeTp::LongLong, 0)],
            )],
        )];
        let resolved = block_on(load_resolved_export_tables(
            Arc::new(MockKvScanner {
                pairs: schema_pairs(keyspace_id, &dbs),
            }),
            keyspace_id,
            TimeStamp::new(123),
            &[ExportTableTarget::new("analytics", "orders")],
        ))
        .unwrap();

        assert_eq!(resolved.len(), 1);
        assert_eq!(resolved[0].database_id, 7);
        assert_eq!(resolved[0].database_name, "Analytics");
        assert_eq!(resolved[0].table_info.id, 19);
        assert_eq!(resolved[0].table_info.name.o, "Orders");
    }

    #[test]
    fn packed_export_context_uses_packed_backup_snapshot_scanner() {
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
        let ctx = PackedExportContext::from_packed_backup(&packed, dfs, MasterKey::new(&[7u8; 32]));

        assert_eq!(ctx.keyspace_id(), KEYSPACE_ID);
        assert_eq!(ctx.read_ts(), TimeStamp::new(123));
        assert_eq!(ctx.scanner.shard_count(&keyspace_start, &keyspace_end), 2);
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

        let dfs = PackedContentDfs::from_packed_backup(inner.clone(), &packed);
        let data = inner
            .get_runtime()
            .block_on(dfs.read_file(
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

        let dfs = PackedContentDfs::from_packed_backup(inner.clone(), &PackedBackup::new());
        let err = inner
            .get_runtime()
            .block_on(dfs.read_file(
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
    fn playground_scan_table_row_key_range_from_snapshot() {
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
        let meta = ShardMeta::new(1, &shard.new_snap_access().display());
        let dfs: Arc<dyn Dfs> = Arc::new(InMemFs::new());
        let txn_chunk_manager = TxnChunkManager::new(
            vec![],
            dfs.clone(),
            BlockCache::None,
            None,
            with_pool_size(1),
            TxnChunkManagerConfig::default(),
        );
        let scanner = SnapshotKvScanner::new(
            TimeStamp::new(1),
            engine.clone(),
            vec![meta],
            new_default_snapshot_read_ctx(dfs, MasterKey::new(&[7u8; 32]), txn_chunk_manager),
        );

        let mut broad_start = ApiV2::get_keyspace_prefix_by_id(KEYSPACE_ID);
        broad_start.extend_from_slice(&encode_row_key(table_id, i64::MIN));
        let broad_pairs = block_on(<SnapshotKvScanner as KvScanner>::scan(
            &scanner,
            &broad_start,
            &ApiV2::get_keyspace_end_by_id(KEYSPACE_ID),
            TimeStamp::new(1),
        ))
        .unwrap();

        let (start, end) = table_row_key_range(KEYSPACE_ID, table_id);
        let pairs = block_on(<SnapshotKvScanner as KvScanner>::scan(
            &scanner,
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
    fn playground_scan_export_table_rows_from_snapshot() {
        let read_ts = TimeStamp::new(1);
        let table_id = 42;
        let other_table_id = 43;
        let export_table = TableInfo {
            id: table_id,
            pk_is_handle: true,
            ..test_named_table(
                table_id,
                "Orders",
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
        };
        let other_table = TableInfo {
            id: other_table_id,
            pk_is_handle: true,
            ..test_named_table(
                other_table_id,
                "Payments",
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
        };
        let db = test_db(7, "Analytics", vec![export_table.clone(), other_table]);
        let (engine, applier_tx) = new_test_engine_api_v2();
        let mut export_row_key = ApiV2::get_keyspace_prefix_by_id(KEYSPACE_ID);
        append_row_key(&mut export_row_key, table_id, 7).unwrap();
        let export_row_value = encode_row(
            &mut EvalContext::default(),
            vec![Datum::Bytes(b"alice".to_vec())],
            &[2],
        )
        .unwrap();
        let mut other_row_key = ApiV2::get_keyspace_prefix_by_id(KEYSPACE_ID);
        append_row_key(&mut other_row_key, other_table_id, 9).unwrap();
        let other_row_value = encode_row(
            &mut EvalContext::default(),
            vec![Datum::Bytes(b"bob".to_vec())],
            &[2],
        )
        .unwrap();

        let mut wb = WriteBatch::default();
        wb.reset(1);
        let user_meta = UserMeta::new(read_ts.into_inner(), 1).to_array();
        for (key, value) in schema_pairs(KEYSPACE_ID, &[db]) {
            wb.put(WRITE_CF, &key, &value, 0, &user_meta, 1);
        }
        wb.put(
            WRITE_CF,
            &export_row_key,
            &export_row_value,
            0,
            &user_meta,
            1,
        );
        wb.put(WRITE_CF, &other_row_key, &other_row_value, 0, &user_meta, 1);
        write_data(wb, &applier_tx);

        let shard = engine.get_shard(1).unwrap();
        let meta = ShardMeta::new(1, &shard.new_snap_access().display());
        let dfs: Arc<dyn Dfs> = Arc::new(InMemFs::new());
        let txn_chunk_manager = TxnChunkManager::new(
            vec![],
            dfs.clone(),
            BlockCache::None,
            None,
            with_pool_size(1),
            TxnChunkManagerConfig::default(),
        );
        let scanner = SnapshotKvScanner::new(
            read_ts,
            engine.clone(),
            vec![meta],
            new_default_snapshot_read_ctx(dfs, MasterKey::new(&[7u8; 32]), txn_chunk_manager),
        );

        let resolved = block_on(load_resolved_export_tables(
            Arc::new(scanner.clone()),
            KEYSPACE_ID,
            read_ts,
            &[ExportTableTarget::new("analytics", "orders")],
        ))
        .unwrap();
        let rows = block_on(scan_export_table_rows(
            Arc::new(scanner),
            KEYSPACE_ID,
            read_ts,
            &resolved[0],
        ))
        .unwrap();

        assert_eq!(rows.column_names, vec!["id".to_owned(), "name".to_owned()]);
        assert_eq!(
            rows.rows,
            vec![vec![Some("7".to_owned()), Some("alice".to_owned())]],
        );
    }

    #[test]
    fn playground_build_iceberg_table_batch_from_packed_export_context() {
        let read_ts = TimeStamp::new(1);
        let table_id = 42;
        let export_table = TableInfo {
            id: table_id,
            pk_is_handle: true,
            ..test_named_table(
                table_id,
                "Orders",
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
        };
        let db = test_db(7, "Analytics", vec![export_table]);
        let (engine, applier_tx) = new_test_engine_api_v2();
        let mut export_row_key = ApiV2::get_keyspace_prefix_by_id(KEYSPACE_ID);
        append_row_key(&mut export_row_key, table_id, 7).unwrap();
        let export_row_value = encode_row(
            &mut EvalContext::default(),
            vec![Datum::Bytes(b"alice".to_vec())],
            &[2],
        )
        .unwrap();

        let mut wb = WriteBatch::default();
        wb.reset(1);
        let user_meta = UserMeta::new(read_ts.into_inner(), 1).to_array();
        for (key, value) in schema_pairs(KEYSPACE_ID, &[db]) {
            wb.put(WRITE_CF, &key, &value, 0, &user_meta, 1);
        }
        wb.put(
            WRITE_CF,
            &export_row_key,
            &export_row_value,
            0,
            &user_meta,
            1,
        );
        write_data(wb, &applier_tx);

        let shard = engine.get_shard(1).unwrap();
        let meta = ShardMeta::new(1, &shard.new_snap_access().display());
        let dfs: Arc<dyn Dfs> = Arc::new(InMemFs::new());
        let txn_chunk_manager = TxnChunkManager::new(
            vec![],
            dfs.clone(),
            BlockCache::None,
            None,
            with_pool_size(1),
            TxnChunkManagerConfig::default(),
        );
        let scanner = SnapshotKvScanner::new(
            read_ts,
            engine.clone(),
            vec![meta],
            new_default_snapshot_read_ctx(dfs, MasterKey::new(&[7u8; 32]), txn_chunk_manager),
        );
        let ctx = PackedExportContext {
            keyspace_id: KEYSPACE_ID,
            read_ts,
            scanner: Arc::new(scanner),
        };

        let resolved = block_on(
            ctx.load_resolved_export_tables(&[ExportTableTarget::new("analytics", "orders")]),
        )
        .unwrap();
        let batch = block_on(resolved[0].build_iceberg_table_batch_from(&ctx)).unwrap();
        let dfs = MockObjectDfs::new();
        let published =
            block_on(resolved[0].publish_initial_table_under_s3_dfs_from(&ctx, &dfs, "warehouse"))
                .unwrap();

        assert_eq!(batch.database_name, "Analytics");
        assert_eq!(batch.table_name, "Orders");
        assert_eq!(
            batch.fields,
            vec![
                IcebergField {
                    field_id: 1,
                    name: "id".to_owned(),
                    nullable: false,
                    data_type: IcebergPrimitiveType::Long,
                },
                IcebergField {
                    field_id: 2,
                    name: "name".to_owned(),
                    nullable: true,
                    data_type: IcebergPrimitiveType::String,
                },
            ]
        );
        assert_eq!(
            batch.rows,
            vec![vec![
                Some(IcebergValue::Long(7)),
                Some(IcebergValue::String("alice".to_owned())),
            ]],
        );
        assert!(
            published
                .object_key
                .starts_with("warehouse/analytics/orders/metadata/00000-")
        );
        assert_eq!(
            published.metadata_location,
            format!("s3://mock-bucket/{}", published.object_key)
        );
    }

    #[test]
    fn resolved_table_object_key_under_appends_normalized_names() {
        let table = ResolvedExportTable {
            database_id: 7,
            database_name: "Analytics".to_owned(),
            table_info: test_named_table(
                42,
                "Orders",
                vec![test_column(1, 0, "id", FieldTypeTp::LongLong, 0)],
            ),
        };

        assert_eq!(
            table.table_object_key_under("warehouse/exports").unwrap(),
            "warehouse/exports/analytics/orders"
        );
        table
            .table_object_key_under("warehouse//exports")
            .unwrap_err();
    }

    #[test]
    fn build_iceberg_table_batch_maps_datetime_columns_to_timestamp_micros() {
        let table = ResolvedExportTable {
            database_id: 7,
            database_name: "tpcc".to_owned(),
            table_info: test_named_table(
                42,
                "orders",
                vec![
                    test_column(
                        1,
                        0,
                        "o_id",
                        FieldTypeTp::LongLong,
                        FieldTypeFlag::NOT_NULL.bits(),
                    ),
                    test_column(
                        2,
                        1,
                        "o_entry_d",
                        FieldTypeTp::DateTime,
                        FieldTypeFlag::NOT_NULL.bits(),
                    ),
                ],
            ),
        };
        let rows = ExportTableRows {
            column_names: vec!["o_id".to_owned(), "o_entry_d".to_owned()],
            rows: vec![vec![
                Some("1".to_owned()),
                Some("2024-04-20 13:14:15.123456".to_owned()),
            ]],
        };

        let batch = table.build_iceberg_table_batch(rows).unwrap();
        let fresh = batch.with_fresh_field_ids().unwrap();
        let parquet = fresh.encode_parquet_bytes().unwrap();
        let reader = SerializedFileReader::new(parquet.bytes.clone()).unwrap();
        let schema_fields = reader.metadata().file_metadata().schema().get_fields();
        let expected_micros =
            NaiveDateTime::parse_from_str("2024-04-20 13:14:15.123456", "%Y-%m-%d %H:%M:%S%.f")
                .unwrap()
                .and_utc()
                .timestamp_micros();

        assert_eq!(batch.fields[1].data_type, IcebergPrimitiveType::DateTime);
        assert_eq!(
            batch.rows[0][1],
            Some(IcebergValue::DateTimeMicros(expected_micros))
        );
        assert_eq!(
            schema_fields[1].get_basic_info().logical_type(),
            Some(ParquetLogicalType::Timestamp {
                is_adjusted_to_u_t_c: false,
                unit: ParquetTimeUnit::MICROS(Default::default()),
            })
        );
    }

    #[test]
    #[ignore = "requires local MinIO real packed backup"]
    fn playground_load_resolved_export_tables_from_real_packed_export_context() {
        test_util::init_log_for_test();

        let ctx = real_packed_export_context();
        let dbs = block_on(load_schema(
            ctx.kv_scanner(),
            &ApiV2::get_keyspace_prefix_by_id(ctx.keyspace_id()),
            ctx.read_ts(),
        ))
        .unwrap();
        let db = dbs.iter().find(|db| !db.tables.is_empty()).unwrap();
        let table = &db.tables[0];
        let resolved = block_on(ctx.load_resolved_export_tables(&[ExportTableTarget::new(
            db.name.o.clone(),
            table.name.o.clone(),
        )]))
        .unwrap();

        assert_eq!(resolved.len(), 1);
        assert_eq!(resolved[0].database_name, db.name.o);
        assert_eq!(resolved[0].table_info.name.o, table.name.o);
    }

    #[test]
    #[ignore = "requires local MinIO real packed backup"]
    fn playground_scan_export_table_rows_from_real_packed_export_context() {
        test_util::init_log_for_test();

        let ctx = real_packed_export_context();
        let dbs = block_on(load_schema(
            ctx.kv_scanner(),
            &ApiV2::get_keyspace_prefix_by_id(ctx.keyspace_id()),
            ctx.read_ts(),
        ))
        .unwrap();
        let (database_name, table_name) = dbs
            .iter()
            .flat_map(|db| {
                db.tables
                    .iter()
                    .map(move |table| (&db.name.o, &table.name.o))
            })
            .find(|(_, table_name)| table_name.eq_ignore_ascii_case("warehouse"))
            .or_else(|| {
                dbs.iter()
                    .find_map(|db| db.tables.first().map(|table| (&db.name.o, &table.name.o)))
            })
            .unwrap();
        let resolved = block_on(ctx.load_resolved_export_tables(&[ExportTableTarget::new(
            database_name.clone(),
            table_name.clone(),
        )]))
        .unwrap();
        let rows = block_on(resolved[0].scan_rows_from(&ctx)).unwrap();

        assert_eq!(resolved.len(), 1);
        assert_eq!(resolved[0].database_name, *database_name);
        assert_eq!(resolved[0].table_info.name.o, *table_name);
        assert!(!rows.column_names.is_empty());
    }

    #[test]
    #[ignore = "requires local MinIO real packed backup"]
    fn playground_build_iceberg_table_batch_from_real_packed_export_context() {
        test_util::init_log_for_test();

        let ctx = real_packed_export_context();
        let dbs = block_on(load_schema(
            ctx.kv_scanner(),
            &ApiV2::get_keyspace_prefix_by_id(ctx.keyspace_id()),
            ctx.read_ts(),
        ))
        .unwrap();
        let (database_name, table_name) = dbs
            .iter()
            .flat_map(|db| {
                db.tables
                    .iter()
                    .filter(|table| table_supports_iceberg_batch(table))
                    .map(move |table| (&db.name.o, &table.name.o))
            })
            .find(|(_, table_name)| table_name.eq_ignore_ascii_case("warehouse"))
            .or_else(|| {
                dbs.iter().find_map(|db| {
                    db.tables
                        .iter()
                        .find(|table| table_supports_iceberg_batch(table))
                        .map(|table| (&db.name.o, &table.name.o))
                })
            })
            .unwrap();
        let resolved = block_on(ctx.load_resolved_export_tables(&[ExportTableTarget::new(
            database_name.clone(),
            table_name.clone(),
        )]))
        .unwrap();
        let batch = block_on(resolved[0].build_iceberg_table_batch_from(&ctx)).unwrap();

        assert_eq!(resolved.len(), 1);
        assert_eq!(batch.database_name, *database_name);
        assert_eq!(batch.table_name, *table_name);
        assert!(!batch.fields.is_empty());
        assert!(batch.rows.iter().all(|row| row.len() == batch.fields.len()));
    }

    #[test]
    #[ignore = "requires local MinIO real packed backup"]
    fn playground_real_tpcc_business_tables_are_schema_supported_for_iceberg_batches() {
        test_util::init_log_for_test();

        let ctx = real_packed_export_context();
        let dbs = block_on(load_schema(
            ctx.kv_scanner(),
            &ApiV2::get_keyspace_prefix_by_id(ctx.keyspace_id()),
            ctx.read_ts(),
        ))
        .unwrap();
        let business_tables = dbs
            .iter()
            .flat_map(|db| {
                db.tables
                    .iter()
                    .filter(|table| is_tpcc_business_table_name(&table.name.o))
                    .map(move |table| (db.name.o.clone(), table.name.o.clone(), table))
            })
            .collect::<Vec<_>>();
        let unsupported = business_tables
            .iter()
            .filter(|(_, _, table)| !table_supports_iceberg_batch(table))
            .map(|(database_name, table_name, _)| format!("{database_name}.{table_name}"))
            .collect::<Vec<_>>();
        let found_names = business_tables
            .iter()
            .map(|(_, table_name, _)| table_name.to_ascii_lowercase())
            .collect::<std::collections::BTreeSet<_>>();
        let expected_names = [
            "warehouse",
            "district",
            "customer",
            "history",
            "new_order",
            "orders",
            "order_line",
            "stock",
            "item",
        ]
        .into_iter()
        .map(str::to_owned)
        .collect::<std::collections::BTreeSet<_>>();

        assert_eq!(found_names, expected_names);
        assert!(
            unsupported.is_empty(),
            "real TPCC business tables still blocked at Iceberg batch seam: {}",
            unsupported.join(", ")
        );
    }

    #[test]
    #[ignore = "requires local MinIO real packed backup plus DuckDB"]
    fn playground_duckdb_reads_orders_datetime_export_from_real_packed_backup() {
        test_util::init_log_for_test();

        let dfs = real_packed_meta_dfs();
        let packed =
            get_packed_backup_meta_by_object_key(dfs.as_ref(), &real_packed_meta_object_key())
                .unwrap();
        let ctx = PackedExportContext::from_packed_backup(
            &packed,
            dfs.clone(),
            MasterKey::new(&[7u8; 32]),
        );
        let dbs = block_on(load_schema(
            ctx.kv_scanner(),
            &ApiV2::get_keyspace_prefix_by_id(ctx.keyspace_id()),
            ctx.read_ts(),
        ))
        .unwrap();
        let database_name = dbs
            .iter()
            .find_map(|db| {
                db.tables
                    .iter()
                    .find(|table| table.name.o.eq_ignore_ascii_case("orders"))
                    .map(|_| db.name.o.clone())
            })
            .expect("real packed backup should expose an orders table");
        let resolved = block_on(
            ctx.load_resolved_export_tables(&[ExportTableTarget::new(database_name, "orders")]),
        )
        .unwrap();
        let batch = block_on(resolved[0].build_iceberg_table_batch_from(&ctx)).unwrap();
        let datetime_field = batch
            .fields
            .iter()
            .find(|field| field.name.eq_ignore_ascii_case("o_entry_d"))
            .unwrap();
        let warehouse_root = format!("tmp/packed-to-iceberg-datetime/{}", packed.keyspace_id);
        let facts = dfs
            .get_runtime()
            .block_on(resolved[0].publish_initial_table_under_s3_dfs_from(
                &ctx,
                dfs.as_ref(),
                &warehouse_root,
            ))
            .unwrap();

        assert_eq!(datetime_field.data_type, IcebergPrimitiveType::DateTime);
        assert!(!batch.rows.is_empty(), "tpcc.orders should not be empty");
        assert_eq!(
            duckdb_count_rows_from_iceberg_metadata_location(&facts.metadata_location),
            batch.rows.len() as u64
        );
    }

    #[test]
    #[ignore = "requires local MinIO real packed backup"]
    fn playground_encode_iceberg_table_batch_as_parquet_bytes_from_real_packed_export_context() {
        test_util::init_log_for_test();

        let ctx = real_packed_export_context();
        let dbs = block_on(load_schema(
            ctx.kv_scanner(),
            &ApiV2::get_keyspace_prefix_by_id(ctx.keyspace_id()),
            ctx.read_ts(),
        ))
        .unwrap();
        let (database_name, table_name) = dbs
            .iter()
            .flat_map(|db| {
                db.tables
                    .iter()
                    .filter(|table| table_supports_iceberg_batch(table))
                    .map(move |table| (&db.name.o, &table.name.o))
            })
            .find(|(_, table_name)| table_name.eq_ignore_ascii_case("warehouse"))
            .or_else(|| {
                dbs.iter().find_map(|db| {
                    db.tables
                        .iter()
                        .find(|table| table_supports_iceberg_batch(table))
                        .map(|table| (&db.name.o, &table.name.o))
                })
            })
            .unwrap();
        let resolved = block_on(ctx.load_resolved_export_tables(&[ExportTableTarget::new(
            database_name.clone(),
            table_name.clone(),
        )]))
        .unwrap();
        let batch = block_on(resolved[0].build_iceberg_table_batch_from(&ctx)).unwrap();
        let fresh = batch.with_fresh_field_ids().unwrap();
        let parquet = fresh.encode_parquet_bytes().unwrap();
        let reader = SerializedFileReader::new(parquet.bytes.clone()).unwrap();
        let schema_fields = reader.metadata().file_metadata().schema().get_fields();
        let metadata = IcebergSpecTableMetadataBuilder::from_table_creation(
            fresh
                .to_iceberg_table_creation(format!(
                    "s3://mock-bucket/warehouse/{}/{}",
                    fresh.database_name.to_lowercase(),
                    fresh.table_name.to_lowercase(),
                ))
                .unwrap(),
        )
        .unwrap()
        .build()
        .unwrap()
        .metadata;

        assert_eq!(resolved.len(), 1);
        assert_eq!(fresh.database_name, *database_name);
        assert_eq!(fresh.table_name, *table_name);
        assert_eq!(
            reader.metadata().file_metadata().num_rows(),
            i64::try_from(parquet.row_count).unwrap()
        );
        assert_eq!(schema_fields.len(), fresh.fields.len());
        for (parquet_field, field) in schema_fields.iter().zip(fresh.fields.iter()) {
            assert_eq!(parquet_field.get_basic_info().id(), field.field_id);
            assert_eq!(
                metadata
                    .current_schema()
                    .field_by_id(field.field_id)
                    .unwrap()
                    .name,
                field.name
            );
        }
    }

    #[test]
    #[ignore = "requires local MinIO real packed backup"]
    fn playground_write_iceberg_parquet_bytes_to_object_key_from_real_packed_backup() {
        test_util::init_log_for_test();

        let dfs = real_packed_meta_dfs();
        let packed =
            get_packed_backup_meta_by_object_key(dfs.as_ref(), &real_packed_meta_object_key())
                .unwrap();
        let ctx = PackedExportContext::from_packed_backup(
            &packed,
            dfs.clone(),
            MasterKey::new(&[7u8; 32]),
        );
        let dbs = block_on(load_schema(
            ctx.kv_scanner(),
            &ApiV2::get_keyspace_prefix_by_id(ctx.keyspace_id()),
            ctx.read_ts(),
        ))
        .unwrap();
        let (database_name, table_name) = dbs
            .iter()
            .flat_map(|db| {
                db.tables
                    .iter()
                    .filter(|table| table_supports_iceberg_batch(table))
                    .map(move |table| (&db.name.o, &table.name.o))
            })
            .find(|(_, table_name)| table_name.eq_ignore_ascii_case("warehouse"))
            .or_else(|| {
                dbs.iter().find_map(|db| {
                    db.tables
                        .iter()
                        .find(|table| table_supports_iceberg_batch(table))
                        .map(|table| (&db.name.o, &table.name.o))
                })
            })
            .unwrap();
        let resolved = block_on(ctx.load_resolved_export_tables(&[ExportTableTarget::new(
            database_name.clone(),
            table_name.clone(),
        )]))
        .unwrap();
        let batch = block_on(resolved[0].build_iceberg_table_batch_from(&ctx)).unwrap();
        let parquet = batch.encode_parquet_bytes().unwrap();
        let object_key = format!(
            "tmp/packed-to-iceberg/{}/{}/{}.parquet",
            packed.keyspace_id, resolved[0].database_id, resolved[0].table_info.id,
        );
        let facts = dfs
            .get_runtime()
            .block_on(parquet.write_to_object_key(dfs.as_ref(), object_key.clone()))
            .unwrap();
        let stored = dfs
            .get_runtime()
            .block_on(dfs.get_object(
                object_key.clone(),
                object_key.clone(),
                GetObjectOptions::default(),
            ))
            .unwrap();

        assert_eq!(facts.object_key, object_key);
        assert_eq!(facts.file_size_bytes, parquet.bytes.len() as u64);
        assert_eq!(facts.row_count, parquet.row_count);
        assert_eq!(stored, parquet.bytes);
    }

    #[test]
    #[ignore = "requires local MinIO real packed backup"]
    fn playground_describe_iceberg_data_file_for_s3_dfs_from_real_packed_backup() {
        test_util::init_log_for_test();

        let dfs = real_packed_meta_dfs();
        let packed =
            get_packed_backup_meta_by_object_key(dfs.as_ref(), &real_packed_meta_object_key())
                .unwrap();
        let ctx = PackedExportContext::from_packed_backup(
            &packed,
            dfs.clone(),
            MasterKey::new(&[7u8; 32]),
        );
        let dbs = block_on(load_schema(
            ctx.kv_scanner(),
            &ApiV2::get_keyspace_prefix_by_id(ctx.keyspace_id()),
            ctx.read_ts(),
        ))
        .unwrap();
        let (database_name, table_name) = dbs
            .iter()
            .flat_map(|db| {
                db.tables
                    .iter()
                    .filter(|table| table_supports_iceberg_batch(table))
                    .map(move |table| (&db.name.o, &table.name.o))
            })
            .find(|(_, table_name)| table_name.eq_ignore_ascii_case("warehouse"))
            .or_else(|| {
                dbs.iter().find_map(|db| {
                    db.tables
                        .iter()
                        .find(|table| table_supports_iceberg_batch(table))
                        .map(|table| (&db.name.o, &table.name.o))
                })
            })
            .unwrap();
        let resolved = block_on(ctx.load_resolved_export_tables(&[ExportTableTarget::new(
            database_name.clone(),
            table_name.clone(),
        )]))
        .unwrap();
        let batch = block_on(resolved[0].build_iceberg_table_batch_from(&ctx)).unwrap();
        let parquet = batch.encode_parquet_bytes().unwrap();
        let object_key = format!(
            "tmp/packed-to-iceberg/{}/{}/{}.parquet",
            packed.keyspace_id, resolved[0].database_id, resolved[0].table_info.id,
        );
        let facts = dfs
            .get_runtime()
            .block_on(parquet.write_to_object_key(dfs.as_ref(), object_key.clone()))
            .unwrap();

        let descriptor = facts.describe_for_s3_dfs(dfs.as_ref()).unwrap();

        assert_eq!(
            descriptor,
            IcebergDataFileDescriptor {
                location: format!("s3://{}/{}", dfs.get_storage_name(), object_key),
                file_format: IcebergDataFileFormat::Parquet,
                file_size_bytes: parquet.bytes.len() as u64,
                record_count: parquet.row_count as u64,
            }
        );
    }

    #[test]
    fn playground_build_iceberg_table_batch_from_export_rows() {
        let resolved = ResolvedExportTable {
            database_id: 7,
            database_name: "Analytics".to_owned(),
            table_info: TableInfo {
                pk_is_handle: true,
                ..test_named_table(
                    19,
                    "Orders",
                    vec![
                        test_column(
                            1,
                            0,
                            "id",
                            FieldTypeTp::LongLong,
                            (FieldTypeFlag::PRIMARY_KEY | FieldTypeFlag::NOT_NULL).bits(),
                        ),
                        test_column(2, 1, "tax", FieldTypeTp::NewDecimal, 0),
                        test_column(3, 2, "name", FieldTypeTp::VarChar, 0),
                    ],
                )
            },
        };
        let batch = resolved
            .build_iceberg_table_batch(ExportTableRows {
                column_names: vec!["id".to_owned(), "tax".to_owned(), "name".to_owned()],
                rows: vec![vec![
                    Some("7".to_owned()),
                    Some("0.0725".to_owned()),
                    Some("alice".to_owned()),
                ]],
            })
            .unwrap();

        assert_eq!(batch.database_name, "Analytics");
        assert_eq!(batch.table_name, "Orders");
        assert_eq!(
            batch.fields,
            vec![
                IcebergField {
                    field_id: 1,
                    name: "id".to_owned(),
                    nullable: false,
                    data_type: IcebergPrimitiveType::Long,
                },
                IcebergField {
                    field_id: 2,
                    name: "tax".to_owned(),
                    nullable: true,
                    data_type: IcebergPrimitiveType::String,
                },
                IcebergField {
                    field_id: 3,
                    name: "name".to_owned(),
                    nullable: true,
                    data_type: IcebergPrimitiveType::String,
                },
            ]
        );
        assert_eq!(
            batch.rows,
            vec![vec![
                Some(IcebergValue::Long(7)),
                Some(IcebergValue::String("0.0725".to_owned())),
                Some(IcebergValue::String("alice".to_owned())),
            ]],
        );
    }

    #[test]
    fn playground_encode_iceberg_table_batch_as_parquet_bytes() {
        let batch = IcebergTableBatch {
            database_name: "Analytics".to_owned(),
            table_name: "Orders".to_owned(),
            fields: vec![
                IcebergField {
                    field_id: 1,
                    name: "id".to_owned(),
                    nullable: false,
                    data_type: IcebergPrimitiveType::Long,
                },
                IcebergField {
                    field_id: 2,
                    name: "name".to_owned(),
                    nullable: true,
                    data_type: IcebergPrimitiveType::String,
                },
            ],
            rows: vec![
                vec![
                    Some(IcebergValue::Long(7)),
                    Some(IcebergValue::String("alice".to_owned())),
                ],
                vec![Some(IcebergValue::Long(8)), None],
            ],
        };

        let parquet = batch.encode_parquet_bytes().unwrap();
        let reader = SerializedFileReader::new(parquet.bytes.clone()).unwrap();
        let schema_fields = reader.metadata().file_metadata().schema().get_fields();
        let mut rows = reader.get_row_iter(None).unwrap();
        let first = rows.next().unwrap().unwrap();
        let second = rows.next().unwrap().unwrap();

        assert_eq!(parquet.row_count, 2);
        assert_eq!(reader.metadata().file_metadata().num_rows(), 2);
        assert_eq!(schema_fields[0].get_basic_info().id(), 1);
        assert_eq!(schema_fields[1].get_basic_info().id(), 2);
        assert_eq!(first.get_long(0).unwrap(), 7);
        assert_eq!(first.get_string(1).unwrap(), "alice");
        assert!(matches!(
            second.get_column_iter().nth(1).unwrap().1,
            Field::Null
        ));
        assert!(rows.next().is_none());
    }

    #[test]
    fn iceberg_table_batch_converts_to_official_schema() {
        let batch = IcebergTableBatch {
            database_name: "Analytics".to_owned(),
            table_name: "Orders".to_owned(),
            fields: vec![
                IcebergField {
                    field_id: 1,
                    name: "id".to_owned(),
                    nullable: false,
                    data_type: IcebergPrimitiveType::Long,
                },
                IcebergField {
                    field_id: 2,
                    name: "name".to_owned(),
                    nullable: true,
                    data_type: IcebergPrimitiveType::String,
                },
            ],
            rows: vec![],
        };

        let schema = batch.to_iceberg_schema().unwrap();
        let id = schema.field_by_id(1).unwrap();
        let name = schema.field_by_id(2).unwrap();

        assert_eq!(schema.highest_field_id(), 2);
        assert_eq!(id.name, "id");
        assert!(id.required);
        assert_eq!(
            id.field_type.as_ref(),
            &IcebergSpecType::Primitive(IcebergSpecPrimitiveType::Long)
        );
        assert_eq!(name.name, "name");
        assert!(!name.required);
        assert_eq!(
            name.field_type.as_ref(),
            &IcebergSpecType::Primitive(IcebergSpecPrimitiveType::String)
        );
    }

    #[test]
    fn playground_fresh_iceberg_field_ids_match_parquet_and_new_table_metadata() {
        let batch = IcebergTableBatch {
            database_name: "Analytics".to_owned(),
            table_name: "Orders".to_owned(),
            fields: vec![
                IcebergField {
                    field_id: 101,
                    name: "id".to_owned(),
                    nullable: false,
                    data_type: IcebergPrimitiveType::Long,
                },
                IcebergField {
                    field_id: 205,
                    name: "name".to_owned(),
                    nullable: true,
                    data_type: IcebergPrimitiveType::String,
                },
            ],
            rows: vec![],
        };
        let table_location = "s3://mock-bucket/warehouse/analytics/orders".to_owned();

        let drifted_metadata = IcebergSpecTableMetadataBuilder::from_table_creation(
            batch
                .to_iceberg_table_creation(table_location.clone())
                .unwrap(),
        )
        .unwrap()
        .build()
        .unwrap()
        .metadata;
        assert!(drifted_metadata.current_schema().field_by_id(101).is_none());

        let fresh = batch.with_fresh_field_ids().unwrap();
        let parquet = fresh.encode_parquet_bytes().unwrap();
        let parquet_reader = SerializedFileReader::new(parquet.bytes.clone()).unwrap();
        let parquet_fields = parquet_reader
            .metadata()
            .file_metadata()
            .schema()
            .get_fields();
        let metadata = IcebergSpecTableMetadataBuilder::from_table_creation(
            fresh
                .to_iceberg_table_creation(table_location.clone())
                .unwrap(),
        )
        .unwrap()
        .build()
        .unwrap()
        .metadata;

        assert_eq!(fresh.fields[0].field_id, 1);
        assert_eq!(fresh.fields[1].field_id, 2);
        assert_eq!(
            parquet_fields[0].get_basic_info().id(),
            fresh.fields[0].field_id
        );
        assert_eq!(
            parquet_fields[1].get_basic_info().id(),
            fresh.fields[1].field_id
        );
        assert_eq!(metadata.current_schema().field_by_id(1).unwrap().name, "id");
        assert_eq!(
            metadata.current_schema().field_by_id(2).unwrap().name,
            "name"
        );
        assert_eq!(metadata.current_schema().highest_field_id(), 2);
        assert_eq!(metadata.location(), table_location.as_str());
    }

    #[test]
    fn playground_build_initial_iceberg_table_metadata_artifact() {
        let batch = IcebergTableBatch {
            database_name: "Analytics".to_owned(),
            table_name: "Orders".to_owned(),
            fields: vec![
                IcebergField {
                    field_id: 101,
                    name: "id".to_owned(),
                    nullable: false,
                    data_type: IcebergPrimitiveType::Long,
                },
                IcebergField {
                    field_id: 205,
                    name: "name".to_owned(),
                    nullable: true,
                    data_type: IcebergPrimitiveType::String,
                },
            ],
            rows: vec![vec![
                Some(IcebergValue::Long(7)),
                Some(IcebergValue::String("alice".to_owned())),
            ]],
        };
        let table_location = "s3://mock-bucket/warehouse/analytics/orders".to_owned();

        let artifact = batch
            .build_initial_table_metadata_artifact(table_location.clone())
            .unwrap();
        let parsed =
            serde_json::from_slice::<IcebergSpecTableMetadata>(&artifact.json_bytes).unwrap();
        let metadata_json =
            serde_json::from_slice::<serde_json::Value>(&artifact.json_bytes).unwrap();

        assert_eq!(artifact.metadata, parsed);
        assert!(
            artifact
                .metadata
                .current_schema()
                .field_by_id(101)
                .is_none()
        );
        assert_eq!(
            artifact
                .metadata
                .current_schema()
                .field_by_id(1)
                .unwrap()
                .name,
            "id"
        );
        assert_eq!(
            artifact
                .metadata
                .current_schema()
                .field_by_id(2)
                .unwrap()
                .name,
            "name"
        );
        assert_eq!(artifact.metadata.current_schema().highest_field_id(), 2);
        assert_eq!(artifact.metadata.location(), table_location.as_str());
        assert_eq!(metadata_json["format-version"], 2);
        assert_eq!(metadata_json["location"], table_location);
        assert_eq!(metadata_json["last-column-id"], 2);
    }

    #[test]
    fn playground_add_initial_append_snapshot_to_iceberg_table_metadata_artifact() {
        let batch = IcebergTableBatch {
            database_name: "Analytics".to_owned(),
            table_name: "Orders".to_owned(),
            fields: vec![
                IcebergField {
                    field_id: 101,
                    name: "id".to_owned(),
                    nullable: false,
                    data_type: IcebergPrimitiveType::Long,
                },
                IcebergField {
                    field_id: 205,
                    name: "name".to_owned(),
                    nullable: true,
                    data_type: IcebergPrimitiveType::String,
                },
            ],
            rows: vec![
                vec![
                    Some(IcebergValue::Long(7)),
                    Some(IcebergValue::String("alice".to_owned())),
                ],
                vec![Some(IcebergValue::Long(8)), None],
            ],
        };
        let artifact = batch
            .build_initial_table_metadata_artifact(
                "s3://mock-bucket/warehouse/analytics/orders".to_owned(),
            )
            .unwrap();
        let descriptor = IcebergDataFileFacts {
            object_key: "warehouse/analytics/orders/data/00000.parquet".to_owned(),
            file_size_bytes: 517,
            row_count: 2,
        }
        .describe_at_location("s3://mock-bucket/warehouse/analytics/orders/data/00000.parquet")
        .unwrap();

        let appended = artifact.with_initial_append_snapshot(&descriptor).unwrap();
        let parsed =
            serde_json::from_slice::<IcebergSpecTableMetadata>(&appended.json_bytes).unwrap();
        let snapshot = appended.metadata.current_snapshot().unwrap();
        let manifest_file_name = snapshot.manifest_list().rsplit('/').next().unwrap();

        assert_eq!(appended.metadata, parsed);
        assert_eq!(
            appended.metadata.current_snapshot_id(),
            Some(snapshot.snapshot_id())
        );
        assert_eq!(appended.metadata.history().len(), 1);
        assert_eq!(
            appended
                .metadata
                .snapshot_for_ref(ICEBERG_MAIN_BRANCH)
                .unwrap()
                .snapshot_id(),
            snapshot.snapshot_id()
        );
        assert_eq!(snapshot.sequence_number(), 1);
        assert_eq!(
            snapshot.schema_id(),
            Some(appended.metadata.current_schema_id())
        );
        assert_eq!(snapshot.summary().operation, IcebergSpecOperation::Append);
        assert_eq!(
            snapshot
                .summary()
                .additional_properties
                .get("added-data-files")
                .unwrap(),
            "1"
        );
        assert_eq!(
            snapshot
                .summary()
                .additional_properties
                .get("added-records")
                .unwrap(),
            "2"
        );
        assert_eq!(
            snapshot
                .summary()
                .additional_properties
                .get("added-files-size")
                .unwrap(),
            "517"
        );
        assert!(
            snapshot
                .manifest_list()
                .starts_with("s3://mock-bucket/warehouse/analytics/orders/metadata/snap-")
        );
        assert!(manifest_file_name.starts_with(&format!("snap-{}-1-", snapshot.snapshot_id())));
        assert!(manifest_file_name.ends_with(".avro"));
    }

    #[test]
    fn playground_write_initial_iceberg_table_metadata_for_s3_dfs() {
        let batch = IcebergTableBatch {
            database_name: "Analytics".to_owned(),
            table_name: "Orders".to_owned(),
            fields: vec![
                IcebergField {
                    field_id: 101,
                    name: "id".to_owned(),
                    nullable: false,
                    data_type: IcebergPrimitiveType::Long,
                },
                IcebergField {
                    field_id: 205,
                    name: "name".to_owned(),
                    nullable: true,
                    data_type: IcebergPrimitiveType::String,
                },
            ],
            rows: vec![vec![
                Some(IcebergValue::Long(7)),
                Some(IcebergValue::String("alice".to_owned())),
            ]],
        };
        let artifact = batch
            .build_initial_table_metadata_artifact(
                "s3://mock-bucket/warehouse/analytics/orders".to_owned(),
            )
            .unwrap();
        let dfs = MockObjectDfs::new();

        let facts = block_on(artifact.write_initial_metadata_for_s3_dfs(&dfs)).unwrap();
        let stored = block_on(dfs.get_object(
            facts.object_key.clone(),
            facts.object_key.clone(),
            GetObjectOptions::default(),
        ))
        .unwrap();
        let file_name = facts.object_key.rsplit('/').next().unwrap();
        let metadata_uuid = file_name
            .strip_prefix("00000-")
            .unwrap()
            .strip_suffix(".metadata.json")
            .unwrap();

        assert_eq!(stored, artifact.json_bytes);
        assert_eq!(
            serde_json::from_slice::<IcebergSpecTableMetadata>(&stored).unwrap(),
            artifact.metadata
        );
        assert!(
            facts
                .object_key
                .starts_with("warehouse/analytics/orders/metadata/00000-")
        );
        assert!(facts.object_key.ends_with(".metadata.json"));
        Uuid::parse_str(metadata_uuid).unwrap();
        assert_eq!(
            facts.metadata_location,
            format!("s3://mock-bucket/{}", facts.object_key)
        );
        assert_eq!(facts.file_size_bytes, artifact.json_bytes.len() as u64);
    }

    #[test]
    fn playground_write_initial_iceberg_snapshot_manifests_for_s3_dfs() {
        let batch = IcebergTableBatch {
            database_name: "Analytics".to_owned(),
            table_name: "Orders".to_owned(),
            fields: vec![
                IcebergField {
                    field_id: 101,
                    name: "id".to_owned(),
                    nullable: false,
                    data_type: IcebergPrimitiveType::Long,
                },
                IcebergField {
                    field_id: 205,
                    name: "name".to_owned(),
                    nullable: true,
                    data_type: IcebergPrimitiveType::String,
                },
            ],
            rows: vec![
                vec![
                    Some(IcebergValue::Long(7)),
                    Some(IcebergValue::String("alice".to_owned())),
                ],
                vec![Some(IcebergValue::Long(8)), None],
            ],
        };
        let descriptor = IcebergDataFileFacts {
            object_key: "warehouse/analytics/orders/data/00000.parquet".to_owned(),
            file_size_bytes: 517,
            row_count: 2,
        }
        .describe_at_location("s3://mock-bucket/warehouse/analytics/orders/data/00000.parquet")
        .unwrap();
        let appended = batch
            .build_initial_table_metadata_artifact(
                "s3://mock-bucket/warehouse/analytics/orders".to_owned(),
            )
            .unwrap()
            .with_initial_append_snapshot(&descriptor)
            .unwrap();
        let dfs = MockObjectDfs::new();

        let facts =
            block_on(appended.write_initial_snapshot_manifests_for_s3_dfs(&dfs, &descriptor))
                .unwrap();
        let manifest_list_bytes = block_on(dfs.get_object(
            facts.manifest_list_object_key.clone(),
            facts.manifest_list_object_key.clone(),
            GetObjectOptions::default(),
        ))
        .unwrap();
        let manifest_bytes = block_on(dfs.get_object(
            facts.manifest_object_key.clone(),
            facts.manifest_object_key.clone(),
            GetObjectOptions::default(),
        ))
        .unwrap();
        let snapshot = appended.metadata.current_snapshot().unwrap();
        let default_spec_id = appended.metadata.default_partition_spec_id();
        let partition_type = appended
            .metadata
            .default_partition_spec()
            .partition_type(appended.metadata.current_schema())
            .unwrap();
        let manifest_list = IcebergSpecManifestList::parse_with_version(
            &manifest_list_bytes,
            appended.metadata.format_version(),
            move |spec_id| {
                if spec_id == default_spec_id {
                    Ok(Some(partition_type.clone()))
                } else {
                    Ok(None)
                }
            },
        )
        .unwrap();
        let manifest = IcebergSpecManifest::parse_avro(&manifest_bytes).unwrap();
        let manifest_list_entry = manifest_list.entries().first().unwrap();
        let manifest_entry = manifest.entries().first().unwrap();

        assert_eq!(facts.manifest_list_location, snapshot.manifest_list());
        assert_eq!(
            facts.manifest_list_file_size_bytes,
            manifest_list_bytes.len() as u64
        );
        assert_eq!(facts.manifest_file_size_bytes, manifest_bytes.len() as u64);
        assert!(
            facts
                .manifest_object_key
                .starts_with("warehouse/analytics/orders/metadata/")
        );
        assert!(facts.manifest_object_key.ends_with("-m0.avro"));
        assert_eq!(manifest_list.entries().len(), 1);
        assert_eq!(manifest_list_entry.manifest_path, facts.manifest_location);
        assert_eq!(
            manifest_list_entry.added_snapshot_id,
            snapshot.snapshot_id()
        );
        assert_eq!(
            manifest_list_entry.sequence_number,
            snapshot.sequence_number()
        );
        assert_eq!(
            manifest_list_entry.min_sequence_number,
            snapshot.sequence_number()
        );
        assert_eq!(manifest_list_entry.added_files_count, Some(1));
        assert_eq!(
            manifest_list_entry.added_rows_count,
            Some(descriptor.record_count)
        );
        assert_eq!(manifest.entries().len(), 1);
        assert_eq!(manifest_entry.status(), IcebergSpecManifestStatus::Added);
        assert_eq!(manifest_entry.file_path(), descriptor.location);
        assert_eq!(
            manifest_entry.file_size_in_bytes(),
            descriptor.file_size_bytes
        );
        assert_eq!(manifest_entry.record_count(), descriptor.record_count);
        assert_eq!(
            manifest_entry.file_format(),
            IcebergSpecDataFileFormat::Parquet
        );
        assert!(manifest_entry.data_file().partition().fields().is_empty());
    }

    #[test]
    #[ignore = "requires local MinIO real packed backup"]
    fn playground_write_initial_iceberg_snapshot_manifests_for_s3_dfs_from_real_packed_backup() {
        test_util::init_log_for_test();

        let dfs = real_packed_meta_dfs();
        let packed =
            get_packed_backup_meta_by_object_key(dfs.as_ref(), &real_packed_meta_object_key())
                .unwrap();
        let ctx = PackedExportContext::from_packed_backup(
            &packed,
            dfs.clone(),
            MasterKey::new(&[7u8; 32]),
        );
        let dbs = block_on(load_schema(
            ctx.kv_scanner(),
            &ApiV2::get_keyspace_prefix_by_id(ctx.keyspace_id()),
            ctx.read_ts(),
        ))
        .unwrap();
        let (database_name, table_name) = dbs
            .iter()
            .flat_map(|db| {
                db.tables
                    .iter()
                    .filter(|table| table_supports_iceberg_batch(table))
                    .map(move |table| (&db.name.o, &table.name.o))
            })
            .find(|(_, table_name)| table_name.eq_ignore_ascii_case("warehouse"))
            .or_else(|| {
                dbs.iter().find_map(|db| {
                    db.tables
                        .iter()
                        .find(|table| table_supports_iceberg_batch(table))
                        .map(|table| (&db.name.o, &table.name.o))
                })
            })
            .unwrap();
        let resolved = block_on(ctx.load_resolved_export_tables(&[ExportTableTarget::new(
            database_name.clone(),
            table_name.clone(),
        )]))
        .unwrap();
        let batch = block_on(resolved[0].build_iceberg_table_batch_from(&ctx)).unwrap();
        let parquet = batch.encode_parquet_bytes().unwrap();
        let table_object_key = format!(
            "tmp/packed-to-iceberg/{}/{}/{}",
            packed.keyspace_id, resolved[0].database_id, resolved[0].table_info.id,
        );
        let parquet_object_key =
            format!("{table_object_key}/data/00000-{}.parquet", Uuid::new_v4());
        let parquet_facts = dfs
            .get_runtime()
            .block_on(parquet.write_to_object_key(dfs.as_ref(), parquet_object_key))
            .unwrap();
        let descriptor = parquet_facts.describe_for_s3_dfs(dfs.as_ref()).unwrap();
        let appended = batch
            .build_initial_table_metadata_artifact(format!(
                "s3://{}/{}",
                dfs.get_storage_name(),
                table_object_key,
            ))
            .unwrap()
            .with_initial_append_snapshot(&descriptor)
            .unwrap();

        let facts = dfs
            .get_runtime()
            .block_on(
                appended.write_initial_snapshot_manifests_for_s3_dfs(dfs.as_ref(), &descriptor),
            )
            .unwrap();
        let manifest_list_bytes = dfs
            .get_runtime()
            .block_on(dfs.get_object(
                facts.manifest_list_object_key.clone(),
                facts.manifest_list_object_key.clone(),
                GetObjectOptions::default(),
            ))
            .unwrap();
        let manifest_bytes = dfs
            .get_runtime()
            .block_on(dfs.get_object(
                facts.manifest_object_key.clone(),
                facts.manifest_object_key.clone(),
                GetObjectOptions::default(),
            ))
            .unwrap();
        let snapshot = appended.metadata.current_snapshot().unwrap();
        let default_spec_id = appended.metadata.default_partition_spec_id();
        let partition_type = appended
            .metadata
            .default_partition_spec()
            .partition_type(appended.metadata.current_schema())
            .unwrap();
        let manifest_list = IcebergSpecManifestList::parse_with_version(
            &manifest_list_bytes,
            appended.metadata.format_version(),
            move |spec_id| {
                if spec_id == default_spec_id {
                    Ok(Some(partition_type.clone()))
                } else {
                    Ok(None)
                }
            },
        )
        .unwrap();
        let manifest = IcebergSpecManifest::parse_avro(&manifest_bytes).unwrap();
        let manifest_list_entry = manifest_list.entries().first().unwrap();
        let manifest_entry = manifest.entries().first().unwrap();

        assert_eq!(facts.manifest_list_location, snapshot.manifest_list());
        assert_eq!(manifest_list.entries().len(), 1);
        assert_eq!(manifest.entries().len(), 1);
        assert_eq!(manifest_list_entry.manifest_path, facts.manifest_location);
        assert_eq!(
            manifest_list_entry.added_snapshot_id,
            snapshot.snapshot_id()
        );
        assert_eq!(manifest_entry.file_path(), descriptor.location);
        assert_eq!(manifest_entry.record_count(), descriptor.record_count);
        assert_eq!(
            manifest_entry.file_format(),
            IcebergSpecDataFileFormat::Parquet
        );
    }

    #[test]
    #[ignore = "requires local MinIO real packed backup"]
    fn playground_build_initial_iceberg_table_metadata_artifact_from_real_packed_export_context() {
        test_util::init_log_for_test();

        let ctx = real_packed_export_context();
        let dbs = block_on(load_schema(
            ctx.kv_scanner(),
            &ApiV2::get_keyspace_prefix_by_id(ctx.keyspace_id()),
            ctx.read_ts(),
        ))
        .unwrap();
        let (database_name, table_name) = dbs
            .iter()
            .flat_map(|db| {
                db.tables
                    .iter()
                    .filter(|table| table_supports_iceberg_batch(table))
                    .map(move |table| (&db.name.o, &table.name.o))
            })
            .find(|(_, table_name)| table_name.eq_ignore_ascii_case("warehouse"))
            .or_else(|| {
                dbs.iter().find_map(|db| {
                    db.tables
                        .iter()
                        .find(|table| table_supports_iceberg_batch(table))
                        .map(|table| (&db.name.o, &table.name.o))
                })
            })
            .unwrap();
        let resolved = block_on(ctx.load_resolved_export_tables(&[ExportTableTarget::new(
            database_name.clone(),
            table_name.clone(),
        )]))
        .unwrap();
        let batch = block_on(resolved[0].build_iceberg_table_batch_from(&ctx)).unwrap();
        let fresh = batch.with_fresh_field_ids().unwrap();
        let artifact = batch
            .build_initial_table_metadata_artifact(format!(
                "s3://mock-bucket/warehouse/{}/{}",
                batch.database_name.to_lowercase(),
                batch.table_name.to_lowercase(),
            ))
            .unwrap();
        let parsed =
            serde_json::from_slice::<IcebergSpecTableMetadata>(&artifact.json_bytes).unwrap();

        assert_eq!(artifact.metadata, parsed);
        assert_eq!(
            artifact.metadata.current_schema().highest_field_id(),
            fresh.fields.len() as i32
        );
        for field in &fresh.fields {
            assert_eq!(
                artifact
                    .metadata
                    .current_schema()
                    .field_by_id(field.field_id)
                    .unwrap()
                    .name,
                field.name
            );
        }
    }

    #[test]
    #[ignore = "requires local MinIO real packed backup"]
    fn playground_write_initial_append_snapshot_metadata_for_s3_dfs_from_real_packed_backup() {
        test_util::init_log_for_test();

        let dfs = real_packed_meta_dfs();
        let packed =
            get_packed_backup_meta_by_object_key(dfs.as_ref(), &real_packed_meta_object_key())
                .unwrap();
        let ctx = PackedExportContext::from_packed_backup(
            &packed,
            dfs.clone(),
            MasterKey::new(&[7u8; 32]),
        );
        let dbs = block_on(load_schema(
            ctx.kv_scanner(),
            &ApiV2::get_keyspace_prefix_by_id(ctx.keyspace_id()),
            ctx.read_ts(),
        ))
        .unwrap();
        let (database_name, table_name) = dbs
            .iter()
            .flat_map(|db| {
                db.tables
                    .iter()
                    .filter(|table| table_supports_iceberg_batch(table))
                    .map(move |table| (&db.name.o, &table.name.o))
            })
            .find(|(_, table_name)| table_name.eq_ignore_ascii_case("warehouse"))
            .or_else(|| {
                dbs.iter().find_map(|db| {
                    db.tables
                        .iter()
                        .find(|table| table_supports_iceberg_batch(table))
                        .map(|table| (&db.name.o, &table.name.o))
                })
            })
            .unwrap();
        let resolved = block_on(ctx.load_resolved_export_tables(&[ExportTableTarget::new(
            database_name.clone(),
            table_name.clone(),
        )]))
        .unwrap();
        let batch = block_on(resolved[0].build_iceberg_table_batch_from(&ctx)).unwrap();
        let fresh = batch.with_fresh_field_ids().unwrap();
        let parquet = fresh.encode_parquet_bytes().unwrap();
        let table_object_key = format!(
            "tmp/packed-to-iceberg/{}/{}/{}",
            packed.keyspace_id, resolved[0].database_id, resolved[0].table_info.id,
        );
        let parquet_object_key =
            format!("{table_object_key}/data/00000-{}.parquet", Uuid::new_v4());
        let parquet_facts = dfs
            .get_runtime()
            .block_on(parquet.write_to_object_key(dfs.as_ref(), parquet_object_key))
            .unwrap();
        let descriptor = parquet_facts.describe_for_s3_dfs(dfs.as_ref()).unwrap();
        let artifact = batch
            .build_initial_table_metadata_artifact(format!(
                "s3://{}/{}",
                dfs.get_storage_name(),
                table_object_key,
            ))
            .unwrap();
        let appended = artifact.with_initial_append_snapshot(&descriptor).unwrap();

        let facts = dfs
            .get_runtime()
            .block_on(appended.write_initial_metadata_for_s3_dfs(dfs.as_ref()))
            .unwrap();
        let stored = dfs
            .get_runtime()
            .block_on(dfs.get_object(
                facts.object_key.clone(),
                facts.object_key.clone(),
                GetObjectOptions::default(),
            ))
            .unwrap();
        let parsed = serde_json::from_slice::<IcebergSpecTableMetadata>(&stored).unwrap();
        let snapshot = parsed.current_snapshot().unwrap();

        assert_eq!(stored, appended.json_bytes);
        assert_eq!(
            parsed.current_snapshot_id(),
            appended.metadata.current_snapshot_id()
        );
        assert_eq!(snapshot.summary().operation, IcebergSpecOperation::Append);
        assert_eq!(
            snapshot
                .summary()
                .additional_properties
                .get("added-records")
                .unwrap(),
            &descriptor.record_count.to_string()
        );
        assert!(snapshot.manifest_list().starts_with(&format!(
            "s3://{}/{table_object_key}/metadata/snap-",
            dfs.get_storage_name()
        )));
    }

    #[test]
    #[ignore = "requires local MinIO real packed backup"]
    fn playground_write_initial_iceberg_table_metadata_for_s3_dfs_from_real_packed_backup() {
        test_util::init_log_for_test();

        let dfs = real_packed_meta_dfs();
        let packed =
            get_packed_backup_meta_by_object_key(dfs.as_ref(), &real_packed_meta_object_key())
                .unwrap();
        let ctx = PackedExportContext::from_packed_backup(
            &packed,
            dfs.clone(),
            MasterKey::new(&[7u8; 32]),
        );
        let dbs = block_on(load_schema(
            ctx.kv_scanner(),
            &ApiV2::get_keyspace_prefix_by_id(ctx.keyspace_id()),
            ctx.read_ts(),
        ))
        .unwrap();
        let (database_name, table_name) = dbs
            .iter()
            .flat_map(|db| {
                db.tables
                    .iter()
                    .filter(|table| table_supports_iceberg_batch(table))
                    .map(move |table| (&db.name.o, &table.name.o))
            })
            .find(|(_, table_name)| table_name.eq_ignore_ascii_case("warehouse"))
            .or_else(|| {
                dbs.iter().find_map(|db| {
                    db.tables
                        .iter()
                        .find(|table| table_supports_iceberg_batch(table))
                        .map(|table| (&db.name.o, &table.name.o))
                })
            })
            .unwrap();
        let resolved = block_on(ctx.load_resolved_export_tables(&[ExportTableTarget::new(
            database_name.clone(),
            table_name.clone(),
        )]))
        .unwrap();
        let batch = block_on(resolved[0].build_iceberg_table_batch_from(&ctx)).unwrap();
        let table_object_key = format!(
            "tmp/packed-to-iceberg/{}/{}/{}",
            packed.keyspace_id, resolved[0].database_id, resolved[0].table_info.id,
        );
        let artifact = batch
            .build_initial_table_metadata_artifact(format!(
                "s3://{}/{}",
                dfs.get_storage_name(),
                table_object_key,
            ))
            .unwrap();

        let facts = dfs
            .get_runtime()
            .block_on(artifact.write_initial_metadata_for_s3_dfs(dfs.as_ref()))
            .unwrap();
        let stored = dfs
            .get_runtime()
            .block_on(dfs.get_object(
                facts.object_key.clone(),
                facts.object_key.clone(),
                GetObjectOptions::default(),
            ))
            .unwrap();

        assert_eq!(stored, artifact.json_bytes);
        assert_eq!(
            serde_json::from_slice::<IcebergSpecTableMetadata>(&stored).unwrap(),
            artifact.metadata
        );
        assert!(
            facts
                .object_key
                .starts_with(&format!("{table_object_key}/metadata/00000-"))
        );
        assert!(facts.object_key.ends_with(".metadata.json"));
        assert_eq!(
            facts.metadata_location,
            format!("s3://{}/{}", dfs.get_storage_name(), facts.object_key)
        );
        assert_eq!(facts.file_size_bytes, artifact.json_bytes.len() as u64);
    }

    #[test]
    #[ignore = "requires local MinIO real packed backup plus DuckDB"]
    fn playground_duckdb_reads_multi_batch_published_metadata_location_from_real_packed_backup() {
        test_util::init_log_for_test();

        let dfs = real_packed_meta_dfs();
        let packed =
            get_packed_backup_meta_by_object_key(dfs.as_ref(), &real_packed_meta_object_key())
                .unwrap();
        let ctx = PackedExportContext::from_packed_backup(
            &packed,
            dfs.clone(),
            MasterKey::new(&[7u8; 32]),
        );
        let (table, batch) = real_non_empty_iceberg_export(&ctx);
        assert!(
            is_tpcc_business_table_name(&table.table_info.name.o),
            "expected a tpcc business table, got {}.{} instead",
            table.database_name,
            table.table_info.name.o,
        );
        let batches = split_iceberg_batch_rows(&batch, (batch.rows.len() / 2).max(1));
        assert!(
            batches.len() >= 2,
            "expected enough rows to split {}.{} into multiple batches, got {} rows",
            table.database_name,
            table.table_info.name.o,
            batch.rows.len(),
        );
        let table_object_key = format!(
            "tmp/packed-to-iceberg/{}/{}/{}/multi-batch",
            packed.keyspace_id, table.database_id, table.table_info.id,
        );
        let facts = dfs
            .get_runtime()
            .block_on(IcebergTableBatch::publish_initial_table_batches_to_s3_dfs(
                &batches,
                dfs.as_ref(),
                table_object_key,
            ))
            .unwrap();
        let duckdb_row_count =
            duckdb_count_rows_from_iceberg_metadata_location(&facts.metadata_location);

        assert_eq!(
            duckdb_row_count,
            batch.rows.len() as u64,
            "duckdb count mismatch for multi-batch {}.{}",
            table.database_name,
            table.table_info.name.o,
        );
    }

    #[test]
    fn playground_publish_initial_iceberg_table_to_s3_dfs() {
        let batch = IcebergTableBatch {
            database_name: "Analytics".to_owned(),
            table_name: "Orders".to_owned(),
            fields: vec![
                IcebergField {
                    field_id: 101,
                    name: "id".to_owned(),
                    nullable: false,
                    data_type: IcebergPrimitiveType::Long,
                },
                IcebergField {
                    field_id: 205,
                    name: "name".to_owned(),
                    nullable: true,
                    data_type: IcebergPrimitiveType::String,
                },
            ],
            rows: vec![
                vec![
                    Some(IcebergValue::Long(7)),
                    Some(IcebergValue::String("alice".to_owned())),
                ],
                vec![Some(IcebergValue::Long(8)), None],
            ],
        };
        let dfs = MockObjectDfs::new();

        let facts =
            block_on(batch.publish_initial_table_to_s3_dfs(&dfs, "warehouse/analytics/orders"))
                .unwrap();
        let metadata_bytes = block_on(dfs.get_object(
            facts.object_key.clone(),
            facts.object_key.clone(),
            GetObjectOptions::default(),
        ))
        .unwrap();
        let metadata = serde_json::from_slice::<IcebergSpecTableMetadata>(&metadata_bytes).unwrap();
        let snapshot = metadata.current_snapshot().unwrap();
        let manifest_list_object_key =
            iceberg_s3_object_key(&dfs.get_storage_name(), snapshot.manifest_list()).unwrap();
        let manifest_list_bytes = block_on(dfs.get_object(
            manifest_list_object_key.clone(),
            manifest_list_object_key.clone(),
            GetObjectOptions::default(),
        ))
        .unwrap();
        let default_spec_id = metadata.default_partition_spec_id();
        let partition_type = metadata
            .default_partition_spec()
            .partition_type(metadata.current_schema())
            .unwrap();
        let manifest_list = IcebergSpecManifestList::parse_with_version(
            &manifest_list_bytes,
            metadata.format_version(),
            move |spec_id| {
                if spec_id == default_spec_id {
                    Ok(Some(partition_type.clone()))
                } else {
                    Ok(None)
                }
            },
        )
        .unwrap();
        let manifest_location = manifest_list
            .entries()
            .first()
            .unwrap()
            .manifest_path
            .clone();
        let manifest_object_key =
            iceberg_s3_object_key(&dfs.get_storage_name(), &manifest_location).unwrap();
        let manifest_bytes = block_on(dfs.get_object(
            manifest_object_key.clone(),
            manifest_object_key.clone(),
            GetObjectOptions::default(),
        ))
        .unwrap();
        let manifest = IcebergSpecManifest::parse_avro(&manifest_bytes).unwrap();
        let manifest_entry = manifest.entries().first().unwrap();
        let parquet_object_key =
            iceberg_s3_object_key(&dfs.get_storage_name(), manifest_entry.file_path()).unwrap();
        let parquet_bytes = block_on(dfs.get_object(
            parquet_object_key.clone(),
            parquet_object_key.clone(),
            GetObjectOptions::default(),
        ))
        .unwrap();
        let parquet_reader = SerializedFileReader::new(parquet_bytes).unwrap();
        let parquet_fields = parquet_reader
            .metadata()
            .file_metadata()
            .schema()
            .get_fields();

        assert!(
            facts
                .object_key
                .starts_with("warehouse/analytics/orders/metadata/00000-")
        );
        assert!(facts.object_key.ends_with(".metadata.json"));
        assert_eq!(
            facts.metadata_location,
            format!("s3://mock-bucket/{}", facts.object_key)
        );
        assert_eq!(metadata.current_schema().highest_field_id(), 2);
        assert!(metadata.current_schema().field_by_id(101).is_none());
        assert_eq!(manifest_list.entries().len(), 1);
        assert_eq!(manifest.entries().len(), 1);
        assert!(parquet_object_key.starts_with("warehouse/analytics/orders/data/00000-"));
        assert!(parquet_object_key.ends_with(".parquet"));
        assert_eq!(parquet_reader.metadata().file_metadata().num_rows(), 2);
        assert_eq!(parquet_fields[0].get_basic_info().id(), 1);
        assert_eq!(parquet_fields[1].get_basic_info().id(), 2);
        assert_eq!(
            manifest_entry.file_path(),
            format!("s3://mock-bucket/{parquet_object_key}")
        );
    }

    #[test]
    fn playground_publish_initial_iceberg_table_batches_to_s3_dfs() {
        let batch = IcebergTableBatch {
            database_name: "Analytics".to_owned(),
            table_name: "Orders".to_owned(),
            fields: vec![
                IcebergField {
                    field_id: 101,
                    name: "id".to_owned(),
                    nullable: false,
                    data_type: IcebergPrimitiveType::Long,
                },
                IcebergField {
                    field_id: 205,
                    name: "name".to_owned(),
                    nullable: true,
                    data_type: IcebergPrimitiveType::String,
                },
            ],
            rows: vec![
                vec![
                    Some(IcebergValue::Long(7)),
                    Some(IcebergValue::String("alice".to_owned())),
                ],
                vec![Some(IcebergValue::Long(8)), None],
                vec![
                    Some(IcebergValue::Long(9)),
                    Some(IcebergValue::String("carol".to_owned())),
                ],
            ],
        };
        let batches = split_iceberg_batch_rows(&batch, 2);
        let dfs = MockObjectDfs::new();

        let facts = block_on(IcebergTableBatch::publish_initial_table_batches_to_s3_dfs(
            &batches,
            &dfs,
            "warehouse/analytics/orders",
        ))
        .unwrap();
        let metadata_bytes = block_on(dfs.get_object(
            facts.object_key.clone(),
            facts.object_key.clone(),
            GetObjectOptions::default(),
        ))
        .unwrap();
        let metadata = serde_json::from_slice::<IcebergSpecTableMetadata>(&metadata_bytes).unwrap();
        let snapshot = metadata.current_snapshot().unwrap();
        let manifest_list_object_key =
            iceberg_s3_object_key(&dfs.get_storage_name(), snapshot.manifest_list()).unwrap();
        let manifest_list_bytes = block_on(dfs.get_object(
            manifest_list_object_key.clone(),
            manifest_list_object_key.clone(),
            GetObjectOptions::default(),
        ))
        .unwrap();
        let default_spec_id = metadata.default_partition_spec_id();
        let partition_type = metadata
            .default_partition_spec()
            .partition_type(metadata.current_schema())
            .unwrap();
        let manifest_list = IcebergSpecManifestList::parse_with_version(
            &manifest_list_bytes,
            metadata.format_version(),
            move |spec_id| {
                if spec_id == default_spec_id {
                    Ok(Some(partition_type.clone()))
                } else {
                    Ok(None)
                }
            },
        )
        .unwrap();
        let manifest_location = manifest_list
            .entries()
            .first()
            .unwrap()
            .manifest_path
            .clone();
        let manifest_object_key =
            iceberg_s3_object_key(&dfs.get_storage_name(), &manifest_location).unwrap();
        let manifest_bytes = block_on(dfs.get_object(
            manifest_object_key.clone(),
            manifest_object_key.clone(),
            GetObjectOptions::default(),
        ))
        .unwrap();
        let manifest = IcebergSpecManifest::parse_avro(&manifest_bytes).unwrap();
        let added_files = snapshot
            .summary()
            .additional_properties
            .get("added-data-files")
            .unwrap();
        let added_records = snapshot
            .summary()
            .additional_properties
            .get("added-records")
            .unwrap();

        assert_eq!(added_files, "2");
        assert_eq!(added_records, "3");
        assert_eq!(manifest_list.entries().len(), 1);
        assert_eq!(manifest.entries().len(), 2);
        assert_eq!(manifest.entries()[0].record_count(), 2);
        assert_eq!(manifest.entries()[1].record_count(), 1);
        for manifest_entry in manifest.entries() {
            let parquet_object_key =
                iceberg_s3_object_key(&dfs.get_storage_name(), manifest_entry.file_path()).unwrap();
            assert!(parquet_object_key.starts_with("warehouse/analytics/orders/data/00000-"));
            assert!(parquet_object_key.ends_with(".parquet"));
        }
    }

    #[test]
    fn playground_write_iceberg_parquet_bytes_to_object_key() {
        let batch = IcebergTableBatch {
            database_name: "Analytics".to_owned(),
            table_name: "Orders".to_owned(),
            fields: vec![
                IcebergField {
                    field_id: 1,
                    name: "id".to_owned(),
                    nullable: false,
                    data_type: IcebergPrimitiveType::Long,
                },
                IcebergField {
                    field_id: 2,
                    name: "name".to_owned(),
                    nullable: true,
                    data_type: IcebergPrimitiveType::String,
                },
            ],
            rows: vec![
                vec![
                    Some(IcebergValue::Long(7)),
                    Some(IcebergValue::String("alice".to_owned())),
                ],
                vec![Some(IcebergValue::Long(8)), None],
            ],
        };
        let parquet = batch.encode_parquet_bytes().unwrap();
        let dfs = MockObjectDfs::new();
        let object_key = "tmp/packed-to-iceberg/analytics/orders.parquet".to_owned();
        let facts = block_on(parquet.write_to_object_key(&dfs, object_key.clone())).unwrap();
        let stored = block_on(dfs.get_object(
            object_key.clone(),
            object_key.clone(),
            GetObjectOptions::default(),
        ))
        .unwrap();

        assert_eq!(facts.object_key, object_key);
        assert_eq!(facts.file_size_bytes, parquet.bytes.len() as u64);
        assert_eq!(facts.row_count, parquet.row_count);
        assert_eq!(stored, parquet.bytes);
    }

    #[test]
    fn playground_describe_iceberg_data_file_for_s3_dfs() {
        let facts = IcebergDataFileFacts {
            object_key: "tmp/packed to iceberg/analytics/orders.parquet".to_owned(),
            file_size_bytes: 517,
            row_count: 2,
        };
        let dfs = MockObjectDfs::new();

        let descriptor = facts.describe_for_s3_dfs(&dfs).unwrap();

        assert_eq!(
            descriptor,
            IcebergDataFileDescriptor {
                location: "s3://mock-bucket/tmp/packed%20to%20iceberg/analytics/orders.parquet"
                    .to_owned(),
                file_format: IcebergDataFileFormat::Parquet,
                file_size_bytes: 517,
                record_count: 2,
            }
        );
    }

    #[test]
    fn iceberg_data_file_descriptor_converts_to_official_data_file() {
        let descriptor = IcebergDataFileDescriptor {
            location: "s3://mock-bucket/tmp/packed-to-iceberg/orders.parquet".to_owned(),
            file_format: IcebergDataFileFormat::Parquet,
            file_size_bytes: 517,
            record_count: 2,
        };

        let data_file = descriptor.to_iceberg_data_file().unwrap();

        assert_eq!(data_file.content_type(), IcebergSpecDataContentType::Data);
        assert_eq!(data_file.file_path(), descriptor.location);
        assert_eq!(data_file.file_format(), IcebergSpecDataFileFormat::Parquet);
        assert_eq!(data_file.file_size_in_bytes(), 517);
        assert_eq!(data_file.record_count(), 2);
        assert!(data_file.partition().fields().is_empty());
    }

    #[test]
    fn describe_iceberg_data_file_for_s3_dfs_rejects_missing_storage_name() {
        let facts = IcebergDataFileFacts {
            object_key: "tmp/packed-to-iceberg/orders.parquet".to_owned(),
            file_size_bytes: 517,
            row_count: 2,
        };
        let err = facts
            .describe_for_s3_dfs(&MockObjectDfs::with_storage_name(""))
            .unwrap_err();

        assert_eq!(
            err,
            "cannot build s3 iceberg location without DFS storage name"
        );
    }

    #[test]
    fn build_iceberg_table_batch_rejects_reordered_columns() {
        let resolved = ResolvedExportTable {
            database_id: 7,
            database_name: "Analytics".to_owned(),
            table_info: TableInfo {
                pk_is_handle: true,
                ..test_named_table(
                    19,
                    "Orders",
                    vec![
                        test_column(1, 0, "id", FieldTypeTp::LongLong, 0),
                        test_column(2, 1, "name", FieldTypeTp::VarChar, 0),
                    ],
                )
            },
        };

        let err = resolved
            .build_iceberg_table_batch(ExportTableRows {
                column_names: vec!["name".to_owned(), "id".to_owned()],
                rows: vec![vec![Some("alice".to_owned()), Some("7".to_owned())]],
            })
            .unwrap_err();

        assert_eq!(
            err,
            "row columns [\"name\", \"id\"] do not match resolved table columns [\"id\", \"name\"]"
        );
    }

    #[test]
    fn resolve_export_tables_rejects_missing_table() {
        let err = resolve_export_tables(
            &[test_db(
                7,
                "Analytics",
                vec![test_named_table(
                    19,
                    "Orders",
                    vec![test_column(1, 0, "id", FieldTypeTp::LongLong, 0)],
                )],
            )],
            &[ExportTableTarget::new("analytics", "payments")],
        )
        .unwrap_err();

        assert_eq!(err, "table analytics.payments not found");
    }
}
