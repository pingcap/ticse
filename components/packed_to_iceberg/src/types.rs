// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use bytes::Bytes;
use iceberg::{
    TableCreation,
    spec::{
        DataFile as IcebergSpecDataFile, Schema as IcebergSpecSchema,
        TableMetadata as IcebergSpecTableMetadata,
    },
};
use kvengine::dfs::Dfs;
use schema::schema::TableInfo;

use crate::{
    context::PackedExportContext,
    export::{convert_iceberg_row, iceberg_field_from_column, scan_export_table_rows},
    metadata::{
        append_initial_snapshot_to_iceberg_table_metadata_artifact,
        build_initial_iceberg_table_metadata_artifact, iceberg_initial_metadata_location,
        iceberg_s3_location, iceberg_spec_data_file_from_descriptor,
        iceberg_spec_schema_from_fields, iceberg_table_creation_from_batch,
        publish_initial_iceberg_table_batches_to_s3_dfs, relative_object_key_child,
        write_initial_iceberg_snapshot_manifests_for_s3_dfs,
        write_initial_iceberg_table_metadata_artifact_for_s3_dfs,
    },
    parquet::{encode_iceberg_parquet_bytes, write_iceberg_parquet_bytes_to_object_key},
    row_schema::ExportRowSchema,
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

    pub(crate) fn normalized(&self) -> (String, String) {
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
