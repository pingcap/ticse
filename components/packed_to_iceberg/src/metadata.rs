// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    collections::HashMap,
    sync::Arc,
    time::{SystemTime, UNIX_EPOCH},
};

use bytes::Bytes;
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
use kvengine::dfs::Dfs;
use url::Url;
use uuid::Uuid;

use crate::{IcebergDataFileFacts, IcebergField, IcebergPrimitiveType, IcebergTableBatch};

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
pub(crate) async fn publish_initial_iceberg_table_batches_to_s3_dfs(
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

pub(crate) fn relative_object_key_child(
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

pub(crate) fn iceberg_s3_location(storage_name: &str, object_key: &str) -> Result<String, String> {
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

pub(crate) fn iceberg_s3_object_key(storage_name: &str, location: &str) -> Result<String, String> {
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

pub(crate) fn iceberg_spec_schema_from_fields(
    fields: &[IcebergField],
) -> Result<IcebergSpecSchema, String> {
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

pub(crate) fn iceberg_table_creation_from_batch(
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

pub(crate) fn build_initial_iceberg_table_metadata_artifact(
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

pub(crate) fn append_initial_snapshot_to_iceberg_table_metadata_artifact(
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

pub(crate) async fn write_initial_iceberg_table_metadata_artifact_for_s3_dfs(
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

pub(crate) async fn write_initial_iceberg_snapshot_manifests_for_s3_dfs(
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

pub(crate) fn iceberg_initial_metadata_location(table_location: &str) -> Result<String, String> {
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

pub(crate) fn iceberg_spec_data_file_from_descriptor(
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
