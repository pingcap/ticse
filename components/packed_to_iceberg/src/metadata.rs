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
        Operation as IcebergSpecOperation, Schema as IcebergSpecSchema,
        Snapshot as IcebergSpecSnapshot, Struct as IcebergSpecStruct,
        Summary as IcebergSpecSummary, TableMetadata as IcebergSpecTableMetadata,
        TableMetadataBuilder as IcebergSpecTableMetadataBuilder,
    },
};
use url::Url;
use uuid::Uuid;

use crate::{
    ErrorKind, IcebergColumnBatch, IcebergDataFileFacts, Result, ResultContext,
    context::PackedExportContext,
};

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

impl IcebergColumnBatch {
    /// Convert the current batch columns into an official Iceberg schema.
    pub fn to_iceberg_schema(&self) -> Result<IcebergSpecSchema> {
        let iceberg_fields = self
            .columns
            .iter()
            .map(|column| Arc::new(column.field.clone()))
            .collect::<Vec<_>>();
        IcebergSpecSchema::builder()
            .with_fields(iceberg_fields)
            .build()
            .with_context("failed to build iceberg schema")
    }

    /// Assemble the official Iceberg table-creation input for this table once
    /// the caller has chosen the table root location.
    pub fn to_iceberg_table_creation(
        &self,
        table_location: impl Into<String>,
    ) -> Result<TableCreation> {
        let table_location = table_location.into();
        if table_location.is_empty() {
            return Err(ErrorKind::RawMessage(
                "iceberg table location cannot be empty".to_string(),
            )
            .into());
        }
        Ok(TableCreation::builder()
            .name(self.table_name.clone())
            .location(table_location)
            .schema(self.to_iceberg_schema()?)
            .build())
    }

    /// Build the first Iceberg table metadata for a brand-new table.
    ///
    /// This path normalizes field ids through `with_fresh_field_ids()` before
    /// invoking Iceberg's new-table metadata builder, so metadata uses the
    /// same fresh-id authority as the matching parquet path.
    pub fn build_initial_table_metadata(
        &self,
        table_location: impl Into<String>,
    ) -> Result<IcebergSpecTableMetadata> {
        let fresh = self.with_fresh_field_ids()?;
        IcebergSpecTableMetadataBuilder::from_table_creation(
            fresh.to_iceberg_table_creation(table_location.into())?,
        )
        .with_context(format_args!(
            "failed to start iceberg table metadata builder for {}.{}",
            self.database_name, self.table_name
        ))
        .and_then(|builder| {
            builder
                .build()
                .map(|result| result.metadata)
                .with_context(format_args!(
                    "failed to build iceberg table metadata for {}.{}",
                    self.database_name, self.table_name
                ))
        })
    }
}

/// Extra table-metadata construction used by the packed export path.
pub trait IcebergTableMetadataExt {
    /// Add the first append snapshot edge to brand-new table metadata,
    /// pointing at the already-written data files.
    fn with_initial_append_snapshot_files(
        &self,
        added_data_files: &[IcebergSpecDataFile],
    ) -> Result<IcebergSpecTableMetadata>;

    fn initial_append_snapshot(
        &self,
        added_data_files: &[IcebergSpecDataFile],
    ) -> Result<IcebergSpecSnapshot>;

    fn manifest_for_snapshot_added_files(
        &self,
        snapshot: &IcebergSpecSnapshot,
        added_data_files: &[IcebergSpecDataFile],
    ) -> Result<IcebergSpecManifest>;
}

impl IcebergTableMetadataExt for IcebergSpecTableMetadata {
    fn with_initial_append_snapshot_files(
        &self,
        added_data_files: &[IcebergSpecDataFile],
    ) -> Result<IcebergSpecTableMetadata> {
        if self.current_snapshot_id().is_some() || !self.history().is_empty() {
            return Err(ErrorKind::RawMessage(
                format_args!(
                    "iceberg table metadata at {} already has snapshot history",
                    self.location()
                )
                .to_string(),
            )
            .into());
        }

        let metadata = self
            .clone()
            .into_builder(None)
            .set_branch_snapshot(
                self.initial_append_snapshot(added_data_files)?,
                ICEBERG_MAIN_BRANCH,
            )
            .with_context(format_args!(
                "failed to add initial iceberg append snapshot for {}",
                self.location()
            ))?
            .build()
            .map(|result| result.metadata)
            .with_context(format_args!(
                "failed to finalize initial iceberg append snapshot for {}",
                self.location()
            ))?;
        Ok(metadata)
    }

    fn initial_append_snapshot(
        &self,
        added_data_files: &[IcebergSpecDataFile],
    ) -> Result<IcebergSpecSnapshot> {
        if added_data_files.is_empty() {
            return Err(ErrorKind::RawMessage(
                format_args!(
                    "cannot create initial iceberg append snapshot at {} without data files",
                    self.location()
                )
                .to_string(),
            )
            .into());
        }
        let added_data_files_count = added_data_files.len();
        let added_records = added_data_files.iter().try_fold(0u64, |total, file| {
            total.checked_add(file.record_count()).ok_or_else(|| {
                ErrorKind::RawMessage(
                    format_args!(
                        "iceberg added-records overflowed while summarizing snapshot at {}",
                        self.location()
                    )
                    .to_string(),
                )
            })
        })?;
        let added_files_size = added_data_files.iter().try_fold(0u64, |total, file| {
            total.checked_add(file.file_size_in_bytes()).ok_or_else(|| {
                ErrorKind::RawMessage(
                    format_args!(
                        "iceberg added-files-size overflowed while summarizing snapshot at {}",
                        self.location()
                    )
                    .to_string(),
                )
            })
        })?;
        let mut snapshot_bytes = [0u8; 8];
        snapshot_bytes.copy_from_slice(&Uuid::new_v4().as_bytes()[..8]);
        let snapshot_id = i64::from_be_bytes(snapshot_bytes) & i64::MAX;
        let timestamp_ms = i64::try_from(
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .with_context("system clock drifted before unix epoch")?
                .as_millis(),
        )
        .with_context("current unix timestamp exceeded i64 milliseconds")?;
        let manifest_list = IcebergTableLocation::new(self.location())
            .initial_manifest_list_location(snapshot_id)?;
        Ok(IcebergSpecSnapshot::builder()
            .with_snapshot_id(snapshot_id)
            .with_sequence_number(self.next_sequence_number())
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
            .with_schema_id(self.current_schema_id())
            .build())
    }

    fn manifest_for_snapshot_added_files(
        &self,
        snapshot: &IcebergSpecSnapshot,
        added_data_files: &[IcebergSpecDataFile],
    ) -> Result<IcebergSpecManifest> {
        if added_data_files.is_empty() {
            return Err(ErrorKind::RawMessage(
                format_args!(
                    "cannot build iceberg manifest for snapshot {} without data files",
                    snapshot.snapshot_id(),
                )
                .to_string(),
            )
            .into());
        }
        let entries = added_data_files
            .iter()
            .map(|added_data_file| {
                let entry_builder = IcebergSpecManifestEntry::builder()
                    .status(IcebergSpecManifestStatus::Added)
                    .data_file(added_data_file.clone());
                Ok(match self.format_version() {
                    IcebergSpecFormatVersion::V1 => {
                        entry_builder.snapshot_id(snapshot.snapshot_id()).build()
                    }
                    IcebergSpecFormatVersion::V2 => entry_builder.build(),
                })
            })
            .collect::<Result<Vec<_>>>()?;
        Ok(IcebergSpecManifest::new(
            IcebergSpecManifestMetadata::builder()
                .schema(self.current_schema().clone())
                .schema_id(self.current_schema_id())
                .format_version(self.format_version())
                .partition_spec(self.default_partition_spec().as_ref().clone())
                .content(IcebergSpecManifestContentType::Data)
                .build(),
            entries,
        ))
    }
}

impl IcebergDataFileFacts {
    /// Promote these persisted object facts into the first metadata-facing
    /// Iceberg data-file description once a fully qualified file location is
    /// known.
    pub fn describe_at_location(&self, location: impl Into<String>) -> Result<IcebergSpecDataFile> {
        let location = location.into();
        if location.is_empty() {
            return Err(ErrorKind::RawMessage(
                "iceberg data file location cannot be empty".to_string(),
            )
            .into());
        }
        let record_count = u64::try_from(self.row_count).with_context(format_args!(
            "failed to report iceberg record count for {}",
            self.object_key
        ))?;
        IcebergSpecDataFileBuilder::default()
            .content(IcebergSpecDataContentType::Data)
            .file_path(location.clone())
            .file_format(IcebergSpecDataFileFormat::Parquet)
            .partition(IcebergSpecStruct::empty())
            .record_count(record_count)
            .file_size_in_bytes(self.file_size_bytes)
            .build()
            .map_err(|e| {
                ErrorKind::RawMessage(
                    format_args!("failed to build iceberg data file for {location}: {e}")
                        .to_string(),
                )
                .into()
            })
    }
}

impl PackedExportContext {
    /// Publish compatible in-memory batches as one brand-new Iceberg table.
    pub async fn publish_initial_table_batches(
        &mut self,
        batches: &[IcebergColumnBatch],
        table_object_key: impl Into<String>,
    ) -> Result<IcebergMetadataFileFacts> {
        let table_object_key = table_object_key.into();
        let Some((first_batch, rest_batches)) = batches.split_first() else {
            return Err(ErrorKind::RawMessage(
                "cannot publish iceberg table from zero batches".to_string(),
            )
            .into());
        };
        let fresh_batches = first_batch.fresh_publish_batches_with(rest_batches)?;
        let table_location = self.s3_location(&table_object_key)?;
        let table_root = IcebergTableLocation::new(&table_location);
        let mut descriptors = Vec::with_capacity(fresh_batches.len());
        for (batch_idx, batch) in fresh_batches.iter().enumerate() {
            let data_location =
                table_root.initial_data_location_for_batch(batch_idx, fresh_batches.len())?;
            let data_object_key = self.s3_object_key(&data_location)?;
            let parquet = batch.encode_parquet_bytes()?;
            let parquet_facts = self.write_parquet_object(&parquet, data_object_key).await?;
            descriptors.push(parquet_facts.describe_at_location(data_location)?);
        }
        let metadata = fresh_batches[0].build_initial_table_metadata(table_location)?;
        let appended = metadata.with_initial_append_snapshot_files(&descriptors)?;

        self.write_initial_snapshot_manifest_files(&appended, &descriptors)
            .await?;
        self.write_initial_metadata(&appended).await
    }

    /// Write the first table metadata JSON to object storage.
    pub async fn write_initial_metadata(
        &mut self,
        metadata: &IcebergSpecTableMetadata,
    ) -> Result<IcebergMetadataFileFacts> {
        let metadata_location =
            IcebergTableLocation::new(metadata.location()).initial_metadata_location()?;
        let object_key = self.s3_object_key(&metadata_location)?;
        let json_bytes = Bytes::from(serde_json::to_vec(metadata).with_context(format_args!(
            "failed to serialize iceberg table metadata for {}",
            metadata.location()
        ))?);
        let file_size_bytes = u64::try_from(json_bytes.len()).with_context(format_args!(
            "failed to report size for iceberg table metadata object {object_key}"
        ))?;
        self.put_object(object_key.clone(), json_bytes).await?;
        Ok(IcebergMetadataFileFacts {
            object_key,
            metadata_location,
            file_size_bytes,
        })
    }

    /// Write the first manifest file and manifest-list avro for this table's
    /// current snapshot when it references several data files.
    pub async fn write_initial_snapshot_manifest_files(
        &mut self,
        metadata: &IcebergSpecTableMetadata,
        added_data_files: &[IcebergSpecDataFile],
    ) -> Result<IcebergSnapshotManifestFacts> {
        let snapshot = metadata.current_snapshot().ok_or_else(|| {
            ErrorKind::RawMessage(
                format_args!(
                    "iceberg table metadata at {} has no current snapshot to materialize",
                    metadata.location()
                )
                .to_string(),
            )
        })?;
        let manifest_location =
            IcebergTableLocation::new(metadata.location()).initial_manifest_location()?;
        let manifest = metadata.manifest_for_snapshot_added_files(snapshot, added_data_files)?;
        let (manifest_bytes, manifest_file) = self
            .stage_manifest_avro(manifest, snapshot.snapshot_id(), &manifest_location)
            .await?;
        let manifest_object_key = self.s3_object_key(&manifest_location)?;
        self.put_object(manifest_object_key.clone(), manifest_bytes.clone())
            .await?;

        let manifest_list_location = snapshot.manifest_list().to_owned();
        let manifest_list_bytes = self
            .stage_manifest_list_avro(metadata, snapshot, manifest_file)
            .await?;
        let manifest_list_object_key = self.s3_object_key(&manifest_list_location)?;
        self.put_object(
            manifest_list_object_key.clone(),
            manifest_list_bytes.clone(),
        )
        .await?;

        Ok(IcebergSnapshotManifestFacts {
            manifest_object_key,
            manifest_location,
            manifest_file_size_bytes: u64::try_from(manifest_bytes.len()).with_context(
                format_args!(
                    "failed to report size for iceberg manifest object {}",
                    metadata.location()
                ),
            )?,
            manifest_list_object_key,
            manifest_list_location,
            manifest_list_file_size_bytes: u64::try_from(manifest_list_bytes.len()).with_context(
                format_args!(
                    "failed to report size for iceberg manifest list object {}",
                    metadata.location()
                ),
            )?,
        })
    }

    async fn stage_manifest_avro(
        &mut self,
        manifest: IcebergSpecManifest,
        snapshot_id: i64,
        manifest_location: &str,
    ) -> Result<(Bytes, iceberg::spec::ManifestFile)> {
        let staged_location = format!(
            "memory:///packed-to-iceberg/{}/manifest.avro",
            Uuid::new_v4()
        );
        let file_io = self.iceberg_memory_file_io()?;
        let output = file_io
            .new_output(&staged_location)
            .with_context(format_args!(
                "failed to open iceberg staging output {staged_location}"
            ))?;
        let mut manifest_file = IcebergSpecManifestWriter::new(output, snapshot_id, vec![])
            .write(manifest)
            .await
            .with_context(format_args!(
                "failed to stage iceberg manifest for snapshot {snapshot_id} at {manifest_location}"
            ))?;
        manifest_file.manifest_path = manifest_location.to_owned();
        let bytes = file_io
            .new_input(&staged_location)
            .with_context(format_args!(
                "failed to reopen iceberg staging output {staged_location}"
            ))?
            .read()
            .await
            .with_context(format_args!(
                "failed to read staged iceberg avro bytes from {staged_location}"
            ))?;
        Ok((bytes, manifest_file))
    }

    async fn stage_manifest_list_avro(
        &mut self,
        metadata: &IcebergSpecTableMetadata,
        snapshot: &IcebergSpecSnapshot,
        manifest_file: iceberg::spec::ManifestFile,
    ) -> Result<Bytes> {
        let staged_location = format!(
            "memory:///packed-to-iceberg/{}/manifest-list.avro",
            Uuid::new_v4()
        );
        let file_io = self.iceberg_memory_file_io()?;
        let output = file_io
            .new_output(&staged_location)
            .with_context(format_args!(
                "failed to open iceberg staging output {staged_location}"
            ))?;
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
            .with_context(format_args!(
                "failed to stage iceberg manifest list for snapshot {} at {}",
                snapshot.snapshot_id(),
                snapshot.manifest_list(),
            ))?;
        writer.close().await.with_context(format_args!(
            "failed to finalize iceberg manifest list for snapshot {} at {}",
            snapshot.snapshot_id(),
            snapshot.manifest_list(),
        ))?;
        file_io
            .new_input(&staged_location)
            .with_context(format_args!(
                "failed to reopen iceberg staging output {staged_location}"
            ))?
            .read()
            .await
            .with_context(format_args!(
                "failed to read staged iceberg avro bytes from {staged_location}"
            ))
    }

    fn iceberg_memory_file_io(&mut self) -> Result<iceberg::io::FileIO> {
        IcebergFileIOBuilder::new("memory")
            .build()
            .with_context("failed to build in-memory iceberg file io for avro staging")
    }
}

impl IcebergColumnBatch {
    fn fresh_publish_batches_with(&self, rest: &[Self]) -> Result<Vec<Self>> {
        let fresh_first = self.with_fresh_field_ids()?;
        let mut fresh_batches = Vec::with_capacity(rest.len() + 1);
        fresh_batches.push(fresh_first.clone());
        for batch in rest {
            let fresh_batch = batch.with_fresh_field_ids()?;
            fresh_first.ensure_compatible_publish_batch(&fresh_batch)?;
            fresh_batches.push(fresh_batch);
        }
        Ok(fresh_batches)
    }

    fn ensure_compatible_publish_batch(&self, actual: &Self) -> Result<()> {
        if actual.database_name != self.database_name || actual.table_name != self.table_name {
            return Err(ErrorKind::RawMessage(format_args!(
                "cannot publish incompatible iceberg batches together: expected {}.{}, got {}.{}",
                self.database_name, self.table_name, actual.database_name, actual.table_name,
            ).to_string())
            .into());
        }
        let expected_fields = self.columns.iter().map(|column| &column.field);
        let actual_fields = actual.columns.iter().map(|column| &column.field);
        if !actual_fields.eq(expected_fields) {
            return Err(ErrorKind::RawMessage(
                format_args!(
                    "cannot publish incompatible iceberg schemas together for {}.{}",
                    self.database_name, self.table_name,
                )
                .to_string(),
            )
            .into());
        }
        Ok(())
    }
}

pub(crate) struct IcebergLocation {
    storage_name: String,
}

impl IcebergLocation {
    pub(crate) fn new(storage_name: impl AsRef<str>) -> Self {
        Self {
            storage_name: storage_name.as_ref().to_owned(),
        }
    }

    pub(crate) fn s3_location(&self, object_key: &str) -> Result<String> {
        if self.storage_name.is_empty() {
            return Err(ErrorKind::RawMessage(
                "cannot build s3 iceberg location without DFS storage name".to_string(),
            )
            .into());
        }
        if object_key.is_empty() {
            return Err(ErrorKind::RawMessage(
                "cannot build s3 iceberg location with empty object key".to_string(),
            )
            .into());
        }
        if object_key.starts_with('/') || object_key.ends_with('/') {
            return Err(ErrorKind::RawMessage(
                format_args!(
                    "cannot build s3 iceberg location from non-relative object key {object_key}"
                )
                .to_string(),
            )
            .into());
        }
        if object_key.split('/').any(|segment| segment.is_empty()) {
            return Err(ErrorKind::RawMessage(
                format_args!(
                    "cannot build s3 iceberg location from non-normalized object key {object_key}"
                )
                .to_string(),
            )
            .into());
        }

        let mut url =
            Url::parse(&format!("s3://{}/", self.storage_name)).with_context(format_args!(
                "failed to start s3 iceberg location for bucket {}",
                self.storage_name
            ))?;
        {
            let mut segments = url.path_segments_mut().map_err(|_| {
                ErrorKind::RawMessage(
                    format_args!(
                        "failed to start s3 iceberg location for bucket {}",
                        self.storage_name
                    )
                    .to_string(),
                )
            })?;
            segments.clear();
            for segment in object_key.split('/') {
                segments.push(segment);
            }
        }
        Ok(url.to_string())
    }

    pub(crate) fn s3_object_key(&self, location: &str) -> Result<String> {
        if self.storage_name.is_empty() {
            return Err(ErrorKind::RawMessage(
                "cannot derive s3 iceberg object key without DFS storage name".to_string(),
            )
            .into());
        }
        let url = Url::parse(location).with_context(format_args!(
            "failed to parse s3 iceberg location {location}"
        ))?;
        if url.scheme() != "s3" {
            return Err(ErrorKind::RawMessage(
                format_args!("cannot derive s3 iceberg object key from non-s3 location {location}")
                    .to_string(),
            )
            .into());
        }
        let bucket = url.host_str().ok_or_else(|| {
            ErrorKind::RawMessage(
                format_args!(
                    "cannot derive s3 iceberg object key from bucket-less location {location}"
                )
                .to_string(),
            )
        })?;
        if bucket != self.storage_name.as_str() {
            return Err(ErrorKind::RawMessage(format_args!(
                "cannot derive s3 iceberg object key for DFS bucket {} from location {location}",
                self.storage_name
            ).to_string())
            .into());
        }
        let segments = url
            .path_segments()
            .ok_or_else(|| {
                ErrorKind::RawMessage(format_args!(
                    "cannot derive s3 iceberg object key from non-hierarchical location {location}"
                ).to_string())
            })?
            .collect::<Vec<_>>();
        if segments.is_empty() || segments.iter().any(|segment| segment.is_empty()) {
            return Err(ErrorKind::RawMessage(
                format_args!(
                    "cannot derive s3 iceberg object key from non-normalized location {location}"
                )
                .to_string(),
            )
            .into());
        }
        Ok(segments.join("/"))
    }
}

struct IcebergTableLocation<'a> {
    table_location: &'a str,
}

impl<'a> IcebergTableLocation<'a> {
    fn new(table_location: &'a str) -> Self {
        Self { table_location }
    }

    fn initial_data_location_for_batch(
        &self,
        batch_idx: usize,
        batch_count: usize,
    ) -> Result<String> {
        let file_name = if batch_count <= 1 {
            format!("00000-{}.parquet", Uuid::new_v4())
        } else {
            format!("00000-{batch_idx:05}-{}.parquet", Uuid::new_v4())
        };
        self.child_location("data", &file_name)
    }

    fn initial_metadata_location(&self) -> Result<String> {
        self.child_location(
            "metadata",
            &format!("00000-{}.metadata.json", Uuid::new_v4()),
        )
    }

    fn initial_manifest_location(&self) -> Result<String> {
        self.child_location("metadata", &format!("{}-m0.avro", Uuid::new_v4()))
    }

    fn initial_manifest_list_location(&self, snapshot_id: i64) -> Result<String> {
        self.child_location(
            "metadata",
            &format!("snap-{snapshot_id}-1-{}.avro", Uuid::new_v4()),
        )
    }

    fn child_location(&self, child_dir: &str, file_name: &str) -> Result<String> {
        let mut url = Url::parse(self.table_location).with_context(format_args!(
            "failed to parse iceberg table location {}",
            self.table_location
        ))?;
        let path_segments =
            url.path_segments().ok_or_else(|| {
                ErrorKind::RawMessage(format_args!(
                "cannot derive iceberg child location from non-hierarchical table location {}",
                self.table_location
            ).to_string())
            })?;
        let segments = path_segments.collect::<Vec<_>>();
        if segments.is_empty() || segments.iter().any(|segment| segment.is_empty()) {
            return Err(ErrorKind::RawMessage(
                format_args!(
                    "cannot derive iceberg child location from non-normalized table location {}",
                    self.table_location
                )
                .to_string(),
            )
            .into());
        }
        {
            let mut path = url.path_segments_mut().map_err(|_| {
                ErrorKind::RawMessage(
                    format_args!(
                        "cannot derive iceberg child location from table location {}",
                        self.table_location
                    )
                    .to_string(),
                )
            })?;
            path.pop_if_empty().push(child_dir).push(file_name);
        }
        Ok(url.to_string())
    }
}
