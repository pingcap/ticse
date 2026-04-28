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
        let manifest_list = IcebergTableLocation::from_location(self.location())?
            .initial_manifest_list_location(snapshot_id)
            .location();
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
        let table_location = self.object_location(&table_object_key)?;
        let table_root = IcebergTableLocation::new(table_location.clone());
        let mut descriptors = Vec::with_capacity(fresh_batches.len());
        for (batch_idx, batch) in fresh_batches.iter().enumerate() {
            let data_location =
                table_root.initial_data_location_for_batch(batch_idx, fresh_batches.len());
            let parquet = batch.encode_parquet_bytes()?;
            let parquet_facts = self
                .write_parquet_object(&parquet, data_location.key())
                .await?;
            descriptors.push(parquet_facts.describe_at_location(data_location.location())?);
        }
        let metadata = fresh_batches[0].build_initial_table_metadata(table_location.location())?;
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
            IcebergTableLocation::new(self.object_location_from_location(metadata.location())?)
                .initial_metadata_location();
        let object_key = metadata_location.key();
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
            metadata_location: metadata_location.location(),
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
            IcebergTableLocation::new(self.object_location_from_location(metadata.location())?)
                .initial_manifest_location();
        let manifest = metadata.manifest_for_snapshot_added_files(snapshot, added_data_files)?;
        let manifest_location_string = manifest_location.location();
        let (manifest_bytes, manifest_file) = self
            .stage_manifest_avro(manifest, snapshot.snapshot_id(), &manifest_location_string)
            .await?;
        let manifest_object_key = manifest_location.key();
        self.put_object(manifest_object_key.clone(), manifest_bytes.clone())
            .await?;

        let manifest_list_location =
            self.object_location_from_location(snapshot.manifest_list())?;
        let manifest_list_bytes = self
            .stage_manifest_list_avro(metadata, snapshot, manifest_file)
            .await?;
        let manifest_list_object_key = manifest_list_location.key();
        self.put_object(
            manifest_list_object_key.clone(),
            manifest_list_bytes.clone(),
        )
        .await?;

        Ok(IcebergSnapshotManifestFacts {
            manifest_object_key,
            manifest_location: manifest_location_string,
            manifest_file_size_bytes: u64::try_from(manifest_bytes.len()).with_context(
                format_args!(
                    "failed to report size for iceberg manifest object {}",
                    metadata.location()
                ),
            )?,
            manifest_list_object_key,
            manifest_list_location: manifest_list_location.location(),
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

/// Verified object-store location used by Iceberg metadata and DFS writes.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct ObjectLocation {
    bucket: String,
    storage_schema: String,
    segments: Vec<String>,
}

impl ObjectLocation {
    pub(crate) const S3_STORAGE_SCHEMA: &'static str = "s3";

    pub(crate) fn from_s3_key(bucket: impl Into<String>, key: impl Into<String>) -> Result<Self> {
        let key = key.into();
        let segments = key.split('/').map(str::to_owned).collect::<Vec<_>>();
        Self::from_s3_segments(bucket, segments, &key)
    }

    fn from_s3_segments(
        bucket: impl Into<String>,
        segments: Vec<String>,
        source: &str,
    ) -> Result<Self> {
        let bucket = bucket.into();

        if bucket.is_empty() {
            return Err(ErrorKind::RawMessage(
                "iceberg object location bucket cannot be empty".to_string(),
            )
            .into());
        }
        let base_url = Url::parse(&format!("{}://{bucket}/", Self::S3_STORAGE_SCHEMA))
            .with_context(format_args!(
                "failed to build iceberg object location for bucket {bucket}"
            ))?;
        if base_url.host_str() != Some(bucket.as_str()) || base_url.path() != "/" {
            return Err(ErrorKind::RawMessage(
                format_args!("invalid iceberg object location bucket {bucket}").to_string(),
            )
            .into());
        }
        if segments.is_empty() || segments.iter().any(|segment| segment.is_empty()) {
            return Err(ErrorKind::RawMessage(
                format_args!("iceberg object location key must be normalized: {source}")
                    .to_string(),
            )
            .into());
        }

        Ok(Self {
            bucket,
            storage_schema: Self::S3_STORAGE_SCHEMA.to_owned(),
            segments,
        })
    }

    pub(crate) fn from_location(location: &str) -> Result<Self> {
        let url = Url::parse(location).with_context(format_args!(
            "failed to parse iceberg object location {location}"
        ))?;
        if !url.username().is_empty()
            || url.password().is_some()
            || url.port().is_some()
            || url.query().is_some()
            || url.fragment().is_some()
        {
            return Err(ErrorKind::RawMessage(
                format_args!("iceberg object location has unsupported URI parts: {location}")
                    .to_string(),
            )
            .into());
        }
        if url.scheme() != Self::S3_STORAGE_SCHEMA {
            return Err(ErrorKind::RawMessage(
                format_args!("unsupported iceberg object storage schema {}", url.scheme())
                    .to_string(),
            )
            .into());
        }
        let bucket = url.host_str().ok_or_else(|| {
            ErrorKind::RawMessage(
                format_args!("iceberg object location has no bucket: {location}").to_string(),
            )
        })?;
        let segments = url
            .path_segments()
            .ok_or_else(|| {
                ErrorKind::RawMessage(
                    format_args!("iceberg object location has no object key: {location}")
                        .to_string(),
                )
            })?
            .map(str::to_owned)
            .collect::<Vec<_>>();
        Self::from_s3_segments(bucket, segments, location)
    }

    pub(crate) fn from_location_for_s3_bucket(
        bucket: impl AsRef<str>,
        location: &str,
    ) -> Result<Self> {
        let bucket = bucket.as_ref();
        let object_location = Self::from_location(location)?;
        if object_location.bucket != bucket {
            return Err(ErrorKind::RawMessage(
                format_args!(
                    "iceberg object location {location} is not under {}://{bucket}",
                    Self::S3_STORAGE_SCHEMA
                )
                .to_string(),
            )
            .into());
        }
        Ok(object_location)
    }

    pub(crate) fn key(&self) -> String {
        self.segments.join("/")
    }

    pub(crate) fn location(&self) -> String {
        let mut url = Url::parse(&format!("{}://{}/", self.storage_schema, self.bucket))
            .expect("verified object location must have a valid storage root");
        {
            let mut segments = url
                .path_segments_mut()
                .expect("verified object location must be hierarchical");
            segments.clear();
            for segment in &self.segments {
                segments.push(segment);
            }
        }
        url.to_string()
    }

    fn child(&self, child_dir: &str, file_name: &str) -> Self {
        let mut segments = self.segments.clone();
        segments.push(child_dir.to_owned());
        segments.push(file_name.to_owned());
        Self {
            bucket: self.bucket.clone(),
            storage_schema: self.storage_schema.clone(),
            segments,
        }
    }
}

struct IcebergTableLocation {
    table_location: ObjectLocation,
}

impl IcebergTableLocation {
    fn new(table_location: ObjectLocation) -> Self {
        Self { table_location }
    }

    fn from_location(table_location: &str) -> Result<Self> {
        Ok(Self::new(ObjectLocation::from_location(table_location)?))
    }

    fn initial_data_location_for_batch(
        &self,
        batch_idx: usize,
        batch_count: usize,
    ) -> ObjectLocation {
        let file_name = if batch_count <= 1 {
            format!("00000-{}.parquet", Uuid::new_v4())
        } else {
            format!("00000-{batch_idx:05}-{}.parquet", Uuid::new_v4())
        };
        self.child_location("data", &file_name)
    }

    fn initial_metadata_location(&self) -> ObjectLocation {
        self.child_location(
            "metadata",
            &format!("00000-{}.metadata.json", Uuid::new_v4()),
        )
    }

    fn initial_manifest_location(&self) -> ObjectLocation {
        self.child_location("metadata", &format!("{}-m0.avro", Uuid::new_v4()))
    }

    fn initial_manifest_list_location(&self, snapshot_id: i64) -> ObjectLocation {
        self.child_location(
            "metadata",
            &format!("snap-{snapshot_id}-1-{}.avro", Uuid::new_v4()),
        )
    }

    fn child_location(&self, child_dir: &str, file_name: &str) -> ObjectLocation {
        self.table_location.child(child_dir, file_name)
    }
}
