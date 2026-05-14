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
        DataFile as IcebergSpecDataFile, FormatVersion as IcebergSpecFormatVersion,
        MAIN_BRANCH as ICEBERG_MAIN_BRANCH, Manifest as IcebergSpecManifest,
        ManifestContentType as IcebergSpecManifestContentType,
        ManifestEntry as IcebergSpecManifestEntry, ManifestFile as IcebergSpecManifestFile,
        ManifestListWriter as IcebergSpecManifestListWriter,
        ManifestMetadata as IcebergSpecManifestMetadata,
        ManifestStatus as IcebergSpecManifestStatus, ManifestWriter as IcebergSpecManifestWriter,
        Operation as IcebergSpecOperation, Schema as IcebergSpecSchema,
        Snapshot as IcebergSpecSnapshot, Summary as IcebergSpecSummary,
        TableMetadata as IcebergSpecTableMetadata,
        TableMetadataBuilder as IcebergSpecTableMetadataBuilder,
    },
};
use url::Url;
use uuid::Uuid;

use super::data::{DataFileDescriptors, DataFilePipeline, DataFilePipelineConfig};
use crate::{
    ErrorKind, IcebergColumnBatch, ResolvedExportTable, Result, ResultContext,
    context::{
        PackedExportContext, PackedExportDataWrittenEvent, PackedExportMetadataWrittenEvent,
        PackedExportProgressEvent,
    },
    export::TableRowKeyRange,
};

async fn read_staged_iceberg_bytes(
    file_io: &iceberg::io::FileIO,
    staged_location: &str,
) -> Result<Bytes> {
    file_io
        .new_input(staged_location)
        .with_context(format_args!(
            "failed to reopen iceberg staging output {staged_location}"
        ))?
        .read()
        .await
        .with_context(format_args!(
            "failed to read staged iceberg avro bytes from {staged_location}"
        ))
}

/// Minimal persisted object facts returned after writing one Iceberg file.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WrittenIcebergObject {
    pub object_key: String,
    pub location: String,
    pub file_size_bytes: u64,
}

/// Minimal persisted-file facts returned after writing the first Iceberg table
/// metadata JSON to one DFS/object-store key.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct IcebergMetadataFileFacts {
    pub metadata_file: WrittenIcebergObject,
}

/// Aggregate facts for the Parquet data files published for one Iceberg table.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct PackedExportTableStatistics {
    /// Number of Parquet files referenced by the table's append snapshot.
    pub parquet_files: usize,
    /// Total rows across all published Parquet files.
    pub row_count: u64,
    /// Total encoded Parquet bytes across all published Parquet files.
    pub parquet_bytes: u64,
}

impl PackedExportTableStatistics {
    pub(crate) fn from_data_files(data_files: &[IcebergSpecDataFile]) -> Result<Self> {
        let mut row_count = 0u64;
        let mut parquet_bytes = 0u64;
        for data_file in data_files {
            row_count = row_count
                .checked_add(data_file.record_count())
                .ok_or_else(|| ErrorKind::IcebergSnapshotSummaryOverflow {
                    metric: "exported-records",
                    location: data_file.file_path().to_owned(),
                })?;
            parquet_bytes = parquet_bytes
                .checked_add(data_file.file_size_in_bytes())
                .ok_or_else(|| ErrorKind::IcebergSnapshotSummaryOverflow {
                    metric: "exported-files-size",
                    location: data_file.file_path().to_owned(),
                })?;
        }
        Ok(Self {
            parquet_files: data_files.len(),
            row_count,
            parquet_bytes,
        })
    }
}

/// Facts returned after publishing one brand-new Iceberg table.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PublishedIcebergTableFacts {
    /// Persisted Iceberg table metadata JSON object.
    pub metadata_file: WrittenIcebergObject,
    /// Aggregate Parquet data-file statistics for the published table.
    pub statistics: PackedExportTableStatistics,
}

impl From<PublishedIcebergTableFacts> for IcebergMetadataFileFacts {
    fn from(facts: PublishedIcebergTableFacts) -> Self {
        Self {
            metadata_file: facts.metadata_file,
        }
    }
}

/// Minimal persisted-file facts returned after writing the first manifest file
/// plus its manifest-list companion for one snapshot.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct IcebergSnapshotManifestFacts {
    pub manifest_file: WrittenIcebergObject,
    pub manifest_list_file: WrittenIcebergObject,
}

struct WrittenManifestFile {
    object: WrittenIcebergObject,
    manifest_file: IcebergSpecManifestFile,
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
            return Err(ErrorKind::EmptyIcebergValue {
                name: "iceberg table location",
            }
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
    pub fn build_table_metadata(
        &self,
        table_location: impl Into<String>,
    ) -> Result<IcebergSpecTableMetadata> {
        let fresh = self.with_fresh_field_ids()?;
        let table_creation = fresh.to_iceberg_table_creation(table_location.into())?;
        let builder = IcebergSpecTableMetadataBuilder::from_table_creation(table_creation)
            .with_context(format_args!(
                "failed to start iceberg table metadata builder for {}.{}",
                self.database_name, self.table_name
            ))?;

        builder
            .build()
            .map(|result| result.metadata)
            .with_context(format_args!(
                "failed to build iceberg table metadata for {}.{}",
                self.database_name, self.table_name
            ))
    }
}

/// Extra table-metadata construction used by the packed export path.
pub trait IcebergTableMetadataExt {
    /// Add the first append snapshot edge to brand-new table metadata,
    /// pointing at the already-written data files.
    fn with_append_snapshot_files(
        &self,
        added_data_files: &[IcebergSpecDataFile],
    ) -> Result<IcebergSpecTableMetadata>;

    fn append_snapshot(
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
    fn with_append_snapshot_files(
        &self,
        added_data_files: &[IcebergSpecDataFile],
    ) -> Result<IcebergSpecTableMetadata> {
        validate_append_metadata(self)?;
        let snapshot = self.append_snapshot(added_data_files)?;
        metadata_with_append_snapshot(self, snapshot)
    }

    fn append_snapshot(
        &self,
        added_data_files: &[IcebergSpecDataFile],
    ) -> Result<IcebergSpecSnapshot> {
        require_data_files(
            added_data_files,
            "create iceberg append snapshot",
            format_args!("at {}", self.location()).to_string(),
        )?;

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
            .manifest_list_location(snapshot_id)
            .location();
        let summary = append_snapshot_summary(self, added_data_files)?;

        Ok(IcebergSpecSnapshot::builder()
            .with_snapshot_id(snapshot_id)
            .with_sequence_number(self.next_sequence_number())
            .with_timestamp_ms(timestamp_ms)
            .with_manifest_list(manifest_list)
            .with_summary(summary)
            .with_schema_id(self.current_schema_id())
            .build())
    }

    fn manifest_for_snapshot_added_files(
        &self,
        snapshot: &IcebergSpecSnapshot,
        added_data_files: &[IcebergSpecDataFile],
    ) -> Result<IcebergSpecManifest> {
        require_data_files(
            added_data_files,
            "build iceberg manifest",
            format_args!("for snapshot {}", snapshot.snapshot_id()).to_string(),
        )?;

        let entries = added_data_files
            .iter()
            .map(|added_data_file| added_manifest_entry(self, snapshot, added_data_file))
            .collect();
        Ok(IcebergSpecManifest::new(manifest_metadata(self), entries))
    }
}

fn validate_append_metadata(metadata: &IcebergSpecTableMetadata) -> Result<()> {
    if metadata.current_snapshot_id().is_some() || !metadata.history().is_empty() {
        return Err(ErrorKind::InvalidIcebergOperation {
            operation: "add append snapshot",
            reason: format_args!(
                "table metadata at {} already has snapshot history",
                metadata.location()
            )
            .to_string(),
        }
        .into());
    }
    Ok(())
}

fn metadata_with_append_snapshot(
    metadata: &IcebergSpecTableMetadata,
    snapshot: IcebergSpecSnapshot,
) -> Result<IcebergSpecTableMetadata> {
    metadata
        .clone()
        .into_builder(None)
        .set_branch_snapshot(snapshot, ICEBERG_MAIN_BRANCH)
        .with_context(format_args!(
            "failed to add iceberg append snapshot for {}",
            metadata.location()
        ))?
        .build()
        .map(|result| result.metadata)
        .with_context(format_args!(
            "failed to finalize iceberg append snapshot for {}",
            metadata.location()
        ))
}

fn require_data_files(
    added_data_files: &[IcebergSpecDataFile],
    operation: &'static str,
    target: String,
) -> Result<()> {
    if added_data_files.is_empty() {
        return Err(ErrorKind::InvalidIcebergOperation {
            operation,
            reason: format_args!("missing data files {target}").to_string(),
        }
        .into());
    }
    Ok(())
}

fn append_snapshot_summary(
    metadata: &IcebergSpecTableMetadata,
    added_data_files: &[IcebergSpecDataFile],
) -> Result<IcebergSpecSummary> {
    Ok(IcebergSpecSummary {
        operation: IcebergSpecOperation::Append,
        additional_properties: HashMap::from([
            (
                "added-data-files".to_owned(),
                added_data_files.len().to_string(),
            ),
            (
                "added-records".to_owned(),
                checked_data_file_sum(metadata, added_data_files, "added-records", |file| {
                    file.record_count()
                })?
                .to_string(),
            ),
            (
                "added-files-size".to_owned(),
                checked_data_file_sum(metadata, added_data_files, "added-files-size", |file| {
                    file.file_size_in_bytes()
                })?
                .to_string(),
            ),
        ]),
    })
}

fn checked_data_file_sum(
    metadata: &IcebergSpecTableMetadata,
    data_files: &[IcebergSpecDataFile],
    metric_name: &'static str,
    value: impl Fn(&IcebergSpecDataFile) -> u64,
) -> Result<u64> {
    data_files.iter().try_fold(0u64, |total, file| {
        total.checked_add(value(file)).ok_or_else(|| {
            ErrorKind::IcebergSnapshotSummaryOverflow {
                metric: metric_name,
                location: metadata.location().to_owned(),
            }
            .into()
        })
    })
}

fn manifest_metadata(metadata: &IcebergSpecTableMetadata) -> IcebergSpecManifestMetadata {
    IcebergSpecManifestMetadata::builder()
        .schema(metadata.current_schema().clone())
        .schema_id(metadata.current_schema_id())
        .format_version(metadata.format_version())
        .partition_spec(metadata.default_partition_spec().as_ref().clone())
        .content(IcebergSpecManifestContentType::Data)
        .build()
}

fn added_manifest_entry(
    metadata: &IcebergSpecTableMetadata,
    snapshot: &IcebergSpecSnapshot,
    added_data_file: &IcebergSpecDataFile,
) -> IcebergSpecManifestEntry {
    let entry_builder = IcebergSpecManifestEntry::builder()
        .status(IcebergSpecManifestStatus::Added)
        .data_file(added_data_file.clone());

    match metadata.format_version() {
        IcebergSpecFormatVersion::V1 => entry_builder.snapshot_id(snapshot.snapshot_id()).build(),
        IcebergSpecFormatVersion::V2 => entry_builder.build(),
    }
}

impl PackedExportContext {
    pub(crate) async fn publish_table_at_location(
        &mut self,
        table: &ResolvedExportTable,
        table_location: ObjectLocation,
    ) -> Result<PublishedIcebergTableFacts> {
        let schema_batch = table
            .build_iceberg_table_batch(table.empty_export_columns()?)?
            .into_fresh_field_ids()?;
        let table_root = IcebergTableLocation::new(table_location.clone());
        let data_file_config = self.data_file_config();
        let range = TableRowKeyRange::for_table(self.keyspace_id(), &table.table_info);
        let descriptors = {
            let mut pipeline = DataFilePipeline::new(
                self.io(),
                DataFilePipelineConfig {
                    row_limit: data_file_config.row_limit,
                    read_ts: self.read_ts(),
                    cluster_id: self.cluster_id(),
                },
                Arc::new(table.clone()),
                table_root.clone(),
                Arc::new(schema_batch.clone()),
            )
            .with_shard_scan_tasks(self.shard_metas(), &range);
            if let Some(observer) = self.publish_progress_observer() {
                pipeline = pipeline.with_hook(move |state, event| {
                    observer(
                        &crate::context::PackedExportProgressState::for_data_file_pipeline(state),
                        &PackedExportProgressEvent::DataFilePipeline(event.clone()),
                    )
                });
            }
            let DataFileDescriptors { descriptors } = pipeline.run().await?;
            descriptors
        };
        let statistics = PackedExportTableStatistics::from_data_files(&descriptors)?;
        self.emit_publish_progress(PackedExportProgressEvent::DataWritten(
            PackedExportDataWrittenEvent {
                descriptors: descriptors.clone(),
                statistics: statistics.clone(),
            },
        ));
        let metadata = schema_batch.build_table_metadata(table_location.location())?;
        let appended = metadata.with_append_snapshot_files(&descriptors)?;

        self.write_snapshot_manifest_files(&appended, &descriptors)
            .await?;
        let metadata_facts = self.write_metadata(&appended).await?;
        self.emit_publish_progress(PackedExportProgressEvent::MetadataWritten(
            PackedExportMetadataWrittenEvent {
                metadata_file: metadata_facts.metadata_file.clone(),
            },
        ));
        Ok(PublishedIcebergTableFacts {
            metadata_file: metadata_facts.metadata_file,
            statistics,
        })
    }

    /// Write the first table metadata JSON to object storage.
    pub async fn write_metadata(
        &mut self,
        metadata: &IcebergSpecTableMetadata,
    ) -> Result<IcebergMetadataFileFacts> {
        let metadata_location =
            IcebergTableLocation::new(self.object_location_from_location(metadata.location())?)
                .metadata_location();
        let json_bytes =
            serde_json::to_vec(metadata)
                .map(Bytes::from)
                .with_context(format_args!(
                    "failed to serialize iceberg table metadata for {}",
                    metadata.location()
                ))?;
        let written = self
            .write_iceberg_object(metadata_location, json_bytes, "table metadata")
            .await?;

        Ok(IcebergMetadataFileFacts {
            metadata_file: written,
        })
    }

    /// Write the first manifest file and manifest-list avro for this table's
    /// current snapshot when it references several data files.
    pub async fn write_snapshot_manifest_files(
        &mut self,
        metadata: &IcebergSpecTableMetadata,
        added_data_files: &[IcebergSpecDataFile],
    ) -> Result<IcebergSnapshotManifestFacts> {
        let snapshot = metadata
            .current_snapshot()
            .map(AsRef::as_ref)
            .ok_or_else(|| ErrorKind::InvalidIcebergOperation {
                operation: "materialize iceberg snapshot manifest files",
                reason: format_args!(
                    "table metadata at {} has no current snapshot",
                    metadata.location()
                )
                .to_string(),
            })?;
        let WrittenManifestFile {
            object: manifest,
            manifest_file,
        } = self
            .write_snapshot_manifest_file(metadata, snapshot, added_data_files)
            .await?;
        let manifest_list = self
            .write_snapshot_manifest_list_file(metadata, snapshot, manifest_file)
            .await?;

        Ok(IcebergSnapshotManifestFacts {
            manifest_file: manifest,
            manifest_list_file: manifest_list,
        })
    }

    async fn write_snapshot_manifest_file(
        &mut self,
        metadata: &IcebergSpecTableMetadata,
        snapshot: &IcebergSpecSnapshot,
        added_data_files: &[IcebergSpecDataFile],
    ) -> Result<WrittenManifestFile> {
        let manifest_location =
            IcebergTableLocation::new(self.object_location_from_location(metadata.location())?)
                .manifest_location();
        let manifest_location_string = manifest_location.location();
        let manifest = metadata.manifest_for_snapshot_added_files(snapshot, added_data_files)?;
        let (manifest_bytes, manifest_file) = self
            .stage_manifest_avro(manifest, snapshot.snapshot_id(), &manifest_location_string)
            .await?;
        let object = self
            .write_iceberg_object(manifest_location, manifest_bytes, "manifest")
            .await?;

        Ok(WrittenManifestFile {
            object,
            manifest_file,
        })
    }

    async fn write_snapshot_manifest_list_file(
        &mut self,
        metadata: &IcebergSpecTableMetadata,
        snapshot: &IcebergSpecSnapshot,
        manifest_file: IcebergSpecManifestFile,
    ) -> Result<WrittenIcebergObject> {
        let manifest_list_location =
            self.object_location_from_location(snapshot.manifest_list())?;
        let manifest_list_bytes = self
            .stage_manifest_list_avro(metadata, snapshot, manifest_file)
            .await?;
        self.write_iceberg_object(manifest_list_location, manifest_list_bytes, "manifest list")
            .await
    }

    async fn write_iceberg_object(
        &mut self,
        object_location: ObjectLocation,
        bytes: Bytes,
        object_kind: &str,
    ) -> Result<WrittenIcebergObject> {
        let object_key = object_location.key();
        let location = object_location.location();
        let file_size_bytes = u64::try_from(bytes.len()).with_context(format_args!(
            "failed to report size for iceberg {object_kind} object {object_key}"
        ))?;
        self.put_object(object_key.clone(), bytes).await?;

        Ok(WrittenIcebergObject {
            object_key,
            location,
            file_size_bytes,
        })
    }

    async fn stage_manifest_avro(
        &mut self,
        manifest: IcebergSpecManifest,
        snapshot_id: i64,
        manifest_location: &str,
    ) -> Result<(Bytes, IcebergSpecManifestFile)> {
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
        let bytes = read_staged_iceberg_bytes(&file_io, &staged_location).await?;
        Ok((bytes, manifest_file))
    }

    async fn stage_manifest_list_avro(
        &mut self,
        metadata: &IcebergSpecTableMetadata,
        snapshot: &IcebergSpecSnapshot,
        manifest_file: IcebergSpecManifestFile,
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
        read_staged_iceberg_bytes(&file_io, &staged_location).await
    }

    fn iceberg_memory_file_io(&mut self) -> Result<iceberg::io::FileIO> {
        IcebergFileIOBuilder::new("memory")
            .build()
            .with_context("failed to build in-memory iceberg file io for avro staging")
    }
}

impl IcebergColumnBatch {
    pub(super) fn validate_same_publish_table(&self, actual: &Self) -> Result<()> {
        if actual.database_name != self.database_name || actual.table_name != self.table_name {
            return Err(ErrorKind::IncompatibleIcebergBatches {
                reason: format_args!(
                    "expected {}.{}, got {}.{}",
                    self.database_name, self.table_name, actual.database_name, actual.table_name,
                )
                .to_string(),
            }
            .into());
        }
        Ok(())
    }

    pub(super) fn validate_same_publish_schema(&self, actual: &Self) -> Result<()> {
        let expected_fields = self.columns.iter().map(|column| &column.field);
        let actual_fields = actual.columns.iter().map(|column| &column.field);
        if !actual_fields.eq(expected_fields) {
            return Err(ErrorKind::IncompatibleIcebergBatches {
                reason: format_args!(
                    "schemas differ for {}.{}",
                    self.database_name, self.table_name,
                )
                .to_string(),
            }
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
        Self::validate_s3_bucket(&bucket)?;
        if segments.is_empty() || segments.iter().any(|segment| segment.is_empty()) {
            return Err(ErrorKind::InvalidIcebergObjectLocation {
                location: source.to_owned(),
                reason: "object key must be normalized".to_string(),
            }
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
        Self::validate_no_unsupported_location_parts(&url, location)?;
        Self::validate_s3_location_scheme(&url, location)?;

        let bucket = url
            .host_str()
            .ok_or_else(|| ErrorKind::InvalidIcebergObjectLocation {
                location: location.to_owned(),
                reason: "missing bucket".to_string(),
            })?;
        let segments = url
            .path_segments()
            .ok_or_else(|| ErrorKind::InvalidIcebergObjectLocation {
                location: location.to_owned(),
                reason: "missing object key".to_string(),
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
        object_location.validate_bucket(bucket, location)?;
        Ok(object_location)
    }

    fn validate_s3_bucket(bucket: &str) -> Result<()> {
        if bucket.is_empty() {
            return Err(ErrorKind::EmptyIcebergValue {
                name: "iceberg object location bucket",
            }
            .into());
        }

        let base_url = Url::parse(&format!("{}://{bucket}/", Self::S3_STORAGE_SCHEMA))
            .with_context(format_args!(
                "failed to build iceberg object location for bucket {bucket}"
            ))?;
        if base_url.host_str() != Some(bucket) || base_url.path() != "/" {
            return Err(ErrorKind::InvalidIcebergObjectLocation {
                location: bucket.to_owned(),
                reason: "invalid bucket".to_string(),
            }
            .into());
        }
        Ok(())
    }

    fn validate_no_unsupported_location_parts(url: &Url, location: &str) -> Result<()> {
        if !url.username().is_empty()
            || url.password().is_some()
            || url.port().is_some()
            || url.query().is_some()
            || url.fragment().is_some()
        {
            return Err(ErrorKind::InvalidIcebergObjectLocation {
                location: location.to_owned(),
                reason: "unsupported URI parts".to_string(),
            }
            .into());
        }
        Ok(())
    }

    fn validate_s3_location_scheme(url: &Url, location: &str) -> Result<()> {
        if url.scheme() != Self::S3_STORAGE_SCHEMA {
            return Err(ErrorKind::InvalidIcebergObjectLocation {
                location: location.to_owned(),
                reason: format_args!("unsupported object storage schema {}", url.scheme())
                    .to_string(),
            }
            .into());
        }
        Ok(())
    }

    fn validate_bucket(&self, bucket: &str, location: &str) -> Result<()> {
        if self.bucket != bucket {
            return Err(ErrorKind::InvalidIcebergObjectLocation {
                location: location.to_owned(),
                reason: format_args!("not under {}://{bucket}", Self::S3_STORAGE_SCHEMA)
                    .to_string(),
            }
            .into());
        }
        Ok(())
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

    pub(crate) fn child_segments<'a>(
        &self,
        child_segments: impl IntoIterator<Item = &'a str>,
    ) -> Result<Self> {
        let mut segments = self.segments.clone();
        for segment in child_segments {
            if segment.is_empty() || segment.contains('/') {
                return Err(ErrorKind::InvalidIcebergObjectLocation {
                    location: self.key(),
                    reason: format_args!("invalid child object-key segment {segment:?}")
                        .to_string(),
                }
                .into());
            }
            segments.push(segment.to_owned());
        }
        Ok(Self {
            bucket: self.bucket.clone(),
            storage_schema: self.storage_schema.clone(),
            segments,
        })
    }
}

#[derive(Clone)]
pub(super) struct IcebergTableLocation {
    table_location: ObjectLocation,
}

impl IcebergTableLocation {
    fn new(table_location: ObjectLocation) -> Self {
        Self { table_location }
    }

    fn from_location(table_location: &str) -> Result<Self> {
        Ok(Self::new(ObjectLocation::from_location(table_location)?))
    }

    pub(super) fn data_location_for_placeholder(&self, cluster_id: u64) -> ObjectLocation {
        self.child_location("data", &format!("C{cluster_id:016X}0PLACEHOLDER.parquet"))
    }

    pub(super) fn data_location_for_shard_data(
        &self,
        cluster_id: u64,
        shard_id: u64,
        shard_data_sequence: u64,
        part_idx: usize,
    ) -> ObjectLocation {
        self.child_location(
            "data",
            &format!(
                "C{cluster_id:016X}S{shard_id:016X}I{shard_data_sequence:016X}P{part_idx:016X}.parquet"
            ),
        )
    }

    fn metadata_location(&self) -> ObjectLocation {
        self.child_location(
            "metadata",
            &format!("00000-{}.metadata.json", Uuid::new_v4()),
        )
    }

    fn manifest_location(&self) -> ObjectLocation {
        self.child_location("metadata", &format!("{}-m0.avro", Uuid::new_v4()))
    }

    fn manifest_list_location(&self, snapshot_id: i64) -> ObjectLocation {
        self.child_location(
            "metadata",
            &format!("snap-{snapshot_id}-1-{}.avro", Uuid::new_v4()),
        )
    }

    fn child_location(&self, child_dir: &str, file_name: &str) -> ObjectLocation {
        self.table_location
            .child_segments([child_dir, file_name])
            .expect("generated iceberg object location must be normalized")
    }
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Mutex};

    use ::parquet::file::reader::{FileReader, SerializedFileReader};
    use engine_traits::GetObjectOptions;
    use iceberg::spec::{
        DataContentType as IcebergSpecDataContentType, DataFileFormat as IcebergSpecDataFileFormat,
        MAIN_BRANCH as ICEBERG_MAIN_BRANCH, Operation as IcebergSpecOperation,
        PrimitiveType as IcebergSpecPrimitiveType, TableMetadata as IcebergSpecTableMetadata,
        TableMetadataBuilder as IcebergSpecTableMetadataBuilder, Type as IcebergSpecType,
    };
    use kvengine::dfs::Dfs;
    use tidb_query_datatype::codec::Datum;
    use uuid::Uuid;

    use super::*;
    use crate::{IcebergDataFileFacts, test_util::*};

    #[test]
    fn publish_max_file_rows_caps_snapshot_chunks() {
        let mut fixture = SnapshotOrdersFixture::with_order_rows(
            &[
                (1, b"alice".as_ref()),
                (2, b"bob".as_ref()),
                (3, b"carol".as_ref()),
            ],
            false,
        );
        fixture.ctx.set_playground_data_file_row_limit(2).unwrap();
        let observed_timings = Arc::new(Mutex::new(Vec::new()));
        let observed_data_written = Arc::new(Mutex::new(Vec::new()));
        let observed_metadata_written = Arc::new(Mutex::new(Vec::new()));
        fixture.ctx.set_publish_progress_observer({
            let observed_timings = observed_timings.clone();
            let observed_data_written = observed_data_written.clone();
            let observed_metadata_written = observed_metadata_written.clone();
            move |_state, event| {
                if let Some(timing) = event.data_file_timing() {
                    observed_timings.lock().unwrap().push(timing.clone());
                }
                match event {
                    PackedExportProgressEvent::DataWritten(event) => observed_data_written
                        .lock()
                        .unwrap()
                        .push(event.statistics.clone()),
                    PackedExportProgressEvent::MetadataWritten(event) => observed_metadata_written
                        .lock()
                        .unwrap()
                        .push(event.metadata_file.clone()),
                    PackedExportProgressEvent::DataFilePipeline(_) => {}
                }
            }
        });

        let facts = fixture.publish_orders_under("warehouse/max-file-rows");
        assert_eq!(facts.statistics.parquet_files, 2);
        assert_eq!(facts.statistics.row_count, 3);
        fixture.ctx.clear_publish_progress_observer();
        let published = StoredPublishedIcebergTable::load(fixture.object_dfs.as_ref(), facts);
        published.assert_manifest_record_counts(&[2, 1]);
        let mut observed_timings = observed_timings.lock().unwrap().clone();
        observed_timings.sort_by_key(|timing| timing.part_index);
        assert_eq!(
            observed_timings
                .iter()
                .map(|timing| timing.row_count)
                .collect::<Vec<_>>(),
            vec![2, 1]
        );
        assert_eq!(observed_data_written.lock().unwrap().len(), 1);
        assert_eq!(observed_data_written.lock().unwrap()[0].parquet_files, 2);
        assert_eq!(observed_metadata_written.lock().unwrap().len(), 1);
    }

    #[test]
    fn publish_empty_table_reports_written_placeholder_statistics() {
        let mut fixture = SnapshotOrdersFixture::with_order_rows(&[], false);

        let facts = fixture.publish_orders_under("warehouse/empty-orders");
        let published =
            StoredPublishedIcebergTable::load(fixture.object_dfs.as_ref(), facts.clone());

        assert_eq!(facts.statistics.parquet_files, 1);
        assert_eq!(facts.statistics.row_count, 0);
        assert!(facts.statistics.parquet_bytes > 0);
        published.assert_manifest_record_counts(&[0]);
        let parquet_object_key = published.parquet_object_key_for_entry("mock-bucket", 0);
        assert!(parquet_object_key.ends_with(&format!("/data/C{:016X}0PLACEHOLDER.parquet", 0u64)));
    }

    #[test]
    fn iceberg_table_batch_converts_to_official_schema() {
        let batch = IcebergColumnBatch {
            database_name: "Analytics".to_owned(),
            table_name: "Orders".to_owned(),
            columns: vec![
                test_iceberg_column(
                    test_iceberg_field(1, "id", true, IcebergSpecPrimitiveType::Long),
                    vec![],
                ),
                test_iceberg_column(
                    test_iceberg_field(2, "name", false, IcebergSpecPrimitiveType::String),
                    vec![],
                ),
            ],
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
    fn fresh_iceberg_field_ids_match_parquet_and_new_table_metadata() {
        let batch = IcebergColumnBatch {
            database_name: "Analytics".to_owned(),
            table_name: "Orders".to_owned(),
            columns: vec![
                test_iceberg_column(
                    test_iceberg_field(101, "id", true, IcebergSpecPrimitiveType::Long),
                    vec![],
                ),
                test_iceberg_column(
                    test_iceberg_field(205, "name", false, IcebergSpecPrimitiveType::String),
                    vec![],
                ),
            ],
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

        assert_eq!(fresh.columns[0].field.id, 1);
        assert_eq!(fresh.columns[1].field.id, 2);
        assert_eq!(
            parquet_fields[0].get_basic_info().id(),
            fresh.columns[0].field.id
        );
        assert_eq!(
            parquet_fields[1].get_basic_info().id(),
            fresh.columns[1].field.id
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
    fn build_iceberg_table_metadata_artifact() {
        let batch = IcebergColumnBatch {
            database_name: "Analytics".to_owned(),
            table_name: "Orders".to_owned(),
            columns: vec![
                test_iceberg_column(
                    test_iceberg_field(101, "id", true, IcebergSpecPrimitiveType::Long),
                    vec![Datum::I64(7)],
                ),
                test_iceberg_column(
                    test_iceberg_field(205, "name", false, IcebergSpecPrimitiveType::String),
                    vec![Datum::Bytes(b"alice".to_vec())],
                ),
            ],
        };
        let table_location = "s3://mock-bucket/warehouse/analytics/orders".to_owned();

        let metadata = batch.build_table_metadata(table_location.clone()).unwrap();
        let json_bytes = serde_json::to_vec(&metadata).unwrap();
        let parsed = serde_json::from_slice::<IcebergSpecTableMetadata>(&json_bytes).unwrap();
        let metadata_json = serde_json::from_slice::<serde_json::Value>(&json_bytes).unwrap();

        assert_eq!(metadata, parsed);
        assert!(metadata.current_schema().field_by_id(101).is_none());
        assert_eq!(metadata.current_schema().field_by_id(1).unwrap().name, "id");
        assert_eq!(
            metadata.current_schema().field_by_id(2).unwrap().name,
            "name"
        );
        assert_eq!(metadata.current_schema().highest_field_id(), 2);
        assert_eq!(metadata.location(), table_location.as_str());
        assert_eq!(metadata_json["format-version"], 2);
        assert_eq!(metadata_json["location"], table_location);
        assert_eq!(metadata_json["last-column-id"], 2);
    }

    #[test]
    fn add_append_snapshot_to_iceberg_table_metadata_artifact() {
        let batch = IcebergColumnBatch {
            database_name: "Analytics".to_owned(),
            table_name: "Orders".to_owned(),
            columns: vec![
                test_iceberg_column(
                    test_iceberg_field(101, "id", true, IcebergSpecPrimitiveType::Long),
                    vec![Datum::I64(7), Datum::I64(8)],
                ),
                test_iceberg_column(
                    test_iceberg_field(205, "name", false, IcebergSpecPrimitiveType::String),
                    vec![Datum::Bytes(b"alice".to_vec()), Datum::Null],
                ),
            ],
        };
        let metadata = batch
            .build_table_metadata("s3://mock-bucket/warehouse/analytics/orders".to_owned())
            .unwrap();
        let descriptor = IcebergDataFileFacts {
            object_key: "warehouse/analytics/orders/data/00000.parquet".to_owned(),
            file_size_bytes: 517,
            row_count: 2,
        }
        .describe_at_location("s3://mock-bucket/warehouse/analytics/orders/data/00000.parquet")
        .unwrap();

        let appended = metadata
            .with_append_snapshot_files(std::slice::from_ref(&descriptor))
            .unwrap();
        let json_bytes = serde_json::to_vec(&appended).unwrap();
        let parsed = serde_json::from_slice::<IcebergSpecTableMetadata>(&json_bytes).unwrap();
        let snapshot = appended.current_snapshot().unwrap();
        let manifest_file_name = snapshot.manifest_list().rsplit('/').next().unwrap();

        assert_eq!(appended, parsed);
        assert_eq!(appended.current_snapshot_id(), Some(snapshot.snapshot_id()));
        assert_eq!(appended.history().len(), 1);
        assert_eq!(
            appended
                .snapshot_for_ref(ICEBERG_MAIN_BRANCH)
                .unwrap()
                .snapshot_id(),
            snapshot.snapshot_id()
        );
        assert_eq!(snapshot.sequence_number(), 1);
        assert_eq!(snapshot.schema_id(), Some(appended.current_schema_id()));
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
    fn write_iceberg_table_metadata_for_s3_dfs() {
        let batch = IcebergColumnBatch {
            database_name: "Analytics".to_owned(),
            table_name: "Orders".to_owned(),
            columns: vec![
                test_iceberg_column(
                    test_iceberg_field(101, "id", true, IcebergSpecPrimitiveType::Long),
                    vec![Datum::I64(7)],
                ),
                test_iceberg_column(
                    test_iceberg_field(205, "name", false, IcebergSpecPrimitiveType::String),
                    vec![Datum::Bytes(b"alice".to_vec())],
                ),
            ],
        };
        let metadata = batch
            .build_table_metadata("s3://mock-bucket/warehouse/analytics/orders".to_owned())
            .unwrap();
        let dfs = Arc::new(MockObjectDfs::new());
        let mut ctx = test_io_context(dfs.clone());

        let facts = block_on(ctx.write_metadata(&metadata)).unwrap();
        let stored = block_on(dfs.get_object(
            facts.metadata_file.object_key.clone(),
            facts.metadata_file.object_key.clone(),
            GetObjectOptions::default(),
        ))
        .unwrap();
        let file_name = facts.metadata_file.object_key.rsplit('/').next().unwrap();
        let metadata_uuid = file_name
            .strip_prefix("00000-")
            .unwrap()
            .strip_suffix(".metadata.json")
            .unwrap();

        assert_eq!(
            serde_json::from_slice::<IcebergSpecTableMetadata>(&stored).unwrap(),
            metadata
        );
        assert!(
            facts
                .metadata_file
                .object_key
                .starts_with("warehouse/analytics/orders/metadata/00000-")
        );
        assert!(facts.metadata_file.object_key.ends_with(".metadata.json"));
        Uuid::parse_str(metadata_uuid).unwrap();
        assert_eq!(
            facts.metadata_file.location,
            format!("s3://mock-bucket/{}", facts.metadata_file.object_key)
        );
        assert_eq!(
            facts.metadata_file.file_size_bytes,
            serde_json::to_vec(&metadata).unwrap().len() as u64
        );
    }

    #[test]
    fn write_iceberg_snapshot_manifests_for_s3_dfs() {
        let batch = IcebergColumnBatch {
            database_name: "Analytics".to_owned(),
            table_name: "Orders".to_owned(),
            columns: vec![
                test_iceberg_column(
                    test_iceberg_field(101, "id", true, IcebergSpecPrimitiveType::Long),
                    vec![Datum::I64(7), Datum::I64(8)],
                ),
                test_iceberg_column(
                    test_iceberg_field(205, "name", false, IcebergSpecPrimitiveType::String),
                    vec![Datum::Bytes(b"alice".to_vec()), Datum::Null],
                ),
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
            .build_table_metadata("s3://mock-bucket/warehouse/analytics/orders".to_owned())
            .unwrap()
            .with_append_snapshot_files(std::slice::from_ref(&descriptor))
            .unwrap();
        let dfs = Arc::new(MockObjectDfs::new());
        let mut ctx = test_io_context(dfs.clone());

        let facts = block_on(
            ctx.write_snapshot_manifest_files(&appended, std::slice::from_ref(&descriptor)),
        )
        .unwrap();
        let snapshot = appended.current_snapshot().unwrap();
        let stored = StoredSnapshotManifests::load(dfs.as_ref(), &facts, &appended);

        stored.assert_written_locations(&facts, snapshot);
        stored.assert_single_added_file(&facts, snapshot, &descriptor);
    }

    #[test]
    fn publish_iceberg_table_to_s3_dfs() {
        let mut fixture = SnapshotOrdersFixture::with_order_rows(
            &[(7, b"alice".as_ref()), (8, b"bob".as_ref())],
            false,
        );

        let facts = fixture.publish_orders_under("warehouse");
        let published = StoredPublishedIcebergTable::load(fixture.object_dfs.as_ref(), facts);

        published.assert_metadata_file("mock-bucket", "warehouse/analytics/orders/metadata/00000-");
        published.assert_single_parquet_file(
            fixture.object_dfs.as_ref(),
            "warehouse/analytics/orders/data/C0000000000000000S0000000000000001I",
            2,
            &[1, 2],
        );
    }

    #[test]
    fn publish_iceberg_table_splits_data_files_by_row_limit_to_s3_dfs() {
        let mut fixture = SnapshotOrdersFixture::with_order_rows(
            &[
                (7, b"alice".as_ref()),
                (8, b"bob".as_ref()),
                (9, b"carol".as_ref()),
            ],
            false,
        );
        fixture.ctx.set_playground_data_file_row_limit(2).unwrap();

        let facts = fixture.publish_orders_under("warehouse");
        let storage_name = fixture.object_dfs.get_storage_name();
        let published = StoredPublishedIcebergTable::load(fixture.object_dfs.as_ref(), facts);

        assert_eq!(published.snapshot_summary_value("added-data-files"), "2");
        assert_eq!(published.snapshot_summary_value("added-records"), "3");
        published.assert_manifest_counts(1, 2);
        published.assert_manifest_record_counts(&[2, 1]);
        published.assert_parquet_object_keys_under(
            &storage_name,
            "warehouse/analytics/orders/data/C0000000000000000S0000000000000001I",
        );
    }

    #[test]
    fn describe_iceberg_data_file_for_s3_dfs() {
        let facts = IcebergDataFileFacts {
            object_key: "tmp/packed to iceberg/analytics/orders.parquet".to_owned(),
            file_size_bytes: 517,
            row_count: 2,
        };
        let dfs = Arc::new(MockObjectDfs::new());
        let ctx = test_io_context(dfs.clone());

        let descriptor = ctx.describe_data_file(&facts).unwrap();

        assert_eq!(
            descriptor.file_path(),
            "s3://mock-bucket/tmp/packed%20to%20iceberg/analytics/orders.parquet"
        );
        assert_eq!(descriptor.file_format(), IcebergSpecDataFileFormat::Parquet);
        assert_eq!(descriptor.file_size_in_bytes(), 517);
        assert_eq!(descriptor.record_count(), 2);
    }

    #[test]
    fn iceberg_data_file_descriptor_converts_to_official_data_file() {
        let data_file = IcebergDataFileFacts {
            object_key: "tmp/packed-to-iceberg/orders.parquet".to_owned(),
            file_size_bytes: 517,
            row_count: 2,
        }
        .describe_at_location("s3://mock-bucket/tmp/packed-to-iceberg/orders.parquet")
        .unwrap();

        assert_eq!(data_file.content_type(), IcebergSpecDataContentType::Data);
        assert_eq!(
            data_file.file_path(),
            "s3://mock-bucket/tmp/packed-to-iceberg/orders.parquet"
        );
        assert_eq!(data_file.file_format(), IcebergSpecDataFileFormat::Parquet);
        assert_eq!(data_file.file_size_in_bytes(), 517);
        assert_eq!(data_file.record_count(), 2);
        assert!(data_file.partition().fields().is_empty());
    }
}
